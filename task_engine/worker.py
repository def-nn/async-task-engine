"""Execution of a single task (attempts, timeout, retry) and the worker loop.

A worker never chooses what to run next: it takes whatever the queue gives it.
"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from .models import Task
from .states import TaskStatus

QueueEntry = tuple[int, int, Task[Any]]  # (priority, sequence, task)
Sleep = Callable[[float], Awaitable[None]]


@dataclass
class ConcurrencyMetrics:
    active: int = 0
    peak: int = 0

    def enter(self) -> None:
        self.active += 1
        self.peak = max(self.peak, self.active)

    def exit(self) -> None:
        self.active -= 1


async def _attempt[T](task: Task[T]) -> T:
    # Runs in its own asyncio.Task, so the timeout and anything the operation does to
    # `asyncio.current_task()` (cancel(), uncancel(), ...) affect only this attempt.
    async with asyncio.timeout(task.timeout):
        return await task.operation()


async def _run_attempt[T](task: Task[T]) -> asyncio.Task[T]:
    """Run one attempt in a child task and return it once it is done.

    The worker never shares its asyncio.Task with business code, so a CancelledError
    that reaches the worker can only mean the worker itself is being cancelled.
    """
    child = asyncio.create_task(_attempt(task), name=f"attempt-{task.id}-{task.attempts}")
    try:
        # asyncio.wait() does not forward our cancellation to `child`: we decide.
        await asyncio.wait({child})
    except asyncio.CancelledError:
        child.cancel()
        # Let the operation run its cleanup. An operation that swallows cancellation
        # and never finishes would block shutdown: operations must be cooperative.
        await asyncio.wait({child})
        raise
    return child


async def execute(task: Task[Any], sleep: Sleep = asyncio.sleep) -> None:
    """Run all attempts of `task`. Business errors end in FAILED and never escape.
    Only cancellation of the worker escapes (as CancelledError)."""
    policy = task.retry
    while True:
        task._transition(TaskStatus.RUNNING)
        try:
            attempt = await _run_attempt(task)
        except asyncio.CancelledError:
            task._cancel()
            raise

        try:
            result = attempt.result()  # synchronous: re-raises the attempt's outcome
        except asyncio.CancelledError as exc:
            # The attempt's own task was cancelled: by the operation itself or by
            # something it handed its task to. A business failure, never retried.
            task._fail(exc)
            return
        except Exception as exc:
            if not policy.should_retry(exc, task.attempts):
                task._fail(exc)
                return
            task._retrying(exc)
        else:
            task._succeed(result)
            return

        try:
            await sleep(policy.delay(task.attempts))
        except asyncio.CancelledError:
            task._cancel()
            raise


async def worker_loop(
    queue: asyncio.PriorityQueue[QueueEntry],
    metrics: ConcurrencyMetrics,
    on_finished: Callable[[Task[Any]], None],
    sleep: Sleep = asyncio.sleep,
) -> None:
    """Long-lived consumer. Exits only by cancellation (engine shutdown)."""
    while True:
        _, _, task = await queue.get()
        # From here on nothing may skip the `finally`: a task never reported
        # as finished would make engine.join() wait forever.
        metrics.enter()
        try:
            await execute(task, sleep)
        finally:
            metrics.exit()
            queue.task_done()
            # Not terminal only if execute() itself crashed (an engine bug). Don't
            # report it then: an assertion here would mask the real error. The
            # supervisor's cleanup cancels such a task.
            if task.is_terminal:
                on_finished(task)
