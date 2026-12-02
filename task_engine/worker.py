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


def _cancelled_from_outside() -> bool:
    """True if *this* asyncio task is being cancelled (shutdown, parent cancel).
    False if a CancelledError merely escaped from inside the operation."""
    current = asyncio.current_task()
    return current is not None and current.cancelling() > 0


async def execute(task: Task[Any], sleep: Sleep = asyncio.sleep) -> None:
    """Run all attempts of `task`. Business errors end in FAILED and never escape.
    Only real cancellation of the worker escapes (as CancelledError)."""
    policy = task.retry
    while True:
        task.transition(TaskStatus.RUNNING)
        try:
            # asyncio.timeout turns only ITS OWN cancellation into TimeoutError;
            # an external cancel() stays CancelledError.
            async with asyncio.timeout(task.timeout):
                result = await task.operation()
        except asyncio.CancelledError as exc:
            if _cancelled_from_outside():
                task.cancel()
                raise
            # The operation raised CancelledError itself (e.g. it awaited a task
            # someone else cancelled). That's the operation's failure, not ours:
            # swallowing it keeps the worker alive. Never retried.
            task.fail(exc)
            return
        except Exception as exc:
            if not policy.should_retry(exc, task.attempts):
                task.fail(exc)
                return
            task.transition(TaskStatus.RETRYING)
            task.error = exc  # last error stays visible while waiting
            try:
                await sleep(policy.delay(task.attempts))
            except asyncio.CancelledError:
                task.cancel()
                raise
        else:
            task.succeed(result)
            return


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
            on_finished(task)
