"""TaskEngine: validation, registration, lifecycle, worker pool, shutdown."""

import asyncio
import itertools
from collections import Counter
from enum import StrEnum
from typing import Any, Self

from .models import Task
from .states import TaskStatus
from .worker import ConcurrencyMetrics, QueueEntry, Sleep, worker_loop


class EngineState(StrEnum):
    CREATED = "created"
    RUNNING = "running"
    CLOSING = "closing"
    CLOSED = "closed"


class EngineClosedError(RuntimeError):
    pass


class DuplicateTaskError(ValueError):
    pass


class TaskEngine:
    """
    Lifecycle: start() -> submit()* -> join()? -> shutdown(). Prefer `async with`.

    The workers' TaskGroup is owned by a supervisor task for its whole life, so
    start() and shutdown() may be called from different asyncio tasks, and a caller
    cancelled inside shutdown() does not leave the engine half-closed.
    """

    def __init__(self, workers: int, queue_size: int, *, sleep: Sleep = asyncio.sleep) -> None:
        if workers < 1:
            raise ValueError("workers must be >= 1")
        if queue_size < 1:
            # maxsize=0 means "unbounded" in asyncio — exactly what we don't want.
            raise ValueError("queue_size must be >= 1")
        self._worker_count = workers
        self._queue: asyncio.PriorityQueue[QueueEntry] = asyncio.PriorityQueue(maxsize=queue_size)
        self._sequence = itertools.count()  # FIFO tie-breaker for equal priorities
        self._tasks: dict[str, Task[Any]] = {}  # in-memory result & state store
        self._metrics = ConcurrencyMetrics()
        self._sleep = sleep
        self._state = EngineState.CREATED
        self._supervisor: asyncio.Task[None] | None = None
        self._workers_ready = asyncio.Event()
        self._stop_requested = asyncio.Event()  # shutdown() was called
        self._immediate = asyncio.Event()  # ... with graceful=False (possibly later)
        self._workers: list[asyncio.Task[None]] = []
        self._blocked_producers = 0  # submit() calls waiting for buffer space
        # Accepted but not yet terminal. join() waits on THIS, not on queue.join():
        # the queue can't see tasks whose producer is still blocked in put().
        self._outstanding = 0
        self._idle = asyncio.Event()
        self._idle.set()

    # ---------- lifecycle ----------

    async def start(self) -> None:
        if self._state is not EngineState.CREATED:
            raise RuntimeError(f"cannot start engine in state {self._state}")
        # RUNNING before the first await: if the caller is cancelled while waiting
        # below, shutdown() still finds the supervisor and stops it.
        self._state = EngineState.RUNNING
        self._supervisor = asyncio.create_task(self._supervise(), name="engine-supervisor")
        await self._workers_ready.wait()

    async def submit(self, task: Task[Any]) -> None:
        """Accept a task. Waits while the buffer is full (backpressure)."""
        if self._state is not EngineState.RUNNING:
            raise EngineClosedError(f"engine is {self._state}, not accepting tasks")
        if task.id in self._tasks:
            raise DuplicateTaskError(f"task id {task.id!r} already submitted")
        # PENDING -> QUEUED also guards against re-submitting a used Task object,
        # and freezes the task's definition fields.
        task._transition(TaskStatus.QUEUED)
        self._tasks[task.id] = task
        self._outstanding += 1
        self._idle.clear()

        entry: QueueEntry = (task.priority, next(self._sequence), task)
        self._blocked_producers += 1
        try:
            await self._queue.put(entry)
        except asyncio.CancelledError:
            # The producer gave up before the task reached the buffer.
            task._cancel()
            self._task_finished(task)
            raise
        finally:
            self._blocked_producers -= 1

    async def join(self) -> None:
        """Wait until every accepted task is terminal, incl. ones whose producer
        is still blocked on a full buffer."""
        # Not queue.join(): it is woken by task_done() and returns even if a just-woken
        # producer adds an entry before join() resumes. Re-check after every wake-up.
        while self._outstanding:
            if self._state is EngineState.CLOSED:
                # Only possible if the supervisor died (internal worker failure):
                # these tasks will never finish. shutdown() re-raises the cause.
                raise EngineClosedError(f"engine closed with {self._outstanding} unfinished tasks")
            await self._idle.wait()

    async def shutdown(self, graceful: bool = True) -> None:
        """Stop the engine and wait until it is CLOSED.

        - Repeated calls wait for the same shutdown; graceful=False escalates a
          graceful shutdown that is already in progress.
        - Cancelling the caller does not cancel the shutdown: it keeps running in the
          supervisor, and the engine never gets stuck in CLOSING. Call shutdown()
          again to wait for it (or to escalate it).
        - An internal worker failure is re-raised here as an ExceptionGroup.
        """
        if self._state is EngineState.CREATED:
            self._state = EngineState.CLOSED
            return
        if self._supervisor is None:  # CLOSED without ever starting
            return
        if self._state is EngineState.RUNNING:
            self._state = EngineState.CLOSING  # from now on submit() is rejected
        if not graceful:
            self._immediate.set()
        self._stop_requested.set()
        await asyncio.shield(self._supervisor)

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        # Error inside the block -> don't keep executing work nobody will read.
        await self.shutdown(graceful=exc_type is None)

    # ---------- internals ----------

    async def _supervise(self) -> None:
        """Owns the workers' TaskGroup from start() to CLOSED, in one asyncio task.
        Unlike the callers of start()/shutdown(), nobody but the event loop cancels it."""
        try:
            async with asyncio.TaskGroup() as group:
                self._workers = [
                    group.create_task(
                        worker_loop(self._queue, self._metrics, self._task_finished, self._sleep),
                        name=f"worker-{i}",
                    )
                    for i in range(1, self._worker_count + 1)
                ]
                self._workers_ready.set()
                await self._stop_requested.wait()
                if not self._immediate.is_set():
                    await self._drain_gracefully()
                # Graceful: every worker is idle in queue.get(), cancelling is safe.
                # Immediate: running tasks -> CANCELLED inside execute().
                self._cancel_workers()
                await asyncio.wait(self._workers)
                await self._drain_queue()  # immediate: queued tasks -> CANCELLED
        finally:
            self._state = EngineState.CLOSED
            self._workers_ready.set()  # never leave start() waiting
            self._idle.set()  # wake join() so it can see CLOSED

    async def _drain_gracefully(self) -> None:
        """Wait until everything accepted is executed, or until shutdown is escalated."""
        idle = asyncio.create_task(self.join())
        escalated = asyncio.create_task(self._immediate.wait())
        try:
            await asyncio.wait({idle, escalated}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            idle.cancel()
            escalated.cancel()

    def _cancel_workers(self) -> None:
        for worker in self._workers:
            worker.cancel()

    async def _drain_queue(self) -> None:
        # Draining frees space, which wakes blocked producers, which put more
        # entries. Keep going until no producer is waiting and the buffer is empty.
        while True:
            while not self._queue.empty():
                _, _, task = self._queue.get_nowait()
                task._cancel()
                self._queue.task_done()
                self._task_finished(task)
            if self._blocked_producers == 0:
                return
            await asyncio.sleep(0)

    def _task_finished(self, task: Task[Any]) -> None:
        assert task.is_terminal, f"{task.id} reported finished in state {task.status}"
        self._outstanding -= 1
        if self._outstanding == 0:
            self._idle.set()

    # ---------- read-only views ----------

    @property
    def state(self) -> EngineState:
        return self._state

    @property
    def active_count(self) -> int:
        return self._metrics.active

    @property
    def peak_active(self) -> int:
        return self._metrics.peak

    @property
    def unfinished(self) -> int:
        """Accepted tasks that are not terminal yet."""
        return self._outstanding

    @property
    def alive_workers(self) -> int:
        return sum(not w.done() for w in self._workers)

    def get(self, task_id: str) -> Task[Any]:
        return self._tasks[task_id]

    def tasks(self) -> list[Task[Any]]:
        return list(self._tasks.values())

    def stats(self) -> dict[str, int]:
        counts = Counter(t.status.value for t in self._tasks.values())
        return {s.value: counts.get(s.value, 0) for s in TaskStatus}
