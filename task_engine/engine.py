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
    Lifecycle: start() -> submit()* -> join()? -> shutdown().
    start() and shutdown() must be awaited from the same asyncio task
    (the TaskGroup that owns the workers is bound to it). Prefer `async with`.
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
        self._group: asyncio.TaskGroup | None = None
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
        self._group = asyncio.TaskGroup()
        await self._group.__aenter__()
        self._workers = [
            self._group.create_task(
                worker_loop(self._queue, self._metrics, self._task_finished, self._sleep),
                name=f"worker-{i}",
            )
            for i in range(1, self._worker_count + 1)
        ]
        self._state = EngineState.RUNNING

    async def submit(self, task: Task[Any]) -> None:
        """Accept a task. Waits while the buffer is full (backpressure)."""
        if self._state is not EngineState.RUNNING:
            raise EngineClosedError(f"engine is {self._state}, not accepting tasks")
        if task.id in self._tasks:
            raise DuplicateTaskError(f"task id {task.id!r} already submitted")
        # PENDING -> QUEUED also guards against re-submitting a used Task object.
        task.transition(TaskStatus.QUEUED)
        self._tasks[task.id] = task
        self._outstanding += 1
        self._idle.clear()

        entry: QueueEntry = (task.priority, next(self._sequence), task)
        self._blocked_producers += 1
        try:
            await self._queue.put(entry)
        except asyncio.CancelledError:
            # The producer gave up before the task reached the buffer.
            task.cancel()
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
            await self._idle.wait()

    async def shutdown(self, graceful: bool = True) -> None:
        if self._state is EngineState.CLOSED:
            return
        if self._state is EngineState.CREATED:
            self._state = EngineState.CLOSED
            return
        if self._state is EngineState.CLOSING:
            raise RuntimeError("shutdown already in progress")
        self._state = EngineState.CLOSING  # from now on submit() is rejected

        if graceful:
            await self.join()  # everything accepted gets executed
            self._cancel_workers()  # all idle in queue.get(): safe to cancel
        else:
            self._cancel_workers()  # running tasks -> CANCELLED inside execute()
            await asyncio.wait(self._workers)
            await self._drain_queue()  # queued tasks -> CANCELLED

        assert self._group is not None
        await self._group.__aexit__(None, None, None)
        self._state = EngineState.CLOSED

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        # Error inside the block -> don't keep executing work nobody will read.
        await self.shutdown(graceful=exc_type is None)

    # ---------- internals ----------

    def _cancel_workers(self) -> None:
        for worker in self._workers:
            worker.cancel()

    async def _drain_queue(self) -> None:
        # Draining frees space, which wakes blocked producers, which put more
        # entries. Keep going until no producer is waiting and the buffer is empty.
        while True:
            while not self._queue.empty():
                _, _, task = self._queue.get_nowait()
                task.cancel()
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
