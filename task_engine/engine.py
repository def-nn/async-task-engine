"""TaskEngine: validation, registration, lifecycle, worker pool, shutdown."""

import asyncio
import contextlib
import itertools
from collections import Counter
from collections.abc import Callable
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


OnTaskFinished = Callable[[Task[Any]], None]


class TaskEngine:
    """
    Lifecycle: start() -> submit()* -> join()? -> shutdown(). Prefer `async with`.

    The workers' TaskGroup is owned by a supervisor task for its whole life, so
    start() and shutdown() may be called from different asyncio tasks, and a caller
    cancelled inside shutdown() does not leave the engine half-closed.
    """

    def __init__(
        self,
        workers: int,
        queue_size: int,
        *,
        sleep: Sleep = asyncio.sleep,
        on_task_finished: OnTaskFinished | None = None,
    ) -> None:
        """`on_task_finished` is called once for every accepted task when it becomes
        terminal, including tasks cancelled during shutdown cleanup. It runs inside a
        worker's `finally`, so it must be synchronous, fast, and must not raise:
        publish an event and return (the Stage II orchestrator does exactly that)."""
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
        self._failed = False  # the supervisor exited with an error
        self._failure: BaseException | None = None  # ... and this is why
        self._closed = asyncio.Event()
        self._on_task_finished = on_task_finished

    # ---------- lifecycle ----------

    async def start(self) -> None:
        if self._state is not EngineState.CREATED:
            raise RuntimeError(f"cannot start engine in state {self._state}")
        self._state = EngineState.RUNNING
        self._supervisor = asyncio.create_task(self._supervise(), name="engine-supervisor")
        try:
            await self._workers_ready.wait()
        except asyncio.CancelledError:
            # A failed __aenter__ never gets its __aexit__: nobody else would stop the
            # supervisor. Close the engine ourselves before propagating.
            with contextlib.suppress(Exception):
                await self.shutdown(graceful=False)
            raise

    async def submit(self, task: Task[Any]) -> None:
        """Accept a task. Waits while the buffer is full (backpressure)."""
        if self._state is not EngineState.RUNNING:
            raise EngineClosedError(f"engine is {self._state}, not accepting tasks")
        if task.id in self._tasks:
            raise DuplicateTaskError(f"task id {task.id!r} already submitted")
        # Definition fields are writable until now: validate them again.
        task._validate()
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
            await self._idle.wait()
        if self._failed:
            # The supervisor died and cancelled the unfinished work during cleanup.
            raise EngineClosedError("engine stopped after an internal failure; see shutdown()")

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
            self._closed.set()
            return
        if self._supervisor is None:  # CLOSED without ever starting
            return
        if self._state is EngineState.RUNNING:
            self._state = EngineState.CLOSING  # from now on submit() is rejected
        if not graceful:
            self._immediate.set()
        self._stop_requested.set()
        await asyncio.shield(self._supervisor)

    async def wait_closed(self) -> None:
        """Wait until the engine is CLOSED, for whatever reason, without requesting a
        shutdown. Never raises the engine's failure: see `failure`."""
        await self._closed.wait()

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
        except BaseException as exc:
            self._failed = True  # internal failure (or the loop cancelled us)
            self._failure = exc
            raise
        finally:
            # Every exit path, crashes included. The TaskGroup has exited, so no
            # worker is alive any more: nothing else touches the queue or the tasks.
            if self._state is EngineState.RUNNING:
                self._state = EngineState.CLOSING  # reject submit() during cleanup
            try:
                await self._close_out()
            except BaseException as exc:
                # A failed cleanup is a failure of the engine: keep the first cause
                # (the crash that led here, if any) and re-raise this one.
                self._failed = True
                if self._failure is None:
                    self._failure = exc
                raise
            finally:
                # Even after a failed cleanup the engine is CLOSED: nothing will ever
                # run in it again, and wait_closed() / start() must not wait forever.
                # The invariant may then be incomplete; shutdown() raises the error.
                self._state = EngineState.CLOSED
                self._closed.set()
                self._workers_ready.set()  # never leave start() waiting

    async def _drain_gracefully(self) -> None:
        """Wait until everything accepted is executed, or until shutdown is escalated."""
        idle = asyncio.create_task(self.join())
        escalated = asyncio.create_task(self._immediate.wait())
        try:
            await asyncio.wait({idle, escalated}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            idle.cancel()
            escalated.cancel()
            # cancel() only requests it: wait until both helpers have really finished.
            await asyncio.gather(idle, escalated, return_exceptions=True)

    def _cancel_workers(self) -> None:
        for worker in self._workers:
            worker.cancel()

    async def _close_out(self) -> None:
        """Establish the CLOSED invariant: no accepted task is left non-terminal and
        no producer is left blocked inside submit(). Workers must be gone already."""
        # Draining frees space, which wakes blocked producers, which put more
        # entries. Keep going until no producer is waiting and the buffer is empty.
        while True:
            while not self._queue.empty():
                _, _, task = self._queue.get_nowait()
                self._queue.task_done()
                if not task.is_terminal:
                    task._cancel()
                    self._notify(task)
            if self._blocked_producers == 0:
                break
            await asyncio.sleep(0)
        # After a worker crash a task can also be stuck outside the queue (RUNNING).
        for task in self._tasks.values():
            if not task.is_terminal:
                task._cancel()
                self._notify(task)
        # `_idle` is only ever set together with `_outstanding == 0`: join() would
        # spin without yielding on a set event with work outstanding.
        self._outstanding = 0
        self._idle.set()

    def _task_finished(self, task: Task[Any]) -> None:
        assert task.is_terminal, f"{task.id} reported finished in state {task.status}"
        self._outstanding -= 1
        if self._outstanding == 0:
            self._idle.set()
        self._notify(task)

    def _notify(self, task: Task[Any]) -> None:
        if self._on_task_finished is not None:
            self._on_task_finished(task)

    # ---------- read-only views ----------

    @property
    def state(self) -> EngineState:
        return self._state

    @property
    def failure(self) -> BaseException | None:
        """Why the engine stopped, if it stopped because of an internal failure."""
        return self._failure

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
