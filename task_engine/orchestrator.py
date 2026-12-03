"""Orchestrator: the control plane on top of TaskEngine (the data plane).

            submit(workflow)
                  │ validate + freeze, create WorkflowRun
                  ▼
   ┌──────── scheduler loop ◄──── events (unbounded, put_nowait) ◄──┐
   │  DagState: readiness,                                          │
   │  failure propagation                                           │ engine hook:
   ▼                                                                │ on_task_finished
 ready heap (priority, seq) ──► dispatcher loop ──► TaskEngine ─────┘
                                (waits for engine capacity)

Why no deadlock with queue_size=1: a worker only *publishes* a completion
(put_nowait on an unbounded queue) and goes back to the engine queue. The scheduler
loop never awaits the engine, so it always keeps processing completions. Only the
dispatcher awaits the engine, and the engine always makes progress without it.

Memory: the event queue and the ready heap hold at most one entry per node of the
runs currently accepted, so they are bounded by the total size of accepted
workflows, not by time. There is no admission limit on submit() yet: a client that
submits without bound grows them without bound.
"""

import asyncio
import contextlib
import heapq
import itertools
from typing import Any, Self

from .engine import EngineClosedError, EngineState, TaskEngine
from .models import Task
from .scheduler import TaskCompleted, WorkflowRun
from .states import TaskStatus
from .worker import Sleep
from .workflow import Workflow

ReadyEntry = tuple[int, int, WorkflowRun, str]  # (priority, sequence, run, node id)


class OrchestratorClosedError(EngineClosedError):
    pass


class EngineStoppedError(RuntimeError):
    """The engine closed while the orchestrator still needed it."""


class Orchestrator:
    """
    Lifecycle: start() -> submit()* -> join()? -> shutdown(). Prefer `async with`.

    Three levels of waiting:
      engine.join()        tasks accepted by the engine (NOT unready DAG nodes)
      run.wait()           every task of one workflow run
      orchestrator.join()  every accepted run

    Shutdown:
      graceful   stop accepting workflows, keep scheduling the accepted ones until
                 they are all terminal, then close the engine gracefully.
      immediate  cancel unready/ready nodes, then the engine cancels queued and
                 running ones. Every run ends CANCELLED.
    CLOSED invariant: every task of every accepted run is terminal, every run is
    terminal, no internal asyncio task is left running.
    """

    def __init__(self, workers: int, queue_size: int, *, sleep: Sleep = asyncio.sleep) -> None:
        self._engine = TaskEngine(
            workers=workers,
            queue_size=queue_size,
            sleep=sleep,
            on_task_finished=self._on_engine_task_finished,
        )
        # The engine can hold `workers` running + `queue_size` queued tasks. Submitting
        # only below that keeps the dispatcher from holding a popped task while
        # blocked, which would let it overtake higher-priority tasks that become
        # ready later. (submit() may still wait briefly; it never deadlocks.)
        self._capacity = workers + queue_size
        self._in_engine = 0  # dispatched, completion not processed yet
        self._state = EngineState.CREATED
        self._runs: dict[str, WorkflowRun] = {}
        # Engine task id -> node, only for tasks currently inside the engine.
        self._owners: dict[str, tuple[WorkflowRun, str]] = {}
        self._events: asyncio.Queue[TaskCompleted] = asyncio.Queue()  # unbounded: see top
        self._ready: list[ReadyEntry] = []
        self._sequence = itertools.count()
        self._wake_dispatcher = asyncio.Event()
        self._active = 0  # accepted runs that are not terminal yet
        self._idle = asyncio.Event()
        self._idle.set()
        self._supervisor: asyncio.Task[None] | None = None
        self._started = asyncio.Event()
        self._stop_requested = asyncio.Event()
        self._immediate = asyncio.Event()
        self._failed = False

    # ---------- lifecycle ----------

    async def start(self) -> None:
        if self._state is not EngineState.CREATED:
            raise RuntimeError(f"cannot start orchestrator in state {self._state}")
        self._state = EngineState.RUNNING
        try:
            await self._engine.start()
        except BaseException:
            self._state = EngineState.CLOSED
            raise
        self._supervisor = asyncio.create_task(self._supervise(), name="orchestrator-supervisor")
        try:
            await self._started.wait()
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await self.shutdown(graceful=False)
            raise

    async def submit(self, workflow: Workflow) -> WorkflowRun:
        """Validate, freeze and start a run of `workflow`. Raises
        WorkflowValidationError before any task runs. The same Workflow may be
        submitted again: every call creates an independent run."""
        if self._state is not EngineState.RUNNING:
            raise OrchestratorClosedError(f"orchestrator is {self._state}, not accepting workflows")
        graph = workflow._freeze()
        run = WorkflowRun(graph, workflow_id=workflow.id, workflow_name=workflow.name)
        self._runs[run.run_id] = run
        self._active += 1
        self._idle.clear()
        self._push_ready(run, run._start())
        return run

    async def join(self) -> None:
        """Wait until every accepted run is terminal."""
        while self._active:
            await self._idle.wait()
        if self._failed:
            raise OrchestratorClosedError("orchestrator stopped after an internal failure")

    async def shutdown(self, graceful: bool = True) -> None:
        """Same contract as TaskEngine.shutdown(): idempotent, escalatable with
        graceful=False, safe to cancel the caller (the shutdown keeps running)."""
        if self._state is EngineState.CREATED:
            self._state = EngineState.CLOSED
            return
        if self._supervisor is None:
            return
        if self._state is EngineState.RUNNING:
            self._state = EngineState.CLOSING
        if not graceful:
            self._immediate.set()
        self._stop_requested.set()
        await asyncio.shield(self._supervisor)

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.shutdown(graceful=exc_type is None)

    # ---------- supervisor ----------

    async def _supervise(self) -> None:
        try:
            async with asyncio.TaskGroup() as group:
                scheduler = group.create_task(self._schedule_loop(), name="dag-scheduler")
                dispatcher = group.create_task(self._dispatch_loop(), name="dag-dispatcher")
                # The engine's supervisor is not in this TaskGroup: its death would not
                # reach us. The monitor turns it into a failure of this group.
                group.create_task(self._watch_engine(), name="engine-monitor")
                self._started.set()
                await self._stop_requested.wait()
                if not self._immediate.is_set():
                    await self._drain_gracefully()
                # No more submissions to the engine from here on.
                dispatcher.cancel()
                immediate = self._immediate.is_set()
                if immediate:
                    for run in self._active_runs():
                        run._cancel_pending()
                        self._maybe_finish(run)
                    self._ready.clear()
                # Immediate: the engine cancels queued/running tasks and reports each
                # through the hook. Graceful: everything is terminal already.
                await self._engine.shutdown(graceful=not immediate)
                scheduler.cancel()
                # Normal path: apply the completions the engine reported while closing
                # (immediate shutdown) with the regular scheduling logic. The scheduler
                # loop cannot interleave: no await between cancel() and this loop.
                while not self._events.empty():
                    self._handle(self._events.get_nowait())
        except BaseException:
            self._failed = True
            raise
        finally:
            try:
                await self._close_out()
            finally:
                self._state = EngineState.CLOSED
                self._started.set()

    async def _drain_gracefully(self) -> None:
        idle = asyncio.create_task(self.join())
        escalated = asyncio.create_task(self._immediate.wait())
        try:
            await asyncio.wait({idle, escalated}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            idle.cancel()
            escalated.cancel()
            await asyncio.gather(idle, escalated, return_exceptions=True)

    async def _close_out(self) -> None:
        """Establish the CLOSED invariant on every exit path, crashes included.

        Failure-safe on purpose: it does not schedule. No _handle(), no DagState, no
        propagation: any of them may be what crashed. It stops the engine, drops
        unapplied completions and moves every remaining task to a terminal state.
        Each run is aborted independently; errors are collected, not short-circuited.
        """
        if self._state is EngineState.RUNNING:
            self._state = EngineState.CLOSING
        # Normally a no-op (already closed). After an internal failure this stops the
        # engine; its own error is reported by the monitor / the failing shutdown.
        with contextlib.suppress(Exception):
            await self._engine.shutdown(graceful=False)
        while not self._events.empty():
            self._events.get_nowait()
        self._ready.clear()
        self._owners.clear()
        errors: list[Exception] = []
        for run in self._active_runs():
            try:
                run._abort()
            except Exception as exc:
                errors.append(exc)
        self._active = 0
        self._idle.set()
        if errors:
            raise ExceptionGroup("orchestrator cleanup could not abort every run", errors)

    async def _watch_engine(self) -> None:
        """Turn an unexpected engine stop into a failure of this supervisor.
        Once shutdown is requested it steps aside: a normal shutdown must not depend
        on the monitor, and engine.shutdown() itself re-raises an engine failure."""
        closed = asyncio.create_task(self._engine.wait_closed())
        stopping = asyncio.create_task(self._stop_requested.wait())
        try:
            await asyncio.wait({closed, stopping}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            closed.cancel()
            stopping.cancel()
            await asyncio.gather(closed, stopping, return_exceptions=True)
        if self._stop_requested.is_set():
            return
        if self._state is EngineState.RUNNING:
            self._state = EngineState.CLOSING  # reject submit() from this moment
        raise EngineStoppedError(
            "engine stopped while the orchestrator was running"
        ) from self._engine.failure

    # ---------- control-plane loops ----------

    def _on_engine_task_finished(self, task: Task[Any]) -> None:
        """Engine hook, called inside a worker's `finally`: publish and return.
        Never blocks, never awaits, cannot fail (unbounded queue)."""
        owner = self._owners.get(task.id)
        if owner is None:
            return
        run, node = owner
        self._events.put_nowait(
            TaskCompleted(
                task_id=node, workflow_id=run.workflow_id, run_id=run.run_id, status=task.status
            )
        )

    async def _schedule_loop(self) -> None:
        while True:
            self._handle(await self._events.get())

    def _handle(self, event: TaskCompleted) -> None:
        """Synchronous: a completion is applied atomically, and every node it
        releases is in the ready heap before the dispatcher runs again.

        Idempotent: the owner entry is the proof that the task is still inside the
        engine. A redelivered or unknown event finds none and changes nothing."""
        run = self._runs.get(event.run_id)
        if run is None or event.task_id not in run.tasks():
            return
        if self._owners.pop(run.task(event.task_id).id, None) is None:
            return
        self._in_engine -= 1
        self._wake_dispatcher.set()
        self._push_ready(run, run._node_finished(event.task_id))
        self._maybe_finish(run)

    async def _dispatch_loop(self) -> None:
        while True:
            while not self._ready or self._in_engine >= self._capacity:
                self._wake_dispatcher.clear()
                await self._wake_dispatcher.wait()
            _, _, run, node = heapq.heappop(self._ready)
            task = run.task(node)
            if task.status is not TaskStatus.PENDING:  # cancelled while it waited
                continue
            # Registered only now: a node that never reaches the engine (SKIPPED,
            # cancelled while unready) never gets an entry to leak.
            self._owners[task.id] = (run, node)
            self._in_engine += 1
            try:
                await self._engine.submit(task)
            except EngineClosedError:
                # The engine closed under us (internal failure). The task is still
                # PENDING; the supervisor's cleanup cancels it.
                self._in_engine -= 1
                del self._owners[task.id]
                raise

    def _push_ready(self, run: WorkflowRun, nodes: list[str]) -> None:
        for node in nodes:
            heapq.heappush(self._ready, (run.task(node).priority, next(self._sequence), run, node))
        if nodes:
            self._wake_dispatcher.set()

    def _maybe_finish(self, run: WorkflowRun) -> None:
        if not run._all_finished or run.done:
            return
        run._finalize()
        self._active -= 1
        if self._active == 0:
            self._idle.set()

    def _active_runs(self) -> list[WorkflowRun]:
        return [r for r in self._runs.values() if not r.done]

    # ---------- read-only views ----------

    @property
    def state(self) -> EngineState:
        return self._state

    @property
    def engine(self) -> TaskEngine:
        """For inspection (stats, peak concurrency). Submitting to it directly
        bypasses the orchestrator and is not supported."""
        return self._engine

    @property
    def active_workflows(self) -> int:
        return self._active

    def runs(self) -> list[WorkflowRun]:
        return list(self._runs.values())

    def get_run(self, run_id: str) -> WorkflowRun:
        return self._runs[run_id]
