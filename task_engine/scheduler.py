"""Per-run DAG scheduling: readiness (Kahn), failure propagation, run lifecycle.

Everything here is synchronous and knows nothing about workers or queues. The
orchestrator feeds it completion events and dispatches whatever becomes ready.
"""

import asyncio
import uuid
from collections import Counter, deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from .context import ExecutionContext
from .models import Task
from .states import TaskStatus
from .workflow import Graph


@dataclass(frozen=True, slots=True)
class TaskCompleted:
    """Published (never awaited) by the engine side when a node's task is terminal."""

    task_id: str  # node id, local to the workflow
    workflow_id: str
    run_id: str
    status: TaskStatus


class DependencyFailedError(RuntimeError):
    """Set as `Task.error` of a SKIPPED node."""

    def __init__(self, task_id: str, dependency: str, root_cause: str) -> None:
        detail = "" if dependency == root_cause else f" (because {root_cause!r} failed)"
        super().__init__(
            f"task {task_id!r} skipped: dependency {dependency!r} did not succeed{detail}"
        )
        self.task_id = task_id
        self.dependency = dependency  # the direct parent that did not succeed
        self.root_cause = root_cause  # the task that actually FAILED


class ResultNotAvailableError(LookupError):
    pass


class DagState:
    """Incremental topological scheduling (Kahn's algorithm) for one run.

    - remaining[n]: dependencies of n that have not succeeded yet
    - graph.dependents: reverse index, so a completion touches only its out-edges

    complete(n) is O(out-degree); a whole run is O(V + E).
    """

    def __init__(self, graph: Graph) -> None:
        self._graph = graph
        self._remaining = {n: len(graph.dependencies[n]) for n in graph.nodes}
        self._settled: set[str] = set()  # succeeded, or removed from scheduling

    def roots(self) -> list[str]:
        return [n for n in self._graph.nodes if self._remaining[n] == 0]

    def succeeded(self, node: str) -> list[str]:
        """Mark `node` successful; return the dependents that just became ready.
        A node with several parents reaches 0 exactly once, so it is released once."""
        self._settled.add(node)
        ready = []
        for child in self._graph.dependents[node]:
            self._remaining[child] -= 1
            if self._remaining[child] == 0 and child not in self._settled:
                ready.append(child)
        return ready

    def prune_downstream(self, node: str) -> list[tuple[str, str]]:
        """`node` ended without success: remove everything that transitively depends
        on it. Returns (pruned node, the parent it was reached through), BFS order.
        Independent branches are untouched."""
        self._settled.add(node)
        pruned = []
        frontier = deque([node])
        while frontier:
            parent = frontier.popleft()
            for child in self._graph.dependents[parent]:
                if child not in self._settled:
                    self._settled.add(child)
                    pruned.append((child, parent))
                    frontier.append(child)
        return pruned


class WorkflowStatus(StrEnum):
    PENDING = "pending"  # created, not started
    RUNNING = "running"  # has non-terminal tasks
    SUCCESS = "success"  # every task succeeded
    FAILED = "failed"  # all terminal; some task FAILED (and its dependents SKIPPED)
    CANCELLED = "cancelled"  # all terminal; the run was cancelled


WORKFLOW_TERMINAL = frozenset(
    {WorkflowStatus.SUCCESS, WorkflowStatus.FAILED, WorkflowStatus.CANCELLED}
)


class WorkflowRun:
    """One execution of a workflow; also the handle returned to the client.

    Final status, in order of precedence (decided once, when the last task is terminal):
    1. CANCELLED if cancellation was requested (immediate shutdown): an operator's
       decision explains the outcome better than failures it may have caused.
       Per-task statuses still show which tasks failed before that.
    2. FAILED if any task FAILED.
    3. CANCELLED if any task was cancelled for another reason (e.g. the engine died).
    4. SUCCESS otherwise.
    """

    def __init__(self, graph: Graph, *, workflow_id: str, workflow_name: str) -> None:
        self.run_id = uuid.uuid4().hex  # hex only: never contains the "/" below
        self.workflow_id = workflow_id
        self.workflow_name = workflow_name
        self._graph = graph
        self._dag = DagState(graph)
        self._status = WorkflowStatus.PENDING
        self._done = asyncio.Event()
        self._cancel_requested = False
        self._unfinished = len(graph.nodes)
        self._finished: set[str] = set()
        # Fresh engine tasks per run. Engine ids are namespaced by run, so equal local
        # ids in different workflows (or two runs of one workflow) never collide.
        self._tasks: dict[str, Task[Any]] = {}
        for node in graph.nodes:
            spec = graph.specs[node]
            self._tasks[node] = Task(
                id=f"{self.run_id}/{node}",
                operation=self._operation_for(node),
                name=f"{workflow_id}.{spec.name}",
                priority=spec.priority,
                timeout=spec.timeout,
                retry=spec.retry,
            )
            # The run indexes these tasks by id from now on: freeze the definition
            # now, not only when the engine accepts the task (it may stay PENDING long).
            self._tasks[node]._freeze()

    # ---------- driven by the orchestrator ----------

    def _start(self) -> list[str]:
        self._status = WorkflowStatus.RUNNING
        return self._dag.roots()

    def _node_finished(self, node: str) -> list[str]:
        """React to a terminal node. Returns nodes that became ready.
        Idempotent: a node already accounted for is ignored."""
        if node in self._finished:
            return []
        task = self._tasks[node]
        assert task.is_terminal, f"{node} reported finished in state {task.status}"
        self._mark_finished(node)

        if task.status is TaskStatus.SUCCESS:
            return self._dag.succeeded(node)
        for child, via in self._dag.prune_downstream(node):
            child_task = self._tasks[child]
            # Downstream nodes have an unfinished parent, so they were never
            # dispatched: they are still PENDING.
            if task.status is TaskStatus.CANCELLED:
                child_task._cancel()
            else:  # FAILED or SKIPPED
                root = node if task.status is TaskStatus.FAILED else self._root_cause(node)
                child_task._skip(DependencyFailedError(child, via, root))
            self._mark_finished(child)
        return []

    def _cancel_pending(self) -> None:
        """Immediate shutdown: cancel every node the engine does not own yet.
        Tasks inside the engine are cancelled by the engine and reported as events."""
        self._cancel_requested = True
        for node, task in self._tasks.items():
            if task.status is TaskStatus.PENDING:
                task._cancel()
                self._node_finished(node)

    def _abort(self) -> None:
        """Failure-safe cleanup for the CLOSED invariant. Deliberately bypasses the
        scheduling path (DagState, propagation, _node_finished), which may be what
        failed: it only moves tasks to a terminal state and sets the final status."""
        for task in self._tasks.values():
            if not task.is_terminal:
                task._cancel()
        self._unfinished = 0
        self._finalize()

    def _mark_finished(self, node: str) -> None:
        self._finished.add(node)
        self._unfinished -= 1

    def _root_cause(self, node: str) -> str:
        error = self._tasks[node].error
        return error.root_cause if isinstance(error, DependencyFailedError) else node

    @property
    def _all_finished(self) -> bool:
        return self._unfinished == 0

    def _finalize(self) -> None:
        if self._status in WORKFLOW_TERMINAL:
            return
        statuses = {t.status for t in self._tasks.values()}
        if self._cancel_requested:
            self._status = WorkflowStatus.CANCELLED
        elif TaskStatus.FAILED in statuses:
            self._status = WorkflowStatus.FAILED
        elif TaskStatus.CANCELLED in statuses:
            self._status = WorkflowStatus.CANCELLED
        else:
            self._status = WorkflowStatus.SUCCESS
        self._done.set()

    def _operation_for(self, node: str) -> Callable[[], Awaitable[Any]]:
        spec = self._graph.specs[node]

        async def operation() -> Any:
            # Built on every attempt, when all dependencies are guaranteed SUCCESS.
            return await spec.call(self._context_for(node))

        return operation

    def _context_for(self, node: str) -> ExecutionContext:
        return ExecutionContext(
            workflow_id=self.workflow_id,
            run_id=self.run_id,
            task_id=node,
            results={d: self._tasks[d].result for d in self._graph.dependencies[node]},
        )

    # ---------- client API ----------

    async def wait(self) -> WorkflowStatus:
        """Wait until every task of this run is terminal."""
        await self._done.wait()
        return self._status

    @property
    def status(self) -> WorkflowStatus:
        return self._status

    @property
    def done(self) -> bool:
        return self._done.is_set()

    def task(self, task_id: str) -> Task[Any]:
        return self._tasks[task_id]

    def has_task(self, task_id: str) -> bool:
        return task_id in self._tasks

    def tasks(self) -> dict[str, Task[Any]]:
        return dict(self._tasks)

    def get_result(self, task_id: str) -> Any:
        task = self._tasks[task_id]
        if task.status is not TaskStatus.SUCCESS:
            raise ResultNotAvailableError(f"task {task_id!r} is {task.status}, it has no result")
        return task.result

    def stats(self) -> dict[str, int]:
        counts = Counter(t.status.value for t in self._tasks.values())
        return {s.value: counts.get(s.value, 0) for s in TaskStatus}

    def __repr__(self) -> str:
        return (
            f"WorkflowRun(workflow_id={self.workflow_id!r}, run_id={self.run_id[:8]}, "
            f"status={self._status.value})"
        )
