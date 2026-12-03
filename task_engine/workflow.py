"""Workflow definition: nodes, dependencies, validation.

A `Workflow` is a *definition*, not an execution. It is validated and frozen when it
is first submitted; every submission creates an independent `WorkflowRun` with its own
engine `Task` objects (a `Task` carries runtime state and can run only once).
"""

from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from .context import ExecutionContext
from .models import Task
from .retry import RetryPolicy

ContextOperation = Callable[[ExecutionContext], Awaitable[Any]]


# ---------- errors ----------


class WorkflowValidationError(ValueError):
    """The workflow definition is invalid. Raised before any of its tasks runs."""


class DuplicateNodeError(WorkflowValidationError):
    pass


class UnknownDependencyError(WorkflowValidationError):
    pass


class SelfDependencyError(WorkflowValidationError):
    pass


class CyclicDependencyError(WorkflowValidationError):
    def __init__(self, cycle: list[str]) -> None:
        super().__init__("cyclic dependency: " + " -> ".join(cycle))
        self.cycle = cycle


class WorkflowFrozenError(RuntimeError):
    """The graph was changed after the workflow had been submitted."""


# ---------- node definitions ----------


@dataclass(frozen=True, slots=True)
class ContextTask:
    """A workflow node whose operation receives an `ExecutionContext`.

    Plain `Task` objects stay valid workflow nodes for zero-argument operations; use
    `ContextTask` when the operation needs the results of its dependencies. The two
    are told apart by type, explicitly, never by inspecting the function signature.
    """

    id: str
    operation: ContextOperation
    name: str = ""
    priority: int = 0
    timeout: float | None = 30.0
    retry: RetryPolicy = field(default_factory=RetryPolicy)

    def __post_init__(self) -> None:
        if not self.id:
            raise ValueError("task id must be a non-empty string")
        if self.timeout is not None and not self.timeout > 0:  # also rejects NaN
            raise ValueError("timeout must be > 0 or None")


@dataclass(frozen=True, slots=True)
class NodeSpec:
    """Immutable snapshot of one node's definition, taken when the node is added."""

    id: str
    name: str
    priority: int
    timeout: float | None
    retry: RetryPolicy
    call: ContextOperation


def _ignore_context(operation: Callable[[], Awaitable[Any]]) -> ContextOperation:
    def call(_context: ExecutionContext) -> Awaitable[Any]:
        return operation()

    return call


def _snapshot(task: Task[Any] | ContextTask) -> NodeSpec:
    if isinstance(task, ContextTask):
        call = task.operation
    else:
        # The Task is used as a template only: it is never submitted itself, so a
        # workflow can run any number of times. Validate its definition now.
        task._validate()
        call = _ignore_context(task.operation)
    return NodeSpec(
        id=task.id,
        name=task.name or task.id,
        priority=task.priority,
        timeout=task.timeout,
        retry=task.retry,
        call=call,
    )


# ---------- compiled graph ----------


@dataclass(frozen=True, slots=True)
class Graph:
    """Validated, immutable DAG. Iteration orders follow insertion order."""

    nodes: tuple[str, ...]
    specs: Mapping[str, NodeSpec]
    dependencies: Mapping[str, tuple[str, ...]]  # node -> what it waits for
    dependents: Mapping[str, tuple[str, ...]]  # node -> who waits for it (reverse index)

    @property
    def roots(self) -> tuple[str, ...]:
        return tuple(n for n in self.nodes if not self.dependencies[n])

    @property
    def edge_count(self) -> int:
        return sum(len(d) for d in self.dependencies.values())


def find_cycle(nodes: Iterable[str], dependencies: Mapping[str, Iterable[str]]) -> list[str] | None:
    """Iterative DFS, O(V + E). Returns one cycle as a path `[a, b, ..., a]`, or None.

    Iterative on purpose: a recursive DFS hits the recursion limit on a long chain.
    """
    white, grey, black = 0, 1, 2
    color = dict.fromkeys(nodes, white)
    for start in color:
        if color[start] != white:
            continue
        color[start] = grey
        path = [start]
        stack = [iter(dependencies[start])]
        while stack:
            for nxt in stack[-1]:
                if color[nxt] == grey:  # back edge: nxt is on the current path
                    return [*path[path.index(nxt) :], nxt]
                if color[nxt] == white:
                    color[nxt] = grey
                    path.append(nxt)
                    stack.append(iter(dependencies[nxt]))
                    break
            else:  # all dependencies of path[-1] explored
                color[path.pop()] = black
                stack.pop()
    return None


# ---------- workflow ----------


class Workflow:
    """Mutable while being built; frozen on first submit.

    Imperative:  wf.add_task(task_c, depends_on={"A", "B"})
    Declarative: Workflow(id=..., tasks=[...], dependencies={"C": {"A", "B"}})

    Checked immediately: duplicate ids, self-dependency, a dependency entry for a
    task that is not in `tasks`. Checked by validate() / on submit (dependencies may
    be declared before the task they refer to is added): unknown dependencies,
    cycles, empty workflow. Disconnected subgraphs and several roots/leaves are fine.
    """

    def __init__(
        self,
        id: str,
        name: str = "",
        *,
        tasks: Iterable[Task[Any] | ContextTask] = (),
        dependencies: Mapping[str, Iterable[str]] | None = None,
    ) -> None:
        if not id:
            raise ValueError("workflow id must be a non-empty string")
        self.id = id
        self.name = name or id
        self._specs: dict[str, NodeSpec] = {}
        self._dependencies: dict[str, tuple[str, ...]] = {}
        self._graph: Graph | None = None  # set when frozen

        dependencies = dict(dependencies or {})
        tasks = list(tasks)
        task_ids = {t.id for t in tasks}
        if unknown := sorted(set(dependencies) - task_ids):
            raise UnknownDependencyError(f"dependencies given for unknown tasks: {unknown}")
        for task in tasks:
            self.add_task(task, depends_on=dependencies.get(task.id, ()))

    def add_task(self, task: Task[Any] | ContextTask, *, depends_on: Iterable[str] = ()) -> None:
        if self._graph is not None:
            raise WorkflowFrozenError(f"workflow {self.id!r} was submitted; its graph is frozen")
        if isinstance(depends_on, str):
            # A bare string would silently become a set of one-character ids.
            raise TypeError("depends_on must be a collection of task ids, not a str")
        if task.id in self._specs:
            raise DuplicateNodeError(f"duplicate task id {task.id!r} in workflow {self.id!r}")
        deps = tuple(dict.fromkeys(depends_on))  # de-duplicate, keep order
        if task.id in deps:
            raise SelfDependencyError(f"task {task.id!r} depends on itself")
        self._specs[task.id] = _snapshot(task)
        self._dependencies[task.id] = deps

    def validate(self) -> Graph:
        """Check the whole graph and build its indexes. Does not freeze."""
        if not self._specs:
            raise WorkflowValidationError(f"workflow {self.id!r} has no tasks")
        for node, deps in self._dependencies.items():
            if missing := [d for d in deps if d not in self._specs]:
                raise UnknownDependencyError(f"task {node!r} depends on unknown task(s) {missing}")
        if cycle := find_cycle(self._specs, self._dependencies):
            raise CyclicDependencyError(cycle)

        dependents: dict[str, list[str]] = {n: [] for n in self._specs}
        for node, deps in self._dependencies.items():
            for dep in deps:
                dependents[dep].append(node)
        return Graph(
            nodes=tuple(self._specs),
            specs=MappingProxyType(dict(self._specs)),
            dependencies=MappingProxyType(dict(self._dependencies)),
            dependents=MappingProxyType({n: tuple(d) for n, d in dependents.items()}),
        )

    def _freeze(self) -> Graph:
        """Validate (if not yet frozen) and freeze. Idempotent: resubmitting reuses
        the same graph."""
        if self._graph is None:
            self._graph = self.validate()
        return self._graph

    @property
    def frozen(self) -> bool:
        return self._graph is not None

    @property
    def task_ids(self) -> tuple[str, ...]:
        return tuple(self._specs)

    def dependencies_of(self, task_id: str) -> tuple[str, ...]:
        return self._dependencies[task_id]

    def __repr__(self) -> str:
        return f"Workflow(id={self.id!r}, tasks={len(self._specs)}, frozen={self.frozen})"
