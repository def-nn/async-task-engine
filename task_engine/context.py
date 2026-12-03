"""ExecutionContext: what a workflow node may see of the run it belongs to."""

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any


class UndeclaredDependencyError(LookupError):
    """A node asked for the result of a task it does not declare as a dependency."""


class ExecutionContext:
    """Read-only view of one run, built for one node.

    Exposes only the results of the node's *direct, declared* dependencies. Not a
    global store: two runs of the same workflow never see each other's results, and
    a node cannot reach a task it did not declare (declare the dependency instead).

    Read-only is shallow: the mapping cannot be changed, the result objects are the
    dependencies' own objects, not copies (copying is costly and not always
    possible). Nodes must not mutate the results they receive: two nodes with the
    same parent share one object, and the outcome would depend on execution order.
    Return a new value instead.
    """

    __slots__ = ("_results", "run_id", "task_id", "workflow_id")

    def __init__(
        self, *, workflow_id: str, run_id: str, task_id: str, results: Mapping[str, Any]
    ) -> None:
        self.workflow_id = workflow_id
        self.run_id = run_id
        self.task_id = task_id
        self._results: Mapping[str, Any] = MappingProxyType(dict(results))

    def get_result(self, task_id: str) -> Any:
        try:
            return self._results[task_id]
        except KeyError:
            raise UndeclaredDependencyError(
                f"task {self.task_id!r} does not depend on {task_id!r}; "
                f"declared: {sorted(self._results)}"
            ) from None

    @property
    def results(self) -> Mapping[str, Any]:
        """Results of all declared dependencies (read-only)."""
        return self._results

    def __repr__(self) -> str:
        return (
            f"ExecutionContext(workflow_id={self.workflow_id!r}, run_id={self.run_id!r}, "
            f"task_id={self.task_id!r}, dependencies={sorted(self._results)})"
        )
