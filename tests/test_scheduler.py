"""DagState and WorkflowRun, driven synchronously: no engine, no event loop timing."""

import pytest

from task_engine import (
    DependencyFailedError,
    ResultNotAvailableError,
    Task,
    TaskStatus,
    Workflow,
    WorkflowStatus,
)
from task_engine.scheduler import DagState, WorkflowRun
from task_engine.workflow import Graph

# 9 vertices, 11 edges, 3 independent roots.
NINE: dict[str, set[str]] = {
    "A": set(),
    "B": set(),
    "C": set(),
    "D": {"A", "B"},
    "E": {"B", "C"},
    "F": {"C"},
    "G": {"D", "E"},
    "H": {"E", "F"},
    "I": {"G", "H"},
}


async def _ok() -> str:
    return "ok"


def graph(deps: dict[str, set[str]]) -> Graph:
    wf = Workflow(id="wf", tasks=[Task(id=n, operation=_ok) for n in deps], dependencies=deps)
    return wf.validate()


def test_nine_node_graph_shape() -> None:
    g = graph(NINE)
    assert len(g.nodes) == 9 and g.edge_count == 11
    assert g.roots == ("A", "B", "C")


@pytest.mark.parametrize("order", ["forward", "reverse"])
def test_kahn_releases_each_node_once_after_all_parents(order: str) -> None:
    dag = DagState(graph(NINE))
    ready = dag.roots()
    done: list[str] = []
    released: list[str] = list(ready)
    while ready:
        node = ready.pop(0) if order == "forward" else ready.pop()
        done.append(node)
        new = dag.succeeded(node)
        released += new
        ready += new
    assert sorted(done) == sorted(NINE)
    assert len(released) == len(set(released)) == 9  # exactly once each
    for node, deps in NINE.items():  # topological
        assert all(done.index(d) < done.index(node) for d in deps)


def test_ready_only_when_last_parent_succeeds() -> None:
    dag = DagState(graph(NINE))
    assert dag.succeeded("A") == []  # D still waits for B
    assert dag.succeeded("B") == ["D"]  # E still waits for C
    assert dag.succeeded("C") == ["E", "F"]


def test_prune_downstream_reaches_only_dependents() -> None:
    dag = DagState(graph(NINE))
    pruned = dag.prune_downstream("A")
    assert [n for n, _ in pruned] == ["D", "G", "I"]
    assert dict(pruned) == {"D": "A", "G": "D", "I": "G"}
    # Independent branches still schedule normally; pruned nodes are never released.
    assert dag.succeeded("B") == []
    assert dag.succeeded("C") == ["E", "F"]
    assert dag.succeeded("E") == []
    assert dag.succeeded("F") == ["H"]
    assert dag.succeeded("H") == []  # I was pruned via G


def _drive(run: WorkflowRun, outcome: dict[str, TaskStatus]) -> None:
    """Simulate the engine: every ready node ends with outcome.get(node, SUCCESS)."""
    ready = run._start()
    while ready:
        node = ready.pop(0)
        task = run.task(node)
        task._transition(TaskStatus.QUEUED)
        task._transition(TaskStatus.RUNNING)
        if outcome.get(node, TaskStatus.SUCCESS) is TaskStatus.SUCCESS:
            task._succeed(node.lower())
        else:
            task._fail(RuntimeError(node))
        ready += run._node_finished(node)
    assert run._all_finished
    run._finalize()


@pytest.mark.parametrize(
    ("failed", "skipped"),
    [
        ("A", {"D", "G", "I"}),
        ("C", {"E", "F", "G", "H", "I"}),
        ("F", {"H", "I"}),
        ("I", set()),
    ],
)
def test_failure_propagation_all_parents_must_succeed(failed: str, skipped: set[str]) -> None:
    run = WorkflowRun(graph(NINE), workflow_id="wf", workflow_name="wf")
    _drive(run, {failed: TaskStatus.FAILED})
    statuses = {n: t.status for n, t in run.tasks().items()}
    assert {n for n, s in statuses.items() if s is TaskStatus.FAILED} == {failed}
    assert {n for n, s in statuses.items() if s is TaskStatus.SKIPPED} == skipped
    assert {n for n, s in statuses.items() if s is TaskStatus.SUCCESS} == (
        set(NINE) - skipped - {failed}
    )
    assert run.status is WorkflowStatus.FAILED


def test_skip_reason_names_direct_parent_and_root_cause() -> None:
    run = WorkflowRun(graph(NINE), workflow_id="wf", workflow_name="wf")
    _drive(run, {"A": TaskStatus.FAILED})
    d_err, i_err = run.task("D").error, run.task("I").error
    assert isinstance(d_err, DependencyFailedError) and isinstance(i_err, DependencyFailedError)
    assert (d_err.dependency, d_err.root_cause) == ("A", "A")
    assert (i_err.dependency, i_err.root_cause) == ("G", "A")
    assert run.task("I").attempts == 0  # never ran
    with pytest.raises(ResultNotAvailableError):
        run.get_result("I")


def test_all_success() -> None:
    run = WorkflowRun(graph(NINE), workflow_id="wf", workflow_name="wf")
    _drive(run, {})
    assert run.status is WorkflowStatus.SUCCESS
    assert run.get_result("I") == "i"
    assert run.stats()["success"] == 9


def test_cancel_pending_cancels_downstream_not_skips() -> None:
    run = WorkflowRun(graph(NINE), workflow_id="wf", workflow_name="wf")
    run._start()
    a = run.task("A")
    a._transition(TaskStatus.QUEUED)  # "inside the engine": not touched by _cancel_pending
    run._cancel_pending()
    assert a.status is TaskStatus.QUEUED
    others = {t.status for n, t in run.tasks().items() if n != "A"}
    assert others == {TaskStatus.CANCELLED}
    a._cancel()  # the engine cancels it and reports it
    run._node_finished("A")
    assert run._all_finished
    run._finalize()
    assert run.status is WorkflowStatus.CANCELLED


def test_node_finished_is_idempotent() -> None:
    run = WorkflowRun(graph({"A": set(), "B": {"A"}}), workflow_id="wf", workflow_name="wf")
    run._start()
    a = run.task("A")
    for status in (TaskStatus.QUEUED, TaskStatus.RUNNING):
        a._transition(status)
    a._succeed("a")
    assert run._node_finished("A") == ["B"]
    assert run._node_finished("A") == []  # a duplicate report releases nothing twice


def test_cancelled_node_is_not_released_when_its_parent_succeeds_later() -> None:
    # Immediate shutdown cancels B while A is still inside the engine; A may still
    # finish successfully before the engine's cancellation reaches it.
    run = WorkflowRun(graph({"A": set(), "B": {"A"}}), workflow_id="wf", workflow_name="wf")
    run._start()
    a = run.task("A")
    a._transition(TaskStatus.QUEUED)
    run._cancel_pending()
    assert run.task("B").status is TaskStatus.CANCELLED
    a._transition(TaskStatus.RUNNING)
    a._succeed("a")
    assert run._node_finished("A") == []  # B must not be dispatched again
    run._finalize()
    assert run.status is WorkflowStatus.CANCELLED
