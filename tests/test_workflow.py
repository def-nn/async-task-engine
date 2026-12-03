import itertools

import pytest

from task_engine import (
    ContextTask,
    CyclicDependencyError,
    DuplicateNodeError,
    ExecutionContext,
    Orchestrator,
    SelfDependencyError,
    Task,
    UnknownDependencyError,
    Workflow,
    WorkflowFrozenError,
    WorkflowValidationError,
)
from task_engine.workflow import find_cycle


async def _ok() -> str:
    return "ok"


def t(task_id: str) -> Task[str]:
    return Task(id=task_id, operation=_ok)


def chain(*ids: str) -> Workflow:
    wf = Workflow(id="wf")
    previous: set[str] = set()
    for i in ids:
        wf.add_task(t(i), depends_on=previous)
        previous = {i}
    return wf


# ---------- rejected definitions ----------


def test_duplicate_id_rejected_imperative_and_declarative() -> None:
    wf = Workflow(id="wf")
    wf.add_task(t("A"))
    with pytest.raises(DuplicateNodeError):
        wf.add_task(t("A"))
    with pytest.raises(DuplicateNodeError):
        Workflow(id="wf", tasks=[t("A"), t("A")])


def test_unknown_dependency_rejected() -> None:
    wf = Workflow(id="wf")
    wf.add_task(t("A"), depends_on={"ghost"})
    with pytest.raises(UnknownDependencyError, match="ghost"):
        wf.validate()
    # Declarative: a dependency entry for a task that does not exist.
    with pytest.raises(UnknownDependencyError, match="Z"):
        Workflow(id="wf", tasks=[t("A")], dependencies={"Z": {"A"}})


def test_self_dependency_rejected() -> None:
    with pytest.raises(SelfDependencyError):
        Workflow(id="wf").add_task(t("A"), depends_on={"A"})


@pytest.mark.parametrize(
    "dependencies",
    [
        {"A": {"B"}, "B": {"A"}},
        {"A": {"C"}, "B": {"A"}, "C": {"B"}},
        {"A": set(), "B": {"A", "D"}, "C": {"B"}, "D": {"C"}},  # cycle not through root
    ],
)
def test_cycle_rejected_with_its_path(dependencies: dict[str, set[str]]) -> None:
    wf = Workflow(id="wf", tasks=[t(i) for i in dependencies], dependencies=dependencies)
    with pytest.raises(CyclicDependencyError) as info:
        wf.validate()
    cycle = info.value.cycle
    assert cycle[0] == cycle[-1]
    # Every step of the reported path is a real edge.
    for node, dep in itertools.pairwise(cycle):
        assert dep in dependencies[node]


def test_cycle_detection_is_iterative_long_chain() -> None:
    n = 5000  # deeper than the default recursion limit
    deps = {f"n{i}": [f"n{i + 1}"] for i in range(n)} | {f"n{n}": ["n0"]}
    cycle = find_cycle(deps, deps)
    assert cycle is not None and len(cycle) == n + 2
    deps[f"n{n}"] = []
    assert find_cycle(deps, deps) is None


def test_empty_workflow_rejected() -> None:
    with pytest.raises(WorkflowValidationError):
        Workflow(id="wf").validate()


def test_depends_on_str_is_a_type_error() -> None:
    wf = Workflow(id="wf")
    wf.add_task(t("AB"))
    with pytest.raises(TypeError):
        wf.add_task(t("C"), depends_on="AB")  # would silently mean {"A", "B"}


def test_invalid_task_definition_rejected() -> None:
    with pytest.raises(ValueError):
        ContextTask(id="x", operation=lambda ctx: _ok(), timeout=float("nan"))
    template = t("A")
    template.timeout = -1  # still writable: the template was never submitted
    with pytest.raises(ValueError):
        Workflow(id="wf").add_task(template)


# ---------- allowed shapes ----------


def test_disconnected_subgraphs_and_several_roots_and_leaves_allowed() -> None:
    wf = Workflow(
        id="wf",
        tasks=[t(i) for i in "ABCDEF"],
        dependencies={"C": {"A", "B"}, "D": {"C"}, "E": {"C"}},  # F is an island
    )
    graph = wf.validate()
    assert graph.roots == ("A", "B", "F")
    assert graph.dependents["C"] == ("D", "E")
    assert graph.edge_count == 4


def test_forward_references_allowed_until_validation() -> None:
    wf = Workflow(id="wf")
    wf.add_task(t("B"), depends_on={"A"})
    wf.add_task(t("A"))
    assert wf.validate().roots == ("A",)


def test_duplicate_dependencies_collapse() -> None:
    wf = Workflow(id="wf")
    wf.add_task(t("A"))
    wf.add_task(t("B"), depends_on=["A", "A"])
    assert wf.dependencies_of("B") == ("A",)


# ---------- freezing ----------


async def test_graph_frozen_after_submit() -> None:
    wf = chain("A", "B")
    assert not wf.frozen
    async with Orchestrator(workers=1, queue_size=1) as orchestrator:
        run = await orchestrator.submit(wf)
        assert wf.frozen
        with pytest.raises(WorkflowFrozenError):
            wf.add_task(t("C"), depends_on={"B"})
        await run.wait()
    assert set(run.tasks()) == {"A", "B"}


async def test_template_task_is_snapshotted_not_shared() -> None:
    template = Task(id="A", operation=_ok, priority=3)
    wf = Workflow(id="wf", tasks=[template])
    template.priority = 9  # after add_task: does not leak into the workflow
    async with Orchestrator(workers=1, queue_size=1) as orchestrator:
        first = await orchestrator.submit(wf)
        second = await orchestrator.submit(wf)
        await orchestrator.join()
    assert first.task("A") is not second.task("A") is not template
    assert first.task("A").priority == 3
    assert template.attempts == 0  # the template itself never ran


async def test_invalid_workflow_rejected_before_any_task_runs() -> None:
    ran: list[str] = []

    async def side_effect() -> None:
        ran.append("root")

    wf = Workflow(id="wf")
    wf.add_task(Task(id="root", operation=side_effect))
    wf.add_task(t("X"), depends_on={"Y"})
    wf.add_task(t("Y"), depends_on={"X"})
    async with Orchestrator(workers=2, queue_size=2) as orchestrator:
        with pytest.raises(CyclicDependencyError):
            await orchestrator.submit(wf)
        assert orchestrator.runs() == []
    assert ran == []
    assert not wf.frozen  # a rejected workflow can be fixed and resubmitted


def test_context_rejects_undeclared_dependency() -> None:
    ctx = ExecutionContext(workflow_id="wf", run_id="r", task_id="C", results={"B": 1})
    assert ctx.get_result("B") == 1
    with pytest.raises(LookupError, match="does not depend on 'A'"):
        ctx.get_result("A")
    with pytest.raises(TypeError):
        ctx.results["B"] = 2  # type: ignore[index]
