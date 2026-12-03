import asyncio

import pytest
from helpers import Probe, settle, wait_until

from task_engine import (
    ContextTask,
    DependencyFailedError,
    EngineState,
    ExecutionContext,
    Orchestrator,
    OrchestratorClosedError,
    RetryPolicy,
    Task,
    TaskStatus,
    UndeclaredDependencyError,
    Workflow,
    WorkflowStatus,
)


def build(
    probe: Probe,
    deps: dict[str, set[str]],
    *,
    wf_id: str = "wf",
    hold: frozenset[str] = frozenset(),
    priority: dict[str, int] | None = None,
) -> Workflow:
    priority = priority or {}
    tasks = [
        Task(id=n, operation=probe.op(f"{wf_id}.{n}", hold=n in hold), priority=priority.get(n, 0))
        for n in deps
    ]
    return Workflow(id=wf_id, tasks=tasks, dependencies=deps)


def failing(message: str = "boom") -> Task[str]:
    async def operation() -> str:
        raise ValueError(message)

    return Task(id="F", operation=operation)


def statuses(run: object) -> dict[str, TaskStatus]:
    from task_engine import WorkflowRun

    assert isinstance(run, WorkflowRun)
    return {n: t.status for n, t in run.tasks().items()}


def no_leftover_tasks() -> set[asyncio.Task[object]]:
    return {t for t in asyncio.all_tasks() if not t.done()} - {asyncio.current_task()}


# ---------- scheduling ----------


async def test_linear_dag_runs_in_order() -> None:
    probe = Probe()
    wf = build(probe, {"A": set(), "B": {"A"}, "C": {"B"}, "D": {"C"}})
    async with Orchestrator(workers=4, queue_size=4) as orchestrator:
        run = await orchestrator.submit(wf)
        assert await run.wait() is WorkflowStatus.SUCCESS
    assert probe.started == ["wf.A", "wf.B", "wf.C", "wf.D"]
    assert probe.peak == 1  # a chain has no parallelism to exploit


async def test_independent_branches_run_concurrently() -> None:
    probe = Probe()
    probe.gate.clear()
    wf = build(
        probe,
        {"L1": set(), "R1": set(), "L2": {"L1"}, "R2": {"R1"}, "join": {"L2", "R2"}},
        hold=frozenset({"L1", "R1"}),
    )
    async with Orchestrator(workers=3, queue_size=3) as orchestrator:
        run = await orchestrator.submit(wf)
        await wait_until(lambda: probe.active == 2)
        assert statuses(run)["join"] is TaskStatus.PENDING
        probe.gate.set()
        assert await run.wait() is WorkflowStatus.SUCCESS
    assert probe.started[-1] == "wf.join"


async def test_multi_parent_node_runs_exactly_once() -> None:
    calls: list[str] = []

    def op(name: str) -> Task[str]:
        async def operation() -> str:
            calls.append(name)
            await asyncio.sleep(0)
            return name

        return Task(id=name, operation=operation)

    deps = {
        "A": set(), "B": set(), "C": set(), "D": {"A", "B"}, "E": {"B", "C"},
        "F": {"C"}, "G": {"D", "E"}, "H": {"E", "F"}, "I": {"G", "H"},
    }  # fmt: skip
    wf = Workflow(id="nine", tasks=[op(n) for n in deps], dependencies=deps)
    async with Orchestrator(workers=3, queue_size=2) as orchestrator:
        run = await orchestrator.submit(wf)
        await run.wait()
    assert sorted(calls) == sorted(deps)  # each exactly once
    for node, parents in deps.items():
        assert all(calls.index(p) < calls.index(node) for p in parents)


async def test_priority_among_ready_tasks() -> None:
    probe = Probe()
    probe.gate.clear()
    deps = {"gate": set(), "p5": {"gate"}, "p0": {"gate"}, "p2": {"gate"}, "p1": {"gate"}}
    wf = build(probe, deps, hold=frozenset({"gate"}), priority={"p5": 5, "p0": 0, "p2": 2, "p1": 1})
    async with Orchestrator(workers=1, queue_size=1) as orchestrator:
        run = await orchestrator.submit(wf)
        await wait_until(lambda: probe.active == 1)
        probe.gate.set()  # all four become ready at the same moment
        await run.wait()
    assert probe.started == ["wf.gate", "wf.p0", "wf.p1", "wf.p2", "wf.p5"]


async def test_no_deadlock_with_queue_size_1() -> None:
    probe = Probe()
    fan = {f"m{i}": {"root"} for i in range(40)}
    deps = {"root": set(), **fan, "sink": set(fan)}
    async with Orchestrator(workers=1, queue_size=1) as orchestrator:
        runs = [await orchestrator.submit(build(probe, deps, wf_id=f"wf{i}")) for i in range(10)]
        await orchestrator.join()  # the per-test deadline turns a deadlock into a failure
    assert all(r.status is WorkflowStatus.SUCCESS for r in runs)
    assert len(probe.started) == 10 * 42
    assert orchestrator.engine.peak_active == 1


async def test_concurrent_workflows_with_same_local_ids() -> None:
    def make(tag: str) -> Workflow:
        async def a() -> str:
            await asyncio.sleep(0)
            return tag

        async def b(ctx: ExecutionContext) -> str:
            return f"{ctx.get_result('A')}->B"

        return Workflow(
            id="same_id",  # even the workflow ids are equal
            tasks=[Task(id="A", operation=a), ContextTask(id="B", operation=b)],
            dependencies={"B": {"A"}},
        )

    async with Orchestrator(workers=4, queue_size=2) as orchestrator:
        runs = {tag: await orchestrator.submit(make(tag)) for tag in "xyz"}
        await orchestrator.join()
    for tag, run in runs.items():
        assert run.get_result("B") == f"{tag}->B"
    assert len({r.run_id for r in runs.values()}) == 3
    assert len(orchestrator.engine.tasks()) == 6  # no engine-level id collision


async def test_same_workflow_object_submitted_twice() -> None:
    probe = Probe()
    wf = build(probe, {"A": set(), "B": {"A"}})
    async with Orchestrator(workers=2, queue_size=2) as orchestrator:
        first = await orchestrator.submit(wf)
        second = await orchestrator.submit(wf)
        await orchestrator.join()
    assert first.status is second.status is WorkflowStatus.SUCCESS
    assert probe.started.count("wf.A") == 2


# ---------- failures ----------


async def test_transitive_skip_and_independent_branch_survives() -> None:
    probe = Probe()
    wf = Workflow(id="wf")
    wf.add_task(failing())
    wf.add_task(Task(id="S1", operation=probe.op("S1")), depends_on={"F"})
    wf.add_task(Task(id="S2", operation=probe.op("S2")), depends_on={"S1"})
    wf.add_task(Task(id="ok1", operation=probe.op("ok1")))
    wf.add_task(Task(id="ok2", operation=probe.op("ok2")), depends_on={"ok1"})
    async with Orchestrator(workers=2, queue_size=2) as orchestrator:
        run = await orchestrator.submit(wf)
        assert await run.wait() is WorkflowStatus.FAILED
    assert statuses(run) == {
        "F": TaskStatus.FAILED,
        "S1": TaskStatus.SKIPPED,
        "S2": TaskStatus.SKIPPED,
        "ok1": TaskStatus.SUCCESS,
        "ok2": TaskStatus.SUCCESS,
    }
    assert sorted(probe.started) == ["ok1", "ok2"]
    s2 = run.task("S2").error
    assert isinstance(s2, DependencyFailedError)
    assert (s2.dependency, s2.root_cause) == ("S1", "F")


async def test_retry_does_not_skip_prematurely() -> None:
    attempts: list[int] = []
    backoff_entered = asyncio.Event()
    backoff_release = asyncio.Event()

    async def controlled_sleep(_: float) -> None:
        backoff_entered.set()
        await backoff_release.wait()

    async def flaky() -> str:
        attempts.append(1)
        if len(attempts) == 1:
            raise ConnectionError("transient")
        return "data"

    async def consume(ctx: ExecutionContext) -> str:
        return f"used {ctx.get_result('flaky')}"

    wf = Workflow(id="wf")
    wf.add_task(Task(id="flaky", operation=flaky, retry=RetryPolicy(max_retries=2)))
    wf.add_task(ContextTask(id="child", operation=consume), depends_on={"flaky"})
    async with Orchestrator(workers=1, queue_size=1, sleep=controlled_sleep) as orchestrator:
        run = await orchestrator.submit(wf)
        await backoff_entered.wait()
        await settle()
        # Failed attempt, not a failed task: nothing propagates yet.
        assert statuses(run) == {"flaky": TaskStatus.RETRYING, "child": TaskStatus.PENDING}
        assert run.status is WorkflowStatus.RUNNING
        backoff_release.set()
        assert await run.wait() is WorkflowStatus.SUCCESS
    assert run.get_result("child") == "used data"
    assert run.task("flaky").attempts == 2


async def test_results_flow_between_nodes() -> None:
    async def fetch_prices() -> list[int]:
        return [100, 101]

    async def fetch_news() -> list[str]:
        return ["rate cut"]

    async def analyze(ctx: ExecutionContext) -> dict[str, object]:
        return {"prices": ctx.get_result("prices"), "news": ctx.get_result("news")}

    async def report(ctx: ExecutionContext) -> str:
        analysis = ctx.get_result("analysis")
        assert set(ctx.results) == {"analysis"}  # only direct dependencies are visible
        return f"{len(analysis['prices'])} prices, {len(analysis['news'])} articles"

    wf = Workflow(id="market_research")
    wf.add_task(Task(id="prices", operation=fetch_prices))
    wf.add_task(Task(id="news", operation=fetch_news))
    wf.add_task(ContextTask(id="analysis", operation=analyze), depends_on={"prices", "news"})
    wf.add_task(ContextTask(id="report", operation=report), depends_on={"analysis"})
    async with Orchestrator(workers=3, queue_size=10) as orchestrator:
        handle = await orchestrator.submit(wf)
        await handle.wait()
    assert handle.status is WorkflowStatus.SUCCESS
    assert handle.get_result("analysis") == {"prices": [100, 101], "news": ["rate cut"]}
    assert handle.get_result("report") == "2 prices, 1 articles"


async def test_transitive_result_access_fails_the_node() -> None:
    async def a() -> int:
        return 1

    async def b() -> int:
        return 2

    async def c(ctx: ExecutionContext) -> int:
        return int(ctx.get_result("A"))  # A is a grandparent, not declared

    wf = Workflow(
        id="wf",
        tasks=[
            Task(id="A", operation=a),
            Task(id="B", operation=b),
            ContextTask(id="C", operation=c),
        ],
        dependencies={"B": {"A"}, "C": {"B"}},
    )
    async with Orchestrator(workers=1, queue_size=1) as orchestrator:
        run = await orchestrator.submit(wf)
        assert await run.wait() is WorkflowStatus.FAILED
    assert isinstance(run.task("C").error, UndeclaredDependencyError)


# ---------- lifecycle ----------


async def test_wait_for_one_workflow_while_another_runs() -> None:
    probe = Probe()
    probe.gate.clear()
    slow = build(probe, {"A": set(), "B": {"A"}}, wf_id="slow", hold=frozenset({"A"}))
    fast = build(probe, {"A": set(), "B": {"A"}}, wf_id="fast")
    async with Orchestrator(workers=2, queue_size=2) as orchestrator:
        slow_run = await orchestrator.submit(slow)
        fast_run = await orchestrator.submit(fast)
        assert await fast_run.wait() is WorkflowStatus.SUCCESS
        assert not slow_run.done
        assert orchestrator.active_workflows == 1
        probe.gate.set()
        await orchestrator.join()
    assert slow_run.status is WorkflowStatus.SUCCESS


async def test_engine_join_does_not_mean_workflow_done() -> None:
    probe = Probe()
    probe.gate.clear()
    wf = build(probe, {"A": set(), "B": {"A"}}, hold=frozenset({"A"}))
    async with Orchestrator(workers=1, queue_size=1) as orchestrator:
        run = await orchestrator.submit(wf)
        await wait_until(lambda: probe.active == 1)
        probe.gate.set()
        await orchestrator.engine.join()  # A is done; B may not even be in the engine yet
        await run.wait()
        assert run.status is WorkflowStatus.SUCCESS


async def test_graceful_shutdown_finishes_blocked_dag_nodes() -> None:
    probe = Probe()
    probe.gate.clear()
    wf = build(probe, {"A": set(), "B": {"A"}, "C": {"B"}}, hold=frozenset({"A"}))
    orchestrator = Orchestrator(workers=1, queue_size=1)
    await orchestrator.start()
    run = await orchestrator.submit(wf)
    await wait_until(lambda: probe.active == 1)

    closing = asyncio.create_task(orchestrator.shutdown())
    await settle()
    assert not closing.done()
    assert orchestrator.state is EngineState.CLOSING
    assert statuses(run)["C"] is TaskStatus.PENDING  # not in the engine yet
    with pytest.raises(OrchestratorClosedError):
        await orchestrator.submit(build(probe, {"X": set()}, wf_id="late"))

    probe.gate.set()
    await closing
    assert orchestrator.state is EngineState.CLOSED
    assert run.status is WorkflowStatus.SUCCESS
    assert probe.started == ["wf.A", "wf.B", "wf.C"]
    assert not no_leftover_tasks()


async def test_immediate_shutdown_makes_every_node_terminal() -> None:
    probe = Probe()
    probe.gate.clear()
    finished = build(probe, {"done": set()}, wf_id="finished")
    wide: dict[str, set[str]] = {"run1": set(), "run2": set(), **{f"q{i}": set() for i in range(5)}}
    deps = {**wide, "after": {"run1"}, "last": {"after", "q0"}}
    wf = build(probe, deps, wf_id="big", hold=frozenset(wide))
    orchestrator = Orchestrator(workers=2, queue_size=2)
    await orchestrator.start()
    done_run = await orchestrator.submit(finished)
    await done_run.wait()
    run = await orchestrator.submit(wf)
    await wait_until(lambda: probe.active == 2)
    await settle()  # queue full, dispatcher waiting for capacity

    await orchestrator.shutdown(graceful=False)

    assert orchestrator.state is EngineState.CLOSED
    assert run.status is WorkflowStatus.CANCELLED
    assert set(statuses(run).values()) == {TaskStatus.CANCELLED}
    assert done_run.status is WorkflowStatus.SUCCESS  # finished runs are left alone
    assert orchestrator.engine.unfinished == 0
    assert orchestrator.active_workflows == 0
    assert not no_leftover_tasks()


async def test_graceful_shutdown_can_be_escalated() -> None:
    probe = Probe()
    probe.gate.clear()
    wf = build(probe, {"A": set(), "B": {"A"}}, hold=frozenset({"A"}))
    orchestrator = Orchestrator(workers=1, queue_size=1)
    await orchestrator.start()
    run = await orchestrator.submit(wf)
    await wait_until(lambda: probe.active == 1)
    graceful = asyncio.create_task(orchestrator.shutdown())
    await settle()
    assert not graceful.done()
    await orchestrator.shutdown(graceful=False)
    await graceful
    assert statuses(run) == {"A": TaskStatus.CANCELLED, "B": TaskStatus.CANCELLED}
    assert run.status is WorkflowStatus.CANCELLED
    assert not no_leftover_tasks()


async def test_exception_in_block_triggers_immediate_shutdown() -> None:
    probe = Probe()
    probe.gate.clear()
    wf = build(probe, {"A": set(), "B": {"A"}}, hold=frozenset({"A"}))
    with pytest.raises(RuntimeError, match="client bug"):
        async with Orchestrator(workers=1, queue_size=1) as orchestrator:
            run = await orchestrator.submit(wf)
            await wait_until(lambda: probe.active == 1)
            raise RuntimeError("client bug")
    assert run.status is WorkflowStatus.CANCELLED
    assert not no_leftover_tasks()


async def test_orchestrator_lifecycle_guards() -> None:
    orchestrator = Orchestrator(workers=1, queue_size=1)
    with pytest.raises(OrchestratorClosedError):
        await orchestrator.submit(
            Workflow(id="wf", tasks=[Task(id="A", operation=Probe().op("A"))])
        )
    await orchestrator.shutdown()  # never started: closes without starting anything
    assert orchestrator.state is EngineState.CLOSED
    with pytest.raises(RuntimeError):
        await orchestrator.start()


async def test_capacity_gate_prevents_priority_inversion() -> None:
    # The dispatcher must not pop a ready task it cannot hand to the engine yet:
    # stuck in a blocked submit(), it would overtake a more urgent task that
    # becomes ready a moment later.
    probe = Probe()
    probe.gate.clear()
    async with Orchestrator(workers=1, queue_size=1) as orchestrator:

        async def single(name: str, priority: int, hold: bool = False) -> None:
            wf = build(probe, {name: set()}, wf_id=name, hold=frozenset({name} if hold else ()),
                       priority={name: priority})  # fmt: skip
            await orchestrator.submit(wf)
            await settle()

        await single("running", 0, hold=True)  # occupies the only worker
        await single("queued", 0)  # fills the engine queue
        await single("low", 9)  # ready, but the engine is full
        await single("high", 0)  # becomes ready later, must still go first
        probe.gate.set()
        await orchestrator.join()
    assert probe.started == ["running.running", "queued.queued", "high.high", "low.low"]


async def test_cancellation_takes_precedence_over_failure() -> None:
    probe = Probe()
    probe.gate.clear()
    wf = Workflow(id="wf")
    wf.add_task(failing())
    wf.add_task(Task(id="slow", operation=probe.op("slow", hold=True)))
    async with Orchestrator(workers=2, queue_size=1) as orchestrator:
        run = await orchestrator.submit(wf)
        await wait_until(lambda: run.task("F").status is TaskStatus.FAILED)
        await orchestrator.shutdown(graceful=False)
    assert statuses(run) == {"F": TaskStatus.FAILED, "slow": TaskStatus.CANCELLED}
    assert run.status is WorkflowStatus.CANCELLED


async def test_engine_reports_every_accepted_task_exactly_once() -> None:
    from collections import Counter

    from task_engine import TaskEngine

    probe = Probe()
    probe.gate.clear()
    reported: Counter[str] = Counter()
    engine = TaskEngine(workers=1, queue_size=2, on_task_finished=lambda t: reported.update([t.id]))
    await engine.start()
    await engine.submit(Task(id="done", operation=probe.op("done")))
    await engine.join()
    await engine.submit(Task(id="running", operation=probe.op("running", hold=True)))
    await wait_until(lambda: probe.active == 1)
    await engine.submit(Task(id="q1", operation=probe.op("q1")))
    await engine.submit(Task(id="q2", operation=probe.op("q2")))
    blocked = asyncio.create_task(engine.submit(Task(id="q3", operation=probe.op("q3"))))
    await settle()
    await engine.shutdown(graceful=False)  # q1, q2 (and q3) are cancelled in cleanup
    await asyncio.gather(blocked, return_exceptions=True)
    assert reported == Counter({"done": 1, "running": 1, "q1": 1, "q2": 1, "q3": 1})
    assert all(t.is_terminal for t in engine.tasks())
