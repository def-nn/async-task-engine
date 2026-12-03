"""Internal failures and ownership (Stage II review: C03, M06, M07, m07, m08).

Every test that provokes a crash also has its own explicit deadline: a regression
here typically shows up as a hang, which must fail the test, not stall pytest.
"""

import asyncio

import pytest
from helpers import Probe, settle, wait_until

from task_engine import (
    EngineState,
    Orchestrator,
    OrchestratorClosedError,
    RetryPolicy,
    Task,
    TaskStatus,
    Workflow,
    WorkflowRun,
    WorkflowStatus,
)
from task_engine.orchestrator import EngineStoppedError
from task_engine.scheduler import TaskCompleted

DEADLINE = 2.0


def no_leftover_tasks() -> set[asyncio.Task[object]]:
    return {t for t in asyncio.all_tasks() if not t.done()} - {asyncio.current_task()}


def assert_closed(orchestrator: Orchestrator) -> None:
    assert orchestrator.state is EngineState.CLOSED
    assert orchestrator.engine.state is EngineState.CLOSED
    assert orchestrator.active_workflows == 0
    for run in orchestrator.runs():
        assert run.done, run
        assert all(t.is_terminal for t in run.tasks().values()), run.stats()
    assert not no_leftover_tasks()


# ---------- C03: the engine dies on its own ----------


async def test_engine_crash_closes_idle_orchestrator() -> None:
    async def broken_sleep(_: float) -> None:
        raise RuntimeError("broken backoff")  # an engine-side bug, not a business error

    async def flaky() -> str:
        raise ConnectionError

    async with asyncio.timeout(DEADLINE):
        orchestrator = Orchestrator(workers=1, queue_size=1, sleep=broken_sleep)
        await orchestrator.start()
        wf = Workflow(id="wf")
        wf.add_task(Task(id="T", operation=flaky, retry=RetryPolicy(max_retries=1)))
        run = await orchestrator.submit(wf)

        # Nothing else is ready, so the dispatcher never calls engine.submit() and
        # would never see EngineClosedError: only a lifecycle monitor notices.
        await wait_until(lambda: orchestrator.state is EngineState.CLOSED)
        assert run.status is WorkflowStatus.CANCELLED
        assert run.task("T").status is TaskStatus.CANCELLED
        with pytest.raises(OrchestratorClosedError):
            await orchestrator.submit(wf)
        with pytest.raises(OrchestratorClosedError):
            await orchestrator.join()
        with pytest.raises(ExceptionGroup) as info:
            await orchestrator.shutdown()
        assert info.group_contains(EngineStoppedError)
        stopped = info.value.subgroup(EngineStoppedError)
        assert stopped is not None
        # The root cause travels with the error.
        assert "broken backoff" in repr(stopped.exceptions[0].__cause__)
        assert_closed(orchestrator)


# ---------- M06: cleanup must not reuse the scheduling path that crashed ----------


async def test_scheduler_crash_still_reaches_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(self: WorkflowRun, node: str) -> list[str]:
        raise RuntimeError("scheduler bug")

    monkeypatch.setattr(WorkflowRun, "_node_finished", broken)
    probe = Probe()
    probe.gate.clear()
    async with asyncio.timeout(DEADLINE):
        orchestrator = Orchestrator(workers=2, queue_size=2)
        await orchestrator.start()
        wf = Workflow(
            id="wf",
            tasks=[
                Task(id="quick", operation=probe.op("quick")),  # its completion crashes
                Task(id="held", operation=probe.op("held", hold=True)),  # cancelled in cleanup
                Task(id="after", operation=probe.op("after")),
            ],
            dependencies={"after": {"held"}},
        )
        run = await orchestrator.submit(wf)
        await wait_until(lambda: orchestrator.state is EngineState.CLOSED)

        assert run.done
        assert run.status is WorkflowStatus.CANCELLED
        assert run.task("quick").status is TaskStatus.SUCCESS
        assert run.task("held").status is TaskStatus.CANCELLED
        assert run.task("after").status is TaskStatus.CANCELLED
        with pytest.raises(ExceptionGroup) as info:
            await orchestrator.shutdown()
        assert info.group_contains(RuntimeError, match="scheduler bug")
        assert_closed(orchestrator)


# ---------- M07: a registered run owns its tasks' definitions ----------


@pytest.mark.parametrize(
    ("field", "value"), [("id", "hijacked"), ("priority", -100), ("timeout", None)]
)
async def test_pending_task_definition_frozen_once_run_registered(
    field: str, value: object
) -> None:
    probe = Probe()
    probe.gate.clear()
    async with asyncio.timeout(DEADLINE):
        async with Orchestrator(workers=1, queue_size=1) as orchestrator:
            wf = Workflow(
                id="wf",
                tasks=[
                    Task(id="A", operation=probe.op("A", hold=True)),
                    Task(id="B", operation=probe.op("B")),
                ],
                dependencies={"B": {"A"}},
            )
            run = await orchestrator.submit(wf)
            pending = run.task("B")
            assert pending.status is TaskStatus.PENDING  # not in the engine yet
            with pytest.raises(AttributeError, match="frozen"):
                setattr(pending, field, value)
            probe.gate.set()
            assert await run.wait() is WorkflowStatus.SUCCESS


# ---------- m07 / m08: event idempotency, owner index ----------


async def test_duplicate_completion_event_is_ignored() -> None:
    probe = Probe()
    async with asyncio.timeout(DEADLINE):
        async with Orchestrator(workers=1, queue_size=1) as orchestrator:
            first = await orchestrator.submit(
                Workflow(id="wf", tasks=[Task(id="A", operation=probe.op("A"))])
            )
            await first.wait()
            # Redeliver the same completion (at-least-once delivery).
            orchestrator._events.put_nowait(
                TaskCompleted(
                    task_id="A",
                    workflow_id="wf",
                    run_id=first.run_id,
                    status=TaskStatus.SUCCESS,
                )
            )
            await settle()
            assert orchestrator.state is EngineState.RUNNING
            second = await orchestrator.submit(
                Workflow(id="wf2", tasks=[Task(id="A", operation=probe.op("A2"))])
            )
            assert await second.wait() is WorkflowStatus.SUCCESS
            assert orchestrator._in_engine == 0


async def test_owner_index_holds_only_tasks_inside_the_engine() -> None:
    async def boom() -> None:
        raise ValueError("boom")

    probe = Probe()
    async with asyncio.timeout(DEADLINE):
        async with Orchestrator(workers=1, queue_size=1) as orchestrator:
            wf = Workflow(
                id="wf",
                tasks=[
                    Task(id="F", operation=boom),
                    Task(id="S1", operation=probe.op("S1")),
                    Task(id="S2", operation=probe.op("S2")),
                ],
                dependencies={"S1": {"F"}, "S2": {"S1"}},
            )
            run = await orchestrator.submit(wf)
            assert orchestrator._owners == {}  # nothing dispatched yet at this point
            assert await run.wait() is WorkflowStatus.FAILED
            assert run.stats()["skipped"] == 2
            assert orchestrator._owners == {}  # SKIPPED nodes never leave entries behind


# ---------- final review: failed engine cleanup, O(1) event handling ----------


async def test_engine_cleanup_failure_still_closes_engine_and_orchestrator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from task_engine import TaskEngine

    original = TaskEngine._close_out

    async def broken_close_out(self: TaskEngine) -> None:
        await original(self)
        raise RuntimeError("cleanup bug")

    monkeypatch.setattr(TaskEngine, "_close_out", broken_close_out)

    async def broken_sleep(_: float) -> None:
        raise RuntimeError("broken backoff")

    async def flaky() -> str:
        raise ConnectionError

    async with asyncio.timeout(DEADLINE):
        orchestrator = Orchestrator(workers=1, queue_size=1, sleep=broken_sleep)
        await orchestrator.start()
        wf = Workflow(id="wf")
        wf.add_task(Task(id="T", operation=flaky, retry=RetryPolicy(max_retries=1)))
        run = await orchestrator.submit(wf)

        await orchestrator.engine.wait_closed()  # must not wait forever
        assert orchestrator.engine.state is EngineState.CLOSED
        assert orchestrator.engine.failure is not None
        await wait_until(lambda: orchestrator.state is EngineState.CLOSED)
        assert run.status is WorkflowStatus.CANCELLED
        with pytest.raises(ExceptionGroup) as info:
            await orchestrator.shutdown()
        assert info.group_contains(EngineStoppedError)
        assert_closed(orchestrator)


async def test_completion_handling_does_not_copy_the_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # run.tasks() copies the whole task dict: calling it per completion turns a
    # run into O(V^2). The scheduling path must use O(1) lookups only.
    calls = 0
    original = WorkflowRun.tasks

    def counting(self: WorkflowRun) -> dict[str, Task[object]]:
        nonlocal calls
        calls += 1
        return original(self)

    monkeypatch.setattr(WorkflowRun, "tasks", counting)
    probe = Probe()
    fan = {f"m{i}": {"root"} for i in range(20)}
    deps: dict[str, set[str]] = {"root": set(), **fan, "sink": set(fan)}
    wf = Workflow(
        id="wf", tasks=[Task(id=n, operation=probe.op(n)) for n in deps], dependencies=deps
    )
    async with asyncio.timeout(DEADLINE):
        async with Orchestrator(workers=2, queue_size=2) as orchestrator:
            run = await orchestrator.submit(wf)
            assert await run.wait() is WorkflowStatus.SUCCESS
    assert calls == 0
