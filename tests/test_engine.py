import asyncio

import pytest
from helpers import Probe, settle, wait_until

from task_engine import (
    DuplicateTaskError,
    EngineClosedError,
    InvalidTransitionError,
    Task,
    TaskEngine,
    TaskStatus,
)


async def test_100_tasks_with_5_workers_and_limit_never_exceeded() -> None:
    probe = Probe()
    async with TaskEngine(workers=5, queue_size=10) as engine:
        assert engine.alive_workers == 5
        for i in range(100):
            await engine.submit(Task(id=f"t{i}", operation=probe.op(f"t{i}", ticks=5)))
        await engine.join()

        assert all(t.status is TaskStatus.SUCCESS for t in engine.tasks())
        assert len(engine.tasks()) == 100
        assert [engine.get(f"t{i}").result for i in range(100)] == [f"t{i}" for i in range(100)]
        # Independent probe: the limit was hit, never exceeded.
        assert probe.peak == 5
        assert engine.peak_active == 5
        assert engine.active_count == 0
    assert engine.alive_workers == 0


async def test_full_queue_suspends_producer() -> None:
    probe = Probe()
    probe.gate.clear()
    async with TaskEngine(workers=1, queue_size=2) as engine:
        await engine.submit(Task(id="running", operation=probe.op("running", hold=True)))
        await wait_until(lambda: probe.active == 1)  # worker took it
        await engine.submit(Task(id="q1", operation=probe.op("q1")))
        await engine.submit(Task(id="q2", operation=probe.op("q2")))  # buffer now 2/2

        blocked = asyncio.create_task(engine.submit(Task(id="q3", operation=probe.op("q3"))))
        await settle()
        assert not blocked.done(), "producer must wait while the buffer is full"
        assert engine.get("q3").status is TaskStatus.QUEUED  # accepted, waiting for space

        probe.gate.set()
        await blocked
        await engine.join()
        assert probe.started == ["running", "q1", "q2", "q3"]


async def test_priority_order_and_non_preemption() -> None:
    probe = Probe()
    probe.gate.clear()
    async with TaskEngine(workers=1, queue_size=10) as engine:
        await engine.submit(Task(id="low", operation=probe.op("low", hold=True), priority=9))
        await wait_until(lambda: probe.active == 1)

        for name, prio in [("report", 5), ("emergency", 0), ("fetch", 2), ("user", 1)]:
            await engine.submit(Task(id=name, operation=probe.op(name), priority=prio))
        await settle()
        # Non-preemptive: the running low-priority task is not interrupted.
        assert probe.started == ["low"]
        assert engine.get("emergency").status is TaskStatus.QUEUED

        probe.gate.set()
        await engine.join()
        assert probe.started == ["low", "emergency", "user", "fetch", "report"]


async def test_equal_priority_is_fifo() -> None:
    # Task defines no ordering (__lt__); a bare (priority, task) tuple would raise
    # TypeError on a tie. The sequence number makes ties never reach the task.
    probe = Probe()
    probe.gate.clear()
    async with TaskEngine(workers=1, queue_size=20) as engine:
        await engine.submit(Task(id="block", operation=probe.op("block", hold=True), priority=0))
        await wait_until(lambda: probe.active == 1)
        plan = [("a", 1), ("b", 1), ("c", 0), ("d", 1), ("e", 0), ("f", 2), ("g", 1)]
        for name, prio in plan:
            await engine.submit(Task(id=name, operation=probe.op(name), priority=prio))
        probe.gate.set()
        await engine.join()
        assert probe.started == ["block", "c", "e", "a", "b", "d", "g", "f"]


async def test_failing_operations_do_not_kill_worker() -> None:
    async def boom() -> None:
        raise ValueError("bad payload")

    async def awaits_cancelled_thing() -> None:
        # CancelledError coming from *inside* the operation, not from shutdown.
        inner = asyncio.create_task(asyncio.sleep(10))
        inner.cancel()
        await inner

    async def fine() -> str:
        return "ok"

    async with TaskEngine(workers=1, queue_size=5) as engine:
        await engine.submit(Task(id="boom", operation=boom))
        await engine.submit(Task(id="spurious-cancel", operation=awaits_cancelled_thing))
        await engine.submit(Task(id="fine", operation=fine))
        await engine.join()

        assert engine.get("boom").status is TaskStatus.FAILED
        assert isinstance(engine.get("boom").error, ValueError)
        assert engine.get("spurious-cancel").status is TaskStatus.FAILED
        assert isinstance(engine.get("spurious-cancel").error, asyncio.CancelledError)
        assert engine.get("fine").status is TaskStatus.SUCCESS
        assert engine.alive_workers == 1


async def test_submit_validation() -> None:
    async def op() -> None:
        return None

    engine = TaskEngine(workers=1, queue_size=1)
    with pytest.raises(EngineClosedError):
        await engine.submit(Task(operation=op))  # not started

    async with engine:
        task = Task(id="x", operation=op)
        await engine.submit(task)
        with pytest.raises(DuplicateTaskError):
            await engine.submit(Task(id="x", operation=op))
        await engine.join()

    # A finished Task object can't be smuggled into another engine either.
    async with TaskEngine(workers=1, queue_size=1) as other:
        with pytest.raises(InvalidTransitionError):
            await other.submit(task)


@pytest.mark.parametrize(("workers", "queue_size"), [(0, 1), (1, 0), (-1, 5)])
def test_engine_config_validation(workers: int, queue_size: int) -> None:
    with pytest.raises(ValueError):
        TaskEngine(workers=workers, queue_size=queue_size)


async def test_join_rechecks_after_wakeup() -> None:
    # Work finishes (engine goes idle) and, in the same tick, another coroutine
    # submits more work before join() resumes. join() must not return early.
    released = asyncio.Event()
    gate = asyncio.Event()

    async def first() -> str:
        await gate.wait()
        released.set()  # wakes the follow-up producer before join() resumes
        return "first"

    async def instant() -> str:
        return "second"

    async with TaskEngine(workers=1, queue_size=5) as engine:
        await engine.submit(Task(id="first", operation=first))

        async def follow_up() -> None:
            await released.wait()
            await engine.submit(Task(id="second", operation=instant))

        async def join_and_snapshot() -> dict[str, TaskStatus]:
            await engine.join()
            # Snapshot at the exact moment join() returns, before anyone else runs.
            return {t.id: t.status for t in engine.tasks()}

        producer = asyncio.create_task(follow_up())
        joiner = asyncio.create_task(join_and_snapshot())
        await settle()
        gate.set()
        snapshot = await joiner
        await producer
        assert snapshot == {"first": TaskStatus.SUCCESS, "second": TaskStatus.SUCCESS}


async def test_operation_cancels_its_own_task() -> None:
    async def self_cancel() -> str:
        current = asyncio.current_task()
        assert current is not None
        current.cancel()
        await asyncio.sleep(0)
        return "never"

    async def fine() -> str:
        return "ok"

    async with TaskEngine(workers=1, queue_size=5) as engine:
        await engine.submit(Task(id="self-cancel", operation=self_cancel))
        await engine.submit(Task(id="fine", operation=fine))
        await engine.join()

        assert engine.get("self-cancel").status is TaskStatus.FAILED
        assert isinstance(engine.get("self-cancel").error, asyncio.CancelledError)
        assert engine.get("fine").status is TaskStatus.SUCCESS
        assert engine.alive_workers == 1


async def test_worker_pool_survives_operation_cancellation() -> None:
    # Every worker runs an operation that cancels "its" asyncio task. If that task
    # were the worker, the pool would be empty and the remaining work would hang.
    workers = 3

    async def self_cancel() -> str:
        current = asyncio.current_task()
        assert current is not None
        current.cancel()
        await asyncio.sleep(0)
        return "never"

    probe = Probe()
    async with TaskEngine(workers=workers, queue_size=10) as engine:
        for i in range(workers):
            await engine.submit(Task(id=f"bad-{i}", operation=self_cancel))
        for i in range(5):
            await engine.submit(Task(id=f"ok-{i}", operation=probe.op(f"ok-{i}")))
        await engine.join()

        assert engine.alive_workers == workers
        assert engine.stats()["success"] == 5
        assert engine.stats()["failed"] == workers
