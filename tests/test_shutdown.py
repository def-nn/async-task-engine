import asyncio

import pytest
from helpers import Probe, settle, wait_until

from task_engine import EngineClosedError, EngineState, Task, TaskEngine, TaskStatus


async def _loaded_engine(probe: Probe) -> tuple[TaskEngine, asyncio.Task[None]]:
    """1 worker busy with A, B in the 1-slot buffer, C's producer blocked."""
    probe.gate.clear()
    engine = TaskEngine(workers=1, queue_size=1)
    await engine.start()
    await engine.submit(Task(id="A", operation=probe.op("A", hold=True)))
    await wait_until(lambda: probe.active == 1)
    await engine.submit(Task(id="B", operation=probe.op("B")))
    blocked = asyncio.create_task(engine.submit(Task(id="C", operation=probe.op("C"))))
    await settle()
    assert not blocked.done()
    return engine, blocked


async def test_graceful_shutdown_finishes_accepted_work() -> None:
    probe = Probe()
    engine, blocked = await _loaded_engine(probe)

    shutting_down = asyncio.create_task(engine.shutdown(graceful=True))
    await settle()
    assert engine.state is EngineState.CLOSING
    with pytest.raises(EngineClosedError):
        await engine.submit(Task(id="late", operation=probe.op("late")))

    probe.gate.set()
    await shutting_down
    await blocked

    assert probe.started == ["A", "B", "C"]
    assert all(t.status is TaskStatus.SUCCESS for t in engine.tasks())
    assert engine.unfinished == 0
    assert engine.state is EngineState.CLOSED
    assert engine.alive_workers == 0


async def test_immediate_shutdown_cancels_unfinished_work() -> None:
    probe = Probe()
    engine, blocked = await _loaded_engine(probe)

    await engine.shutdown(graceful=False)
    await blocked  # the blocked producer is released, not left hanging

    assert probe.started == ["A"]
    assert {t.id: t.status for t in engine.tasks()} == {
        "A": TaskStatus.CANCELLED,  # was running
        "B": TaskStatus.CANCELLED,  # was in the buffer
        "C": TaskStatus.CANCELLED,  # was waiting for buffer space
    }
    assert all(t.finished_at is not None for t in engine.tasks())
    assert engine.alive_workers == 0
    assert engine.active_count == 0
    assert engine.unfinished == 0


async def test_shutdown_is_idempotent_and_safe_before_start() -> None:
    never_started = TaskEngine(workers=2, queue_size=2)
    await never_started.shutdown()
    assert never_started.state is EngineState.CLOSED

    engine = TaskEngine(workers=2, queue_size=2)
    await engine.start()
    await engine.shutdown()
    await engine.shutdown()
    assert engine.alive_workers == 0
    with pytest.raises(RuntimeError):
        await engine.start()


async def test_error_inside_context_manager_triggers_immediate_shutdown() -> None:
    probe = Probe()
    probe.gate.clear()
    engine = TaskEngine(workers=1, queue_size=2)
    with pytest.raises(RuntimeError, match="client bug"):
        async with engine:
            await engine.submit(Task(id="A", operation=probe.op("A", hold=True)))
            await wait_until(lambda: probe.active == 1)
            raise RuntimeError("client bug")
    assert engine.get("A").status is TaskStatus.CANCELLED
    assert engine.alive_workers == 0


async def test_graceful_shutdown_with_instant_operations_and_blocked_producer() -> None:
    # Operations that finish without ever suspending: task_done() fires in the same
    # tick the blocked producer is woken. queue.join() alone can return before the
    # producer's entry lands in the buffer -> that task would be stranded in QUEUED.
    gate = asyncio.Event()

    async def held() -> str:
        await gate.wait()
        return "held"

    async def instant() -> str:
        return "instant"

    engine = TaskEngine(workers=1, queue_size=1)
    await engine.start()
    await engine.submit(Task(id="A", operation=held))
    await settle()
    await engine.submit(Task(id="B", operation=instant))
    blocked = asyncio.create_task(engine.submit(Task(id="C", operation=instant)))
    await settle()

    shutting_down = asyncio.create_task(engine.shutdown(graceful=True))
    await settle()
    gate.set()
    await shutting_down
    await blocked
    assert {t.id: t.status for t in engine.tasks()} == {
        "A": TaskStatus.SUCCESS,
        "B": TaskStatus.SUCCESS,
        "C": TaskStatus.SUCCESS,
    }
