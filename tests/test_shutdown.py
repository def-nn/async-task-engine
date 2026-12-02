import asyncio

import pytest
from helpers import Probe, settle, wait_until

from task_engine import (
    EngineClosedError,
    EngineState,
    InvalidTransitionError,
    RetryPolicy,
    Task,
    TaskEngine,
    TaskStatus,
)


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


async def _cancel_and_wait(job: asyncio.Task[None]) -> None:
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job


async def test_shutdown_cancelled_mid_execution() -> None:
    # The caller of shutdown() is cancelled while it waits for accepted work.
    probe = Probe()
    engine, blocked = await _loaded_engine(probe)
    shutting_down = asyncio.create_task(engine.shutdown(graceful=True))
    await settle()
    await _cancel_and_wait(shutting_down)

    # The shutdown itself goes on: intake stays closed, accepted work keeps running.
    assert engine.state is EngineState.CLOSING
    assert engine.alive_workers == 1
    with pytest.raises(EngineClosedError):
        await engine.submit(Task(id="late", operation=probe.op("late")))

    probe.gate.set()
    await engine.shutdown(graceful=True)  # waits for the same shutdown, no RuntimeError
    await blocked
    assert probe.started == ["A", "B", "C"]
    assert all(t.status is TaskStatus.SUCCESS for t in engine.tasks())
    assert engine.state is EngineState.CLOSED
    assert engine.alive_workers == 0


async def test_cancelled_graceful_shutdown_can_be_escalated() -> None:
    probe = Probe()
    engine, blocked = await _loaded_engine(probe)  # A holds the gate, which never opens
    shutting_down = asyncio.create_task(engine.shutdown(graceful=True))
    await settle()
    await _cancel_and_wait(shutting_down)

    await engine.shutdown(graceful=False)
    await blocked
    assert {t.id: t.status for t in engine.tasks()} == {
        "A": TaskStatus.CANCELLED,
        "B": TaskStatus.CANCELLED,
        "C": TaskStatus.CANCELLED,
    }
    assert engine.state is EngineState.CLOSED
    assert engine.alive_workers == 0
    assert engine.unfinished == 0


def _assert_closed_invariant(engine: TaskEngine) -> None:
    """CLOSED: no accepted task is non-terminal, nothing is counted as unfinished."""
    assert engine.state is EngineState.CLOSED
    assert all(t.is_terminal for t in engine.tasks()), {t.id: t.status for t in engine.tasks()}
    assert engine.unfinished == 0
    assert engine.alive_workers == 0


async def test_worker_crash_releases_producers_and_finishes_all_tasks() -> None:
    # An engine bug inside a worker (simulated: the engine's own task API is used to
    # corrupt a queued task) while the buffer is full and a producer is blocked.
    probe = Probe()
    probe.gate.clear()
    engine = TaskEngine(workers=1, queue_size=1)
    await engine.start()
    await engine.submit(Task(id="A", operation=probe.op("A", hold=True)))
    await wait_until(lambda: probe.active == 1)
    corrupted = Task(id="B", operation=probe.op("B"))
    await engine.submit(corrupted)  # buffer full
    c_producer = asyncio.create_task(engine.submit(Task(id="C", operation=probe.op("C"))))
    await settle()
    d_producer = asyncio.create_task(engine.submit(Task(id="D", operation=probe.op("D"))))
    await settle()
    corrupted._cancel()  # QUEUED -> CANCELLED behind the engine's back
    probe.gate.set()  # A finishes, the worker takes B (C moves in, D stays blocked), crashes

    await c_producer
    await d_producer  # released, not left blocked forever
    with pytest.raises(EngineClosedError):
        await engine.join()  # returns promptly and reports the failure
    _assert_closed_invariant(engine)
    assert engine.get("C").status is TaskStatus.CANCELLED
    assert engine.get("D").status is TaskStatus.CANCELLED
    with pytest.raises(ExceptionGroup) as info:
        await engine.shutdown()
    assert info.group_contains(InvalidTransitionError)


async def test_worker_crash_mid_task_keeps_root_cause() -> None:
    # execute() crashes while its task is not terminal (here: the injected backoff
    # sleep raises). The real error must surface, not an assertion about bookkeeping,
    # and the stuck task must still end up terminal.
    async def broken_sleep(_: float) -> None:
        raise RuntimeError("broken sleep")

    async def flaky() -> str:
        raise ConnectionError

    engine = TaskEngine(workers=1, queue_size=1, sleep=broken_sleep)
    await engine.start()
    task = Task(id="T", operation=flaky, retry=RetryPolicy(max_retries=1))
    await engine.submit(task)
    with pytest.raises(EngineClosedError):
        await engine.join()
    _assert_closed_invariant(engine)
    assert task.status is TaskStatus.CANCELLED
    with pytest.raises(ExceptionGroup) as info:
        await engine.shutdown()
    assert info.group_contains(RuntimeError, match="broken sleep")
    assert not info.group_contains(AssertionError)


async def test_start_cancelled_closes_engine() -> None:
    # A cancelled __aenter__ never gets its __aexit__: the engine must close itself.
    engine = TaskEngine(workers=2, queue_size=1)

    async def client() -> None:
        async with engine:
            await asyncio.Event().wait()

    job = asyncio.create_task(client())
    await asyncio.sleep(0)  # client is now inside start(), waiting for the workers
    assert engine.state is EngineState.RUNNING
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job
    _assert_closed_invariant(engine)


async def test_graceful_shutdown_leaves_no_helper_tasks_behind() -> None:
    # White-box: right after the graceful phase (when the workers get cancelled),
    # its helper tasks must already be finished, not merely asked to cancel.
    # Checking after shutdown() returns would prove nothing: by then a cancelled
    # helper has had enough ticks to finish anyway.
    probe = Probe()
    engine = TaskEngine(workers=2, queue_size=2)
    await engine.start()
    await engine.submit(Task(id="A", operation=probe.op("A")))

    leftovers: list[set[asyncio.Task[object]]] = []
    cancel_workers = engine._cancel_workers

    def spy() -> None:
        expected = {asyncio.current_task(), engine._supervisor, *engine._workers, test_task}
        leftovers.append({t for t in asyncio.all_tasks() if not t.done()} - expected)
        cancel_workers()

    test_task = asyncio.current_task()
    engine._cancel_workers = spy  # type: ignore[method-assign]
    await engine.shutdown(graceful=True)
    _assert_closed_invariant(engine)
    assert leftovers == [set()]
