import asyncio
import math

import pytest
from helpers import no_jitter, raising, wait_until

from task_engine import RetryPolicy, Task, TaskEngine, TaskStatus

# ---------- policy in isolation ----------


def test_exponential_backoff_with_cap() -> None:
    policy = RetryPolicy(max_retries=10, base_delay=0.5, max_delay=8.0, jitter=no_jitter)
    assert [policy.delay(n) for n in range(1, 8)] == [0.5, 1, 2, 4, 8, 8, 8]
    assert policy.delay(10_000) == 8.0  # no overflow on absurd attempt counts


def test_full_jitter_stays_within_cap() -> None:
    policy = RetryPolicy(max_retries=5, base_delay=1.0, max_delay=8.0)
    samples = [policy.delay(3) for _ in range(1000)]
    assert all(0 <= s <= 4.0 for s in samples)
    assert len(set(samples)) > 1


def test_should_retry_respects_type_and_budget() -> None:
    policy = RetryPolicy(max_retries=2)
    assert policy.should_retry(ConnectionError(), attempts_made=1)
    assert policy.should_retry(TimeoutError(), attempts_made=2)
    assert not policy.should_retry(TimeoutError(), attempts_made=3)  # 1 + 2 used up
    assert not policy.should_retry(ValueError(), attempts_made=1)


def test_default_policy_does_not_retry() -> None:
    assert not RetryPolicy().should_retry(ConnectionError(), attempts_made=1)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_retries": -1},
        {"base_delay": -0.1},
        {"base_delay": 5.0, "max_delay": 1.0},
        {"base_delay": math.nan},
        {"max_delay": math.nan},
    ],
)
def test_policy_validation(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        RetryPolicy(**kwargs)  # type: ignore[arg-type]


# ---------- policy applied by the engine ----------


def fast(max_retries: int = 3) -> RetryPolicy:
    return RetryPolicy(max_retries=max_retries, base_delay=0.001, max_delay=0.001)


async def run_one(task: Task[str], **engine_kwargs: object) -> Task[str]:
    async with TaskEngine(workers=1, queue_size=1, **engine_kwargs) as engine:  # type: ignore[arg-type]
        await engine.submit(task)
        await engine.join()
    return task


async def test_retry_then_success() -> None:
    op, calls = raising(ConnectionError("reset"), TimeoutError(), None)
    task = await run_one(Task(operation=op, retry=fast()))
    assert task.status is TaskStatus.SUCCESS
    assert task.attempts == 3 and len(calls) == 3
    assert task.error is None


async def test_retries_exhausted() -> None:
    op, calls = raising(ConnectionError("reset"))
    task = await run_one(Task(operation=op, retry=fast(max_retries=3)))
    assert task.status is TaskStatus.FAILED
    assert task.attempts == 4 and len(calls) == 4
    assert isinstance(task.error, ConnectionError)


async def test_non_retryable_error_fails_immediately() -> None:
    op, calls = raising(ValueError("schema"), None)
    task = await run_one(Task(operation=op, retry=fast()))
    assert task.status is TaskStatus.FAILED and len(calls) == 1


async def test_timeout_applies_to_each_attempt() -> None:
    async def hang() -> str:
        await asyncio.sleep(10)
        return "never"

    task = await run_one(Task(operation=hang, timeout=0.01, retry=fast(max_retries=2)))
    assert task.status is TaskStatus.FAILED
    assert isinstance(task.error, TimeoutError)
    assert task.attempts == 3


async def test_timeout_is_per_attempt_not_total() -> None:
    attempt = 0

    async def slowish() -> str:
        nonlocal attempt
        attempt += 1
        await asyncio.sleep(0.03)  # each attempt fits into 0.1 s ...
        if attempt < 3:
            raise ConnectionError
        return "ok"

    # ... while the three attempts together (~0.09 s + backoff) come close to it.
    task = await run_one(Task(operation=slowish, timeout=0.1, retry=fast()))
    assert task.status is TaskStatus.SUCCESS and task.attempts == 3


async def test_backoff_delays_are_exponential() -> None:
    delays: list[float] = []

    async def record(delay: float) -> None:
        delays.append(delay)

    op, _ = raising(ConnectionError())
    policy = RetryPolicy(max_retries=4, base_delay=0.5, max_delay=3.0, jitter=no_jitter)
    await run_one(Task(operation=op, retry=policy), sleep=record)
    assert delays == [0.5, 1.0, 2.0, 3.0]


async def test_cancellation_during_attempt() -> None:
    started = asyncio.Event()

    async def long_op() -> str:
        started.set()
        await asyncio.sleep(10)
        return "never"

    task = Task(operation=long_op, timeout=None, retry=fast())
    engine = TaskEngine(workers=1, queue_size=1)
    await engine.start()
    await engine.submit(task)
    await started.wait()
    await engine.shutdown(graceful=False)

    assert task.status is TaskStatus.CANCELLED
    assert task.attempts == 1  # cancellation is not retried
    assert engine.alive_workers == 0


async def test_cancellation_during_backoff() -> None:
    never = asyncio.Event()

    async def blocking_sleep(_: float) -> None:
        await never.wait()  # backoff that would last forever

    op, calls = raising(ConnectionError())
    task = Task(operation=op, retry=fast())
    engine = TaskEngine(workers=1, queue_size=1, sleep=blocking_sleep)
    await engine.start()
    await engine.submit(task)
    await wait_until(lambda: task.status is TaskStatus.RETRYING)
    await engine.shutdown(graceful=False)

    assert task.status is TaskStatus.CANCELLED
    assert len(calls) == 1  # no new attempt after cancel
    assert isinstance(task.error, ConnectionError)  # last error kept for diagnosis
