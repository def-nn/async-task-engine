import math

import pytest

from task_engine import InvalidTransitionError, Task, TaskEngine, TaskStatus
from task_engine.states import TERMINAL, TRANSITIONS

S = TaskStatus


async def _noop() -> None:
    return None


def task_in(status: TaskStatus) -> Task[None]:
    """Drive a task to `status` only through legal transitions."""
    paths = {
        S.PENDING: [],
        S.QUEUED: [S.QUEUED],
        S.RUNNING: [S.QUEUED, S.RUNNING],
        S.RETRYING: [S.QUEUED, S.RUNNING, S.RETRYING],
        S.SUCCESS: [S.QUEUED, S.RUNNING, S.SUCCESS],
        S.FAILED: [S.QUEUED, S.RUNNING, S.FAILED],
        S.CANCELLED: [S.CANCELLED],
        S.SKIPPED: [S.SKIPPED],
    }
    task = Task(operation=_noop)
    for step in paths[status]:
        task._transition(step)
    return task


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (S.SUCCESS, S.RUNNING),
        (S.FAILED, S.QUEUED),
        (S.PENDING, S.SUCCESS),
        (S.CANCELLED, S.RUNNING),
    ],
)
def test_forbidden_examples_from_spec(current: TaskStatus, target: TaskStatus) -> None:
    task = task_in(current)
    with pytest.raises(InvalidTransitionError):
        task._transition(target)
    assert task.status is current  # rejected transition leaves state untouched


@pytest.mark.parametrize("current", list(S))
@pytest.mark.parametrize("target", list(S))
def test_full_transition_matrix(current: TaskStatus, target: TaskStatus) -> None:
    task = task_in(current)
    if target in TRANSITIONS[current]:
        task._transition(target)
        assert task.status is target
    else:
        with pytest.raises(InvalidTransitionError):
            task._transition(target)
        assert task.status is current


def test_terminal_states() -> None:
    assert {S.SUCCESS, S.FAILED, S.CANCELLED, S.SKIPPED} == TERMINAL


def test_status_is_read_only() -> None:
    task = task_in(S.PENDING)
    with pytest.raises(AttributeError):
        task.status = S.SUCCESS  # type: ignore[misc]


def test_bookkeeping_on_transitions() -> None:
    task = task_in(S.RUNNING)
    first_start = task.started_at
    assert task.attempts == 1 and first_start is not None and task.finished_at is None
    task._transition(S.RETRYING)
    task._transition(S.RUNNING)
    assert task.attempts == 2
    assert task.started_at == first_start  # started_at = first attempt
    task._succeed("x")  # type: ignore[arg-type]
    assert task.finished_at is not None and task.duration is not None


@pytest.mark.parametrize("timeout", [0, -1, math.nan])
def test_invalid_timeout_rejected(timeout: float) -> None:
    with pytest.raises(ValueError):
        Task(operation=_noop, timeout=timeout)


async def test_task_definition_revalidated_on_submit() -> None:
    task = Task(id="t", operation=_noop, timeout=10)
    task.timeout = -5  # still allowed: the definition is writable until submit()
    async with TaskEngine(workers=1, queue_size=1) as engine:
        with pytest.raises(ValueError):
            await engine.submit(task)
        assert task.status is S.PENDING  # rejected before it was accepted
        assert engine.tasks() == []


async def test_external_mutation_cannot_corrupt_engine() -> None:
    task = Task(id="t", operation=_noop)
    task.priority = 5  # the definition is the client's until submit()
    for name in ("attempts", "result", "error", "started_at", "finished_at", "created_at"):
        with pytest.raises(AttributeError):
            setattr(task, name, None)
    for name in ("cancel", "transition", "succeed", "fail"):
        assert not hasattr(task, name)  # lifecycle is driven by the engine only

    async with TaskEngine(workers=1, queue_size=1) as engine:
        await engine.submit(task)
        for name, value in (("id", "other"), ("operation", _noop), ("priority", 0)):
            with pytest.raises(AttributeError, match="frozen"):
                setattr(task, name, value)
        await engine.join()

    assert task.status is S.SUCCESS
    assert task.id == "t" and engine.get("t") is task
