import pytest

from task_engine import InvalidTransitionError, Task, TaskStatus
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
    }
    task = Task(operation=_noop)
    for step in paths[status]:
        task.transition(step)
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
        task.transition(target)
    assert task.status is current  # rejected transition leaves state untouched


@pytest.mark.parametrize("current", list(S))
@pytest.mark.parametrize("target", list(S))
def test_full_transition_matrix(current: TaskStatus, target: TaskStatus) -> None:
    task = task_in(current)
    if target in TRANSITIONS[current]:
        task.transition(target)
        assert task.status is target
    else:
        with pytest.raises(InvalidTransitionError):
            task.transition(target)
        assert task.status is current


def test_terminal_states() -> None:
    assert {S.SUCCESS, S.FAILED, S.CANCELLED} == TERMINAL


def test_status_is_read_only() -> None:
    task = task_in(S.PENDING)
    with pytest.raises(AttributeError):
        task.status = S.SUCCESS  # type: ignore[misc]


def test_bookkeeping_on_transitions() -> None:
    task = task_in(S.RUNNING)
    first_start = task.started_at
    assert task.attempts == 1 and first_start is not None and task.finished_at is None
    task.transition(S.RETRYING)
    task.transition(S.RUNNING)
    assert task.attempts == 2
    assert task.started_at == first_start  # started_at = first attempt
    task.succeed("x")  # type: ignore[arg-type]
    assert task.finished_at is not None and task.duration is not None


def test_invalid_timeout_rejected() -> None:
    with pytest.raises(ValueError):
        Task(operation=_noop, timeout=0)
