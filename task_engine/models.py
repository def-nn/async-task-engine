"""Task model. Status changes only through `transition()` (and its helpers)."""

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

from .retry import RetryPolicy
from .states import TERMINAL, TRANSITIONS, InvalidTransitionError, TaskStatus


def _now() -> datetime:
    return datetime.now(UTC)


# eq=False: identity semantics. Two tasks are never "equal", and the queue never
# needs to compare them (see the sequence number in the engine).
@dataclass(eq=False)
class Task[T]:
    # --- definition: set by the client, not changed by the engine ---
    operation: Callable[[], Awaitable[T]]
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    name: str = ""
    priority: int = 0  # lower number = runs earlier
    timeout: float | None = 30.0  # per attempt; None = no limit (use deliberately)
    retry: RetryPolicy = field(default_factory=RetryPolicy)

    # --- runtime state: owned by the engine, read-only from outside ---
    _status: TaskStatus = field(default=TaskStatus.PENDING, init=False, repr=False)
    attempts: int = field(default=0, init=False)
    result: T | None = field(default=None, init=False, repr=False)
    error: BaseException | None = field(default=None, init=False, repr=False)
    created_at: datetime = field(default_factory=_now, init=False)
    started_at: datetime | None = field(default=None, init=False)
    finished_at: datetime | None = field(default=None, init=False)

    def __post_init__(self) -> None:
        if not self.name:
            self.name = self.id
        if self.timeout is not None and self.timeout <= 0:
            raise ValueError("timeout must be > 0 or None")

    @property
    def status(self) -> TaskStatus:
        return self._status

    @property
    def max_retries(self) -> int:
        return self.retry.max_retries

    @property
    def is_terminal(self) -> bool:
        return self._status in TERMINAL

    @property
    def duration(self) -> float | None:
        if self.started_at is None or self.finished_at is None:
            return None
        return (self.finished_at - self.started_at).total_seconds()

    def transition(self, target: TaskStatus) -> None:
        """The single place where status changes. Synchronous on purpose:
        no `await` inside means no other coroutine can interleave mid-transition."""
        if target not in TRANSITIONS[self._status]:
            raise InvalidTransitionError(self.id, self._status, target)
        self._status = target
        if target is TaskStatus.RUNNING:
            self.attempts += 1
            if self.started_at is None:
                self.started_at = _now()
        if target in TERMINAL:
            self.finished_at = _now()

    def succeed(self, result: T) -> None:
        self.transition(TaskStatus.SUCCESS)
        self.result = result
        self.error = None  # an earlier failed attempt is no longer "the" error

    def fail(self, error: BaseException) -> None:
        self.transition(TaskStatus.FAILED)
        self.error = error

    def cancel(self) -> None:
        self.transition(TaskStatus.CANCELLED)
