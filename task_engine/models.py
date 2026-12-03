"""Task model. Status changes only through `_transition()` (and its helpers).

Ownership: the client writes the definition fields until the task is submitted.
From then on the task is read-only for everyone except the engine, which mutates it
only through the underscore methods below.
"""

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, fields
from datetime import UTC, datetime
from typing import Any

from .retry import RetryPolicy
from .states import TERMINAL, TRANSITIONS, InvalidTransitionError, TaskStatus


def _now() -> datetime:
    return datetime.now(UTC)


# eq=False: identity semantics. Two tasks are never "equal", and the queue never
# needs to compare them (see the sequence number in the engine).
@dataclass(eq=False)
class Task[T]:
    # --- definition: set by the client, frozen once the engine accepts the task ---
    operation: Callable[[], Awaitable[T]]
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    name: str = ""
    priority: int = 0  # lower number = runs earlier
    timeout: float | None = 30.0  # per attempt; None = no limit (use deliberately)
    retry: RetryPolicy = field(default_factory=RetryPolicy)

    # --- runtime state: owned by the engine, exposed read-only via properties ---
    _status: TaskStatus = field(default=TaskStatus.PENDING, init=False, repr=False)
    _attempts: int = field(default=0, init=False, repr=False)
    _result: T | None = field(default=None, init=False, repr=False)
    _error: BaseException | None = field(default=None, init=False, repr=False)
    _created_at: datetime = field(default_factory=_now, init=False, repr=False)
    _started_at: datetime | None = field(default=None, init=False, repr=False)
    _finished_at: datetime | None = field(default=None, init=False, repr=False)
    _owned: bool = field(default=False, init=False, repr=False)  # see _freeze()

    def __post_init__(self) -> None:
        if not self.name:
            self.name = self.id
        self._validate()

    def _validate(self) -> None:
        """Called on construction and again by the engine on submit(): definition
        fields stay writable until then."""
        # `not (x > 0)` instead of `x <= 0`: also rejects NaN.
        if self.timeout is not None and not self.timeout > 0:
            raise ValueError("timeout must be > 0 or None")

    def __setattr__(self, name: str, value: Any) -> None:
        # Definition fields are frozen after submit(): the registry is keyed by `id`,
        # the queue entry has already copied `priority`, a worker may be running
        # `operation`. `_status` is absent only while __init__ is still running.
        # An owner can freeze them earlier, while the task is still PENDING (_freeze()).
        if name in _DEFINITION_FIELDS and (
            getattr(self, "_owned", False)
            or getattr(self, "_status", None) not in (None, TaskStatus.PENDING)
        ):
            raise AttributeError(f"task {self.id!r}: {name!r} is frozen after submit")
        super().__setattr__(name, value)

    # ---------- read-only views ----------

    @property
    def status(self) -> TaskStatus:
        return self._status

    @property
    def attempts(self) -> int:
        return self._attempts

    @property
    def result(self) -> T | None:
        return self._result

    @property
    def error(self) -> BaseException | None:
        return self._error

    @property
    def created_at(self) -> datetime:
        return self._created_at

    @property
    def started_at(self) -> datetime | None:
        return self._started_at

    @property
    def finished_at(self) -> datetime | None:
        return self._finished_at

    @property
    def max_retries(self) -> int:
        return self.retry.max_retries

    @property
    def is_terminal(self) -> bool:
        return self._status in TERMINAL

    @property
    def duration(self) -> float | None:
        if self._started_at is None or self._finished_at is None:
            return None
        return (self._finished_at - self._started_at).total_seconds()

    def __repr__(self) -> str:
        return f"Task(id={self.id!r}, name={self.name!r}, status={self._status.value})"

    # ---------- engine-only mutators ----------

    def _freeze(self) -> None:
        """Freeze the definition before submit(): the task already belongs to an owner
        that indexes it (a WorkflowRun keeps its node PENDING until it is ready)."""
        self._validate()
        self._owned = True

    def _transition(self, target: TaskStatus) -> None:
        """The single place where status changes. Synchronous on purpose:
        no `await` inside means no other coroutine can interleave mid-transition."""
        if target not in TRANSITIONS[self._status]:
            raise InvalidTransitionError(self.id, self._status, target)
        self._status = target
        if target is TaskStatus.RUNNING:
            self._attempts += 1
            if self._started_at is None:
                self._started_at = _now()
        if target in TERMINAL:
            self._finished_at = _now()

    def _succeed(self, result: T) -> None:
        self._transition(TaskStatus.SUCCESS)
        self._result = result
        self._error = None  # an earlier failed attempt is no longer "the" error

    def _fail(self, error: BaseException) -> None:
        self._transition(TaskStatus.FAILED)
        self._error = error

    def _retrying(self, error: BaseException) -> None:
        self._transition(TaskStatus.RETRYING)
        self._error = error  # last error stays visible while waiting

    def _cancel(self) -> None:
        self._transition(TaskStatus.CANCELLED)

    def _skip(self, reason: BaseException) -> None:
        """Never ran because a dependency did not succeed. `reason` explains which."""
        self._transition(TaskStatus.SKIPPED)
        self._error = reason


_DEFINITION_FIELDS: frozenset[str] = frozenset(
    f.name for f in fields(Task) if not f.name.startswith("_")
)
