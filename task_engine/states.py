"""Task lifecycle: statuses and the only allowed transitions between them."""

from enum import StrEnum


class TaskStatus(StrEnum):
    PENDING = "pending"  # created, not yet accepted by the engine
    QUEUED = "queued"  # accepted: waiting for buffer space or in the buffer
    RUNNING = "running"  # an attempt is executing right now
    RETRYING = "retrying"  # an attempt failed, waiting for backoff before the next one
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    SKIPPED = "skipped"  # never ran: a dependency did not succeed (workflows only)


TRANSITIONS: dict[TaskStatus, frozenset[TaskStatus]] = {
    # PENDING -> SKIPPED: only a DAG node that was never handed to the engine.
    TaskStatus.PENDING: frozenset({TaskStatus.QUEUED, TaskStatus.CANCELLED, TaskStatus.SKIPPED}),
    TaskStatus.QUEUED: frozenset({TaskStatus.RUNNING, TaskStatus.CANCELLED}),
    TaskStatus.RUNNING: frozenset(
        {TaskStatus.SUCCESS, TaskStatus.FAILED, TaskStatus.RETRYING, TaskStatus.CANCELLED}
    ),
    # Variant A (worker sleeps through backoff): RETRYING goes straight back to RUNNING.
    # Variant B (delayed queue) would use RETRYING -> QUEUED instead.
    TaskStatus.RETRYING: frozenset({TaskStatus.RUNNING, TaskStatus.CANCELLED}),
    TaskStatus.SUCCESS: frozenset(),
    TaskStatus.FAILED: frozenset(),
    TaskStatus.CANCELLED: frozenset(),
    TaskStatus.SKIPPED: frozenset(),
}

TERMINAL: frozenset[TaskStatus] = frozenset(s for s, nxt in TRANSITIONS.items() if not nxt)


class InvalidTransitionError(RuntimeError):
    def __init__(self, task_id: str, current: TaskStatus, target: TaskStatus) -> None:
        super().__init__(f"task {task_id!r}: {current} -> {target} is not allowed")
        self.task_id = task_id
        self.current = current
        self.target = target
