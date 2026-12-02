"""Retry policy: decides *whether* and *when* to retry. It never executes anything."""

import random
from collections.abc import Callable
from dataclasses import dataclass


def full_jitter(cap: float) -> float:
    return random.uniform(0, cap)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    # Default is NO retries: repeating a non-idempotent operation (payment, write)
    # can duplicate its side effect. Retrying must be an explicit decision per task.
    max_retries: int = 0
    base_delay: float = 0.5
    max_delay: float = 8.0
    retryable_errors: tuple[type[Exception], ...] = (ConnectionError, TimeoutError)
    jitter: Callable[[float], float] = full_jitter

    def __post_init__(self) -> None:
        if self.max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        # `not (x >= 0)` instead of `x < 0`: also rejects NaN.
        if not (self.base_delay >= 0 and self.max_delay >= 0):
            raise ValueError("delays must be >= 0")
        if self.base_delay > self.max_delay:
            raise ValueError("base_delay must be <= max_delay")

    @property
    def max_attempts(self) -> int:
        return 1 + self.max_retries

    def should_retry(self, error: BaseException, attempts_made: int) -> bool:
        return attempts_made < self.max_attempts and isinstance(error, self.retryable_errors)

    def backoff_cap(self, attempts_made: int) -> float:
        """Exponential cap before jitter: base, 2*base, 4*base ... limited by max_delay."""
        exponent = min(attempts_made - 1, 62)  # avoids int->float overflow on huge counts
        return min(self.max_delay, self.base_delay * 2.0**exponent)

    def delay(self, attempts_made: int) -> float:
        return self.jitter(self.backoff_cap(attempts_made))
