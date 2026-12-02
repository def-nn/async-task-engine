import asyncio
from collections.abc import Awaitable, Callable


async def wait_until(predicate: Callable[[], bool], max_ticks: int = 1000) -> None:
    """Yield to the event loop until predicate() holds. Tick-based, not time-based."""
    for _ in range(max_ticks):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError("condition not reached")


async def settle(ticks: int = 50) -> None:
    """Give every runnable coroutine a chance to progress as far as it can."""
    for _ in range(ticks):
        await asyncio.sleep(0)


class Probe:
    """Independent measurement of concurrency and execution order —
    deliberately NOT relying on the engine's own counters."""

    def __init__(self) -> None:
        self.active = 0
        self.peak = 0
        self.started: list[str] = []
        self.gate = asyncio.Event()
        self.gate.set()

    def op(self, name: str, *, hold: bool = False, ticks: int = 1) -> Callable[[], Awaitable[str]]:
        async def operation() -> str:
            self.active += 1
            self.peak = max(self.peak, self.active)
            self.started.append(name)
            try:
                if hold:
                    await self.gate.wait()
                for _ in range(ticks):
                    await asyncio.sleep(0)
                return name
            finally:
                self.active -= 1

        return operation


def raising(*errors: BaseException | None) -> tuple[Callable[[], Awaitable[str]], list[int]]:
    """Operation that raises errors[i] on call i; None on a call means success."""
    calls: list[int] = []

    async def operation() -> str:
        calls.append(len(calls) + 1)
        err = errors[min(len(calls), len(errors)) - 1]
        await asyncio.sleep(0)
        if err is not None:
            raise err
        return "ok"

    return operation, calls


def no_jitter(cap: float) -> float:
    return cap
