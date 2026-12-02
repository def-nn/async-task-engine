"""Demo: priorities, a flaky operation with retry, a failing one, a timeout."""

import asyncio
import random

from task_engine import RetryPolicy, Task, TaskEngine


async def fetch_data() -> dict[str, int]:
    await asyncio.sleep(1)
    return {"records": 100}


async def search_web() -> list[str]:
    await asyncio.sleep(2)
    return ["source_1", "source_2"]


async def flaky_llm_call() -> str:
    await asyncio.sleep(0.3)
    if random.random() < 0.6:
        raise ConnectionError("upstream reset")
    return "summary text"


async def broken_parser() -> int:
    raise ValueError("unexpected schema")


async def hanging_tool() -> None:
    await asyncio.sleep(60)


async def main() -> None:
    random.seed(7)
    retry = RetryPolicy(max_retries=4, base_delay=0.2, max_delay=2.0)

    async with TaskEngine(workers=3, queue_size=10) as engine:
        await engine.submit(Task(id="fetch", operation=fetch_data, priority=1))
        await engine.submit(Task(id="search", operation=search_web, priority=2))
        await engine.submit(Task(id="llm", operation=flaky_llm_call, priority=0, retry=retry))
        await engine.submit(Task(id="parse", operation=broken_parser, priority=3, retry=retry))
        await engine.submit(Task(id="tool", operation=hanging_tool, priority=5, timeout=0.5))
        await engine.join()

        for t in engine.tasks():
            detail = repr(t.result) if t.error is None else repr(t.error)
            print(f"{t.id:<7} {t.status:<9} attempts={t.attempts}  {detail}")
        print("stats:", {k: v for k, v in engine.stats().items() if v})
        print("peak concurrency:", engine.peak_active)

    print("engine:", engine.state, "| alive workers:", engine.alive_workers)


if __name__ == "__main__":
    asyncio.run(main())
