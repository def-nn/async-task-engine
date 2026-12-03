"""Demo. Stage I: priorities, retry, failure, timeout. Stage II: a DAG workflow."""

import asyncio
import random

from task_engine import (
    ContextTask,
    ExecutionContext,
    Orchestrator,
    RetryPolicy,
    Task,
    TaskEngine,
    Workflow,
)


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


async def engine_demo() -> None:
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


# ---------- Stage II ----------


async def fetch_prices() -> list[float]:
    await asyncio.sleep(0.3)
    return [101.2, 102.5, 99.8]


async def fetch_news() -> list[str]:
    await asyncio.sleep(0.5)
    return ["central bank holds rates", "chip exports rise"]


async def fetch_social() -> list[str]:
    await asyncio.sleep(0.1)
    raise ConnectionError("rate limited")  # no retry policy: the branch fails


async def analyze(ctx: ExecutionContext) -> dict[str, object]:
    prices: list[float] = ctx.get_result("prices")
    news: list[str] = ctx.get_result("news")
    return {"avg_price": round(sum(prices) / len(prices), 2), "headlines": len(news)}


async def generate_report(ctx: ExecutionContext) -> str:
    analysis = ctx.get_result("analysis")
    return f"avg {analysis['avg_price']}, {analysis['headlines']} headlines"


async def summarize_social(ctx: ExecutionContext) -> str:
    return str(ctx.get_result("social"))


async def workflow_demo() -> None:
    workflow = Workflow(id="market_research")
    workflow.add_task(Task(id="prices", operation=fetch_prices))
    workflow.add_task(Task(id="news", operation=fetch_news))
    workflow.add_task(Task(id="social", operation=fetch_social))
    workflow.add_task(ContextTask(id="analysis", operation=analyze), depends_on={"prices", "news"})
    workflow.add_task(ContextTask(id="report", operation=generate_report), depends_on={"analysis"})
    workflow.add_task(ContextTask(id="buzz", operation=summarize_social), depends_on={"social"})

    async with Orchestrator(workers=3, queue_size=10) as orchestrator:
        handle = await orchestrator.submit(workflow)
        await handle.wait()

    print("\nworkflow:", handle.workflow_id, "->", handle.status)
    for node, task in handle.tasks().items():
        detail = repr(task.result) if task.error is None else repr(task.error)
        print(f"  {node:<9} {task.status:<8} {detail}")
    print("report:", handle.get_result("report"))


async def main() -> None:
    await engine_demo()
    await workflow_demo()


if __name__ == "__main__":
    asyncio.run(main())
