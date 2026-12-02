# Async Task Execution Engine — Stage I (Core)

Stdlib-only async task engine: worker pool, bounded priority queue, task state machine,
configurable retry policy, graceful/immediate shutdown. DAG scheduling is Stage II.

```bash
pip install pytest pytest-asyncio mypy ruff
python main.py          # demo
pytest -q               # 87 tests, < 1 s
mypy && ruff check .    # strict typing, lint
```

## Layout

| File | Responsibility |
|---|---|
| `task_engine/states.py` | `TaskStatus`, allowed transitions table, `InvalidTransitionError` |
| `task_engine/models.py` | `Task[T]`: definition + runtime state; the only place status changes |
| `task_engine/retry.py` | `RetryPolicy`: decides *whether* and *how long* to wait. Executes nothing |
| `task_engine/worker.py` | `execute()` (attempts, timeout, retry, cancellation) and `worker_loop()` |
| `task_engine/engine.py` | `TaskEngine`: validation, registry, queue, worker lifecycle, shutdown |

No separate `storage.py`: the in-memory store is one dict in the engine. It becomes its own
component when there is a second implementation to swap in (persistence, distributed).

## State machine

```
PENDING ──► QUEUED ──► RUNNING ──► SUCCESS
   │           │        │  ▲  └──► FAILED
   │           │        ▼  │
   │           │      RETRYING
   ▼           ▼        ▼
CANCELLED ◄────┴────────┘        (SUCCESS, FAILED, CANCELLED are terminal)
```

`QUEUED` means "accepted by the engine": either in the buffer or its producer is waiting
for buffer space. `RETRYING → RUNNING` reflects variant A (the worker sleeps through backoff).

## Key decisions

- **`Task[T]` is generic.** The client gets a typed `result`; the registry stores
  `Task[Any]`. Heterogeneous storage is not an argument against generics: it just means
  the type is erased at the registry boundary, the same way `list[object]` would.
- **Queue entries are `(priority, sequence, task)`.** `sequence` from `itertools.count()`
  is unique, so tuples never compare `Task` objects (which define no ordering → `TypeError`)
  and equal priorities come out FIFO.
- **Retries are off by default** (`max_retries=0`). Repeating a non-idempotent operation can
  duplicate its side effect, so retry must be chosen per task.
- **`join()` uses the engine's own counter of unfinished tasks, not `queue.join()`.**
  `queue.join()` doesn't see tasks whose producer is blocked on a full buffer, and it can
  return in the same tick a woken producer adds a new entry. A regression test covers this.
- **`CancelledError` raised *by the operation itself*** (it awaited something someone else
  cancelled) is a business failure → `FAILED`, worker survives. Only real cancellation of
  the worker (`Task.cancelling() > 0`) → `CANCELLED` and propagates.
- **Workers live in a `TaskGroup`.** An unexpected engine bug inside a worker cancels the
  owner and surfaces as an `ExceptionGroup` instead of silently losing a worker.
  Consequence: `start()` and `shutdown()` must run in the same asyncio task (`async with`).

## Retry: variant A vs variant B

|  | A: worker sleeps through backoff | B: delayed queue, worker freed |
|---|---|---|
| Throughput during an incident | Drops: N failing tasks with long backoff occupy all N workers while doing nothing | Preserved: healthy tasks keep running |
| Implementation | ~5 lines: `await sleep(delay)` inside the attempt loop | Separate delay structure (heap by `ready_at`) + a timer/scheduler that moves tasks back to the ready queue |
| State machine | `RETRYING → RUNNING` | `RETRYING → QUEUED → RUNNING`; a different worker may run the next attempt |
| Backpressure | Natural: a failing system slows intake | Must be explicit: delayed tasks still need a bound, otherwise the buffer limit is bypassed |
| Priority/fairness | Retry keeps its worker, so it effectively jumps the queue | Retry competes again; needs a rule for its priority on re-entry |
| Shutdown | Cancel the sleeping worker | Delayed tasks must also be drained (graceful: wait or cancel? a policy decision) |
| Concurrency limit to upstream | Implicit, equal to workers | Holds as well, but a burst of tasks becoming ready simultaneously can hit upstream at once |

A is adequate while backoffs are short relative to task duration. B becomes necessary when
backoffs are long (rate limits with `Retry-After` of tens of seconds) or the workers are a
scarce resource. B also belongs naturally to the Stage II scheduler, which will already own
"when is a task ready".
