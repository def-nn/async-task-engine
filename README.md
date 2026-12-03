# Async Task Execution Engine

Stdlib-only async task engine.

- **Stage I (data plane):** worker pool, bounded priority queue, task state machine,
  configurable retry policy, graceful/immediate shutdown.
- **Stage II (control plane):** DAG workflows, incremental scheduling, failure propagation,
  result passing between tasks, workflow lifecycle, orchestrator shutdown.

```bash
pip install pytest pytest-asyncio mypy ruff
python main.py          # demo
pytest -q               # 177 tests, < 1 s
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
| `task_engine/workflow.py` | `Workflow` definition, `ContextTask`, validation, compiled `Graph` |
| `task_engine/context.py` | `ExecutionContext`: a node's read-only view of its dependencies' results |
| `task_engine/scheduler.py` | `DagState` (Kahn + pruning), `WorkflowRun` (one execution, the handle) |
| `task_engine/orchestrator.py` | `Orchestrator`: event loop, ready heap, dispatcher, lifecycle |

No separate `storage.py`: the in-memory store is one dict in the engine. It becomes its own
component when there is a second implementation to swap in (persistence, distributed).

## State machine

```
PENDING ──► QUEUED ──► RUNNING ──► SUCCESS
   │           │        │  ▲  └──► FAILED
   │           │        ▼  │
   │           │      RETRYING
   ▼           ▼        ▼
CANCELLED ◄────┴────────┘        (SUCCESS, FAILED, CANCELLED, SKIPPED are terminal)

PENDING ──► SKIPPED              (workflow nodes only: a dependency did not succeed)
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
- **Each attempt runs in its own child `asyncio.Task`.** Business code never shares the
  worker's task, so whatever it does to `asyncio.current_task()` (even `cancel()` on it)
  only affects that attempt → `FAILED`, worker survives. A `CancelledError` that reaches
  the worker can only be the worker's own cancellation → `CANCELLED` and propagates.
  (`Task.cancelling()` was not enough: it says a cancel was requested, not by whom.)
  At most one child task per busy worker, so the task count stays bounded.
- **The task is read-only for the client after `submit()`.** Runtime state is exposed via
  read-only properties; definition fields (`id`, `operation`, `priority`, ...) are frozen
  once the task is `QUEUED`. Lifecycle methods (`_transition`, `_cancel`, ...) are
  engine-internal.
- **Workers live in a `TaskGroup` owned by a supervisor task** for the engine's whole life.
  `start()` and `shutdown()` may be called from any asyncio task. `shutdown()` only signals
  the supervisor and awaits it under `asyncio.shield`: cancelling the caller does not leave
  the engine stuck in `CLOSING`; a repeated `shutdown()` waits for the same shutdown, and
  `shutdown(graceful=False)` escalates a graceful one in progress. If `start()` itself is
  cancelled (a failed `__aenter__` gets no `__aexit__`), the engine closes itself.
- **`CLOSED` invariant: no accepted task is non-terminal, no producer is blocked in
  `submit()`.** The supervisor establishes it in a `finally`, after the TaskGroup has
  exited, so it holds on every exit path, including an unexpected engine bug inside a
  worker. In that case leftover tasks are `CANCELLED`, `join()` raises `EngineClosedError`
  and `shutdown()` re-raises the `ExceptionGroup` with the real cause.
- **Task definitions are validated on construction and again on `submit()`**, because
  definition fields stay writable until then. `NaN` timeouts/delays are rejected.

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

## Stage II: DAG workflows

```python
workflow = Workflow(id="market_research")
workflow.add_task(Task(id="prices", operation=fetch_prices))
workflow.add_task(Task(id="news", operation=fetch_news))
workflow.add_task(ContextTask(id="analysis", operation=analyze), depends_on={"prices", "news"})
workflow.add_task(ContextTask(id="report", operation=generate_report), depends_on={"analysis"})

async with Orchestrator(workers=3, queue_size=10) as orchestrator:
    handle = await orchestrator.submit(workflow)
    await handle.wait()
    print(handle.status, handle.get_result("report"))
```

```
            submit(workflow)
                  │ validate + freeze, create WorkflowRun
                  ▼
   ┌──────── scheduler loop ◄──── events (unbounded, put_nowait) ◄──┐
   │  DagState: readiness,                                          │
   │  failure propagation                                           │ engine hook
   ▼                                                                │
 ready heap (priority, seq) ──► dispatcher loop ──► TaskEngine ─────┘
                                (waits for engine capacity)
```

Workers know nothing about DAGs: a workflow task is an ordinary `Task` to the engine.

### Key decisions

- **Definition vs execution.** `Workflow` is a definition; `orchestrator.submit()` validates
  and freezes it and returns a `WorkflowRun` (the handle). Every run builds fresh engine
  `Task` objects, because a `Task` carries runtime state and can run once. The same
  `Workflow` can be submitted any number of times. `Task` objects passed to `add_task()`
  are templates: their definition is snapshotted, the object itself never runs.
- **Validation before anything runs.** Duplicate ids and self-dependencies are rejected in
  `add_task()`; unknown dependencies, cycles (with the cycle path in the error) and empty
  workflows in `validate()`, which `submit()` calls. Cycle detection is an iterative DFS,
  so a long chain does not hit the recursion limit. Disconnected subgraphs, several roots
  and several leaves are allowed. `depends_on="AB"` is a `TypeError`, not `{"A", "B"}`.
- **Own incremental Kahn instead of `graphlib`.** `remaining[n]` + reverse index
  `dependents`: a completion costs O(out-degree), a run O(V + E). `graphlib` has no
  notion of "this branch failed, prune it", which failure propagation needs.
- **Namespacing.** Engine task ids are `"{run_id}/{node_id}"`, `run_id` is a uuid hex.
  Equal local ids in different workflows, or in two runs of one workflow, never collide.
- **No deadlock at `queue_size=1`.** The engine reports completions through a synchronous
  hook (`on_task_finished`) that only does `put_nowait` on an unbounded queue, so a worker
  never waits for the scheduler. The scheduler loop never awaits the engine. Only the
  dispatcher awaits `engine.submit()`, and the engine always progresses without it.
- **Priorities among ready tasks** come from a heap in the orchestrator. The dispatcher
  pops only while the engine has capacity (`workers + queue_size`). Otherwise it would hold
  a popped task in a blocked `submit()` and let it overtake a more urgent task that becomes
  ready a moment later.
- **Failure propagation: all parents must succeed.** A `FAILED` node prunes everything
  downstream to `SKIPPED` (BFS over the reverse index); independent branches continue.
  `SKIPPED` tasks carry `DependencyFailedError(dependency, root_cause)` as their `error`.
  `RETRYING` is not terminal and triggers nothing: the engine reports only terminal tasks.
  A `CANCELLED` node cancels its downstream (they did not fail, they were stopped).
- **Results.** `ContextTask` operations receive an `ExecutionContext` with the results of
  their *direct, declared* dependencies only. Plain zero-argument `Task` operations keep
  working. The two kinds are distinguished by type, explicitly, not by inspecting the
  function signature. There is no global results dictionary. Read-only is *shallow*: the
  mapping is immutable, the result objects are the dependencies' own (no `deepcopy`:
  costly, not always possible). Nodes must not mutate results they receive; two
  children of one parent share the object, and the outcome would depend on timing.
- **Task ownership.** A run's tasks are frozen (`Task._freeze()`) when the run is
  registered, not only when the engine accepts them: a node can stay `PENDING` for a long
  time while the orchestrator already depends on its `id` and `priority`.
- **Workflow status precedence:** explicit cancellation (immediate shutdown) →
  `CANCELLED`; else any `FAILED` task → `FAILED`; else any cancelled task (engine died) →
  `CANCELLED`; else `SUCCESS`. Per-task statuses keep the details.
- **Three levels of waiting.** `engine.join()` waits only for tasks the engine has
  accepted, which excludes nodes still waiting for dependencies. `run.wait()` waits for one
  run, `orchestrator.join()` for all accepted runs.
- **Shutdown.** Graceful: reject new workflows, keep scheduling the accepted ones until all
  are terminal, then close the engine gracefully. Immediate: cancel every node the engine
  does not own yet, then the engine cancels queued and running tasks and reports them.
  A graceful shutdown can be escalated. The `CLOSED` invariant now covers runs too: every
  task and every run is terminal, no internal asyncio task is left.
- **Two supervisors, one fate.** The engine's supervisor is not in the orchestrator's
  `TaskGroup`, so its death would not propagate. An `engine-monitor` task inside that group
  waits for `engine.wait_closed()`; if the engine closes while no shutdown was requested,
  it raises `EngineStoppedError` (cause: `engine.failure`) and the orchestrator closes
  itself: rejects `submit()`, cancels its runs, `join()` raises, `shutdown()` re-raises.
- **Failure-safe cleanup.** `_close_out()` never schedules: no `_handle()`, no `DagState`,
  no propagation, any of which may be what crashed. It stops the engine, drops unapplied
  completions and aborts each remaining run (`WorkflowRun._abort()`: cancel non-terminal
  tasks, set the final status). `CLOSED` is set in a `finally` even if cleanup fails.
  Completions reported during a *normal* immediate shutdown are still applied with the
  regular logic before cleanup, so `SKIPPED` / `CANCELLED` stay precise.
- **Idempotent completions.** An owner entry exists only while a task is inside the
  engine (registered at dispatch, removed when its completion is applied). A redelivered
  or unknown event finds no entry and changes nothing; `SKIPPED` nodes never get one.

### Known limitations

- **Memory.** The event queue and the ready heap hold at most one entry per node of the
  accepted runs: bounded by the size of accepted workflows, not by time. But `submit()`
  has no admission limit yet, and finished runs and engine tasks are never evicted.
- **No per-run cancellation API.** A run ends `CANCELLED` only through immediate
  shutdown (or an engine failure). `run.cancel()` needs per-task cancellation in the engine.
- **Non-cooperative operations** (that swallow cancellation) still block shutdown, as in
  Stage I.
- Out of scope for this stage: dynamic DAGs, conditional branches, cyclic agent loops,
  delayed retry, persistence, distributed execution.
