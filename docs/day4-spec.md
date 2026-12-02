# День 4 — Advanced Async Architecture (вихідне завдання)

Async Task Execution Engine — універсальний механізм виконання асинхронних задач,
майбутнє ядро власного AI Agent Orchestrator. Робота над системою, компоненти якої
мають коректно взаємодіяти, а не над окремими функціями.

## 1. Архітектура

```
Client / External API      створення та надсилання задач
        │
Task Engine                Validation · Registration · Lifecycle
        │
Scheduler                  Dependencies · Priority · Readiness
        │
Bounded Priority Queue     обмежений буфер готових задач
        │
Worker 1..N                Execute / Retry
        │
Result & State Store       Results · Exceptions · Status · Metrics
```

Worker не вирішує, яку задачу виконувати наступною. Scheduler не виконує бізнес-логіку.
Бізнес-логікою надалі будуть запити до LLM, пошук, обробка документів, виконання коду,
виклики зовнішніх інструментів.

## 2. Концепції

Producer–Consumer, Worker Pool, Backpressure, Structured Concurrency,
Finite State Machine, Directed Acyclic Graph.

Ресурси: `asyncio.Queue` (`PriorityQueue`, `maxsize`, `join`, `task_done`),
`asyncio.TaskGroup`, `heapq` (tie-breaking), `graphlib.TopologicalSorter`, `asyncio.Event`.

# Етап I. Core Execution Engine

## 3. Task Model

Обов'язкові атрибути: `id`, `name`, `operation` (async-функція), `priority`, `status`,
`timeout` (на одну спробу), `max_retries` (додаткові спроби), `attempts`, `result`,
`error`, `created_at`, `started_at`, `finished_at`.
Generic (`Task[str]`, `Task[dict[str, object]]`) — доречний, але не обов'язковий;
рішення треба аргументувати.

## 4. State Machine

`status` змінюється лише через централізований механізм переходів
(орієнтовно `task.transition(TaskStatus.RUNNING)`).
SUCCESS, FAILED, CANCELLED — термінальні. RETRYING — очікування наступної спроби.
Заборонені, наприклад: SUCCESS→RUNNING, FAILED→QUEUED, PENDING→SUCCESS, CANCELLED→RUNNING.

## 5. Worker Pool

```python
engine = TaskEngine(workers=3, queue_size=10)
await engine.start()
await engine.submit(task_a)
await engine.join()
await engine.shutdown()
```

- Рівно `workers` довгоживучих виконавців.
- Worker бере наступну задачу з черги, після завершення повертається до очікування.
- Черга обмежена; `submit()` чекає, якщо вона заповнена.
- Помилка бізнес-операції не знищує worker.
- Не створювати окрему `asyncio.Task` на кожну задачу заздалегідь.

Обмежена черга не гарантує обмеженої пам'яті всієї системи, якщо зберігаються всі задачі
та результати.

## 6. Priority Scheduling

`asyncio.PriorityQueue`, менше число = вищий пріоритет; однаковий пріоритет — FIFO.
Non-preemptive: високопріоритетна задача не перериває запущену.
Дослідити, чому `await queue.put((task.priority, task))` проблемний (підказка: `itertools.count()`).

## 7. Retry Policy

Незалежний конфігурований компонент:

```python
RetryPolicy(max_retries=3, base_delay=0.5, max_delay=8.0,
            retryable_errors=(ConnectionError, TimeoutError))
```

Exponential backoff, full jitter, timeout кожної спроби, коректне поширення `CancelledError`.

Архітектурне питання: варіант A (worker спить під час backoff) vs варіант B (delayed queue,
worker вільний). Для першої версії достатньо A; пояснити переваги, недоліки, складність обох.

# Етап II. Task Orchestration

## 8. DAG

Приклад workflow: A і B незалежні; C залежить від A; D — від B; E — від C і D.
До моделі задачі додається `dependencies: set[str]`.

Вимоги до Scheduler:
- Задача не потрапляє в execution queue, поки не завершені всі залежності.
- Незалежні задачі виконуються конкурентно.
- Цикли виявляються до запуску workflow.
- Посилання на неіснуючу задачу — помилка.
- Якщо батьківська задача остаточно провалилася, залежні не виконуються (стан `SKIPPED`).
- Задача не може потрапити в чергу двічі через одночасне завершення кількох залежностей.

`graphlib.TopologicalSorter` дозволено. Для DAG — окремий метод реєстрації цілого
workflow, щоб перевіряти залежності й цикли до виконання.

## 9. Graceful Shutdown

`shutdown(graceful=True)` / `shutdown(graceful=False)`:

| Поведінка | Graceful | Immediate |
|---|---|---|
| Нові задачі | Ні | Ні |
| Активні задачі | Завершуються | Cancellation |
| Задачі в черзі | Виконуються | Скасовуються |
| Workers | Завершуються після роботи | Скасовуються |
| Фінальні стани | Зберігаються | Зберігаються |

У graceful-режимі мають завершитися й прийняті DAG-задачі, що чекають залежностей.
Уникати нескінченного `queue.join()` і workers, заблокованих на `put()` у повну чергу.

## 12. Acceptance checklist

Етап I:
- [x] 100 задач виконуються пулом із 5 workers
- [x] Кількість активних операцій ніколи не перевищує ліміт
- [x] Заповнена черга призупиняє producer
- [x] Пріоритети дотримуються серед задач, що очікують
- [x] Однакові пріоритети — FIFO
- [x] Помилка задачі не знищує worker
- [x] Retry, timeout та cancellation працюють коректно
- [x] Недопустимий перехід між станами відхиляється

Етап II:
- [ ] DAG виконується з дотриманням залежностей
- [ ] Циклічні залежності виявляються до виконання
- [ ] Неіснуючі залежності відхиляються
- [ ] Провал батьківської задачі блокує залежні
- [ ] Задачі не дублюються в черзі
- [~] Graceful shutdown завершує прийняту роботу (без DAG-частини)
- [x] Immediate shutdown скасовує незавершені задачі
- [x] Після shutdown не залишається активних workers

## 13. Обмеження

Дозволено: stdlib, `pytest`, `pytest-asyncio`, `mypy`, `ruff`.
Заборонено поки: Celery, Redis, Kafka, Ray, Prefect, Airflow, LangChain, LangGraph, БД.
Стан лише в пам'яті; відновлення після падіння процесу не гарантується.

## 14. Питання для фінального рев'ю (відповісти разом з Етапом II)

1. Хто власник стану задачі — задача, Worker, Scheduler чи Engine? Чому?
2. Як гарантується, що задача не виконається двічі через race condition?
3. Що станеться, якщо всі workers одночасно перейдуть у retry з тривалим backoff?
4. Як уникнути starvation низькопріоритетних задач при постійному потоці високопріоритетних?
5. Які компоненти зміняться, якщо система працюватиме на десяти незалежних серверах?
