# Task Engine — контекст для Claude Code

Навчальний проєкт курсу «Python Engineering → AI Agent Engineering», День 4.
Async Task Execution Engine — майбутнє ядро власного AI Agent Orchestrator.
Повне завдання: `docs/day4-spec.md`. Рішення та порівняння retry A/B: `README.md`.

Спілкування — українською. Код, коментарі, docstrings, повідомлення комітів — англійською.

## Стан

- **Етап I (core) — готовий:** модель задачі, state machine, worker pool, bounded priority
  queue, `RetryPolicy`, graceful/immediate shutdown. 101 тест.
  Виправлено за двома рев'ю: C01, C02, M01, M03, M04, M05, m03, m04, m05.
  Свідомо відкладено: M02 (bounded admission), result retention, m01 (monotonic), m02,
  delayed retry queue, starvation prevention, S01–S02.
- **Етап II (DAG / Scheduler) — реалізовано, виправлено за рев'ю (C03, M06, M07, m06–m08) і фінальним (2 minor),
  зараховано.** `workflow.py`, `scheduler.py`, `orchestrator.py`, `context.py`;
  177 тестів. Рішення та обмеження — `README.md`, розділ «Stage II». У Core Engine додано:
  `SKIPPED`, `Task._skip()`, `Task._freeze()`, хук `on_task_finished`, `wait_closed()`, `failure`.
  Свідомо відкладено: `run.cancel()` (потрібне поштучне скасування в engine), admission
  limit на `orchestrator.submit()`, видалення завершених runs.
- Відповіді на 5 архітектурних питань (`docs/day4-spec.md`, §14) — ще не написані.

## Команди

```bash
pip install pytest pytest-asyncio mypy ruff
pytest -q                 # усе має бути зеленим
mypy                      # strict, лише пакет task_engine
ruff check . && ruff format --check .
python main.py            # демо
```

## Обмеження

- Лише stdlib + pytest, pytest-asyncio, mypy, ruff. Жодних Celery, Redis, LangChain тощо.
- Стан у пам'яті, без БД. Python ≥ 3.12.
- Не додавати абстракцій без другої реалізації або реальної потреби.

## Ухвалені рішення — не «виправляти» без обговорення

- `Task[T]` generic; реєстр зберігає `Task[Any]`.
- Статус змінюється тільки через `Task.transition()` (синхронний, без `await` усередині).
  Він же інкрементує `attempts` і ставить `started_at` / `finished_at`.
- `QUEUED` = прийнято engine: у буфері АБО producer чекає місця в повній черзі.
- Запис у черзі `(priority, sequence, task)`; `sequence` з `itertools.count()` —
  FIFO для однакових пріоритетів і жодних порівнянь `Task`.
- `RetryPolicy` за замовчуванням `max_retries=0` (retry небезпечний для неідемпотентних операцій).
  Jitter і `sleep` інжектуються — для детермінованих тестів.
- Retry — варіант A (worker спить під час backoff): `RETRYING → RUNNING`.
- `engine.join()` чекає на власний лічильник незавершених задач (`_outstanding` + `Event`,
  з повторною перевіркою після кожного пробудження), **не на `queue.join()`**.
  Причина: `queue.join()` не бачить задач заблокованих producers і може повернутися в той самий
  tick, коли розблокований producer кладе новий запис. Регресійний тест:
  `test_graceful_shutdown_with_instant_operations_and_blocked_producer`.
- Кожна спроба виконується в окремій дочірній `asyncio.Task` (`worker._run_attempt`).
  Скасування цієї задачі (зокрема самою операцією) → FAILED, worker живий. `CancelledError`,
  що дійшов до worker, — це лише скасування самого worker. (Раніше розрізняли через
  `cancelling()` — не працювало, див. рев'ю Етапу I, C02.)
- Після `submit()` Task для клієнта read-only: runtime-стан — властивості без setter,
  поля визначення заморожені з `QUEUED`. Мутатори (`_transition`, `_succeed`, `_fail`,
  `_retrying`, `_cancel`) — лише для engine/worker.
- Workers живуть у `asyncio.TaskGroup`, яким усе життя володіє supervisor-задача.
  `shutdown()` лише сигналізує їй і чекає під `asyncio.shield`: скасування того, хто викликав,
  не зупиняє shutdown; повторний виклик чекає той самий shutdown, `graceful=False` — ескалює.
  `start()`/`shutdown()` можна викликати з різних задач. Основний інтерфейс — `async with`.
  Скасований `start()` сам закриває engine (`__aexit__` після невдалого `__aenter__` не буде).
- Інваріант `CLOSED`: жодної нетермінальної прийнятої задачі, жодного заблокованого
  producer. Встановлюється в `finally` supervisor (`_close_out`) після виходу з TaskGroup —
  на будь-якому шляху, зокрема після падіння worker. `_idle` ставиться лише разом з
  `_outstanding == 0`, інакше `join()` крутиться без yield.
- Definition Task валідується при створенні й повторно в `submit()`.
- Окремого `storage.py` немає: сховище — `dict` в engine, доки не з'явиться друга реалізація.
- Етап II: `Workflow` — визначення, `WorkflowRun` — окремий запуск зі свіжими `Task`
  (id в engine: `"{run_id}/{node_id}"`). Worker лише публікує завершення (`put_nowait`),
  scheduler ніколи не чекає на engine, dispatcher бере з ready-heap лише за наявності
  місця в engine (`workers + queue_size`) — інакше priority inversion.
- Фінальний статус workflow: явне скасування → `CANCELLED`; інакше `FAILED`, якщо є FAILED;
  інакше `CANCELLED`, якщо є скасовані; інакше `SUCCESS`.
- Аварія engine → `engine-monitor` у TaskGroup оркестратора піднімає `EngineStoppedError`.
  `Orchestrator._close_out()` не викликає scheduling-логіку (`_handle`, `DagState`) —
  лише `WorkflowRun._abort()`. `_owners` містить лише задачі всередині engine.

## Правила для тестів

- Синхронізація через `asyncio.Event` і `wait_until()` / `settle()` з `tests/helpers.py`
  (tick-based). Жодних `sleep(0.1)` «щоб встигло».
- Конкурентність вимірюється незалежно від лічильників engine (`Probe` у `tests/helpers.py`).
- `tests/conftest.py` ставить 5-секундний дедлайн на кожен async-тест: зависання = червоний тест.
- Новий тест має ловити відповідний баг: перевіряти мутацією коду (тимчасово зламати логіку →
  тест мусить впасти). Тест, що зелений за будь-якого коду, нічого не доводить.
- Перед комітом: `pytest`, `mypy`, `ruff` — усе зелене.
