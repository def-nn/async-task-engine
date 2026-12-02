# Task Engine — контекст для Claude Code

Навчальний проєкт курсу «Python Engineering → AI Agent Engineering», День 4.
Async Task Execution Engine — майбутнє ядро власного AI Agent Orchestrator.
Повне завдання: `docs/day4-spec.md`. Рішення та порівняння retry A/B: `README.md`.

Спілкування — українською. Код, коментарі, docstrings, повідомлення комітів — англійською.

## Стан

- **Етап I (core) — готовий:** модель задачі, state machine, worker pool, bounded priority
  queue, `RetryPolicy`, graceful/immediate shutdown. 87 тестів.
- **Етап II (DAG / Scheduler) — наступний.** Чекає проміжного code review Етапу I.
- Відповіді на 5 архітектурних питань (`docs/day4-spec.md`, §14) — разом з Етапом II.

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
- `CancelledError`, що вилетів із самої операції (а не скасування worker), → FAILED, worker живий.
  Розрізнення через `asyncio.current_task().cancelling()`.
- Workers живуть у `asyncio.TaskGroup`; `start()` і `shutdown()` мають викликатися з однієї
  asyncio-задачі. Основний інтерфейс — `async with TaskEngine(...)`.
- Окремого `storage.py` немає: сховище — `dict` в engine, доки не з'явиться друга реалізація.

## Правила для тестів

- Синхронізація через `asyncio.Event` і `wait_until()` / `settle()` з `tests/helpers.py`
  (tick-based). Жодних `sleep(0.1)` «щоб встигло».
- Конкурентність вимірюється незалежно від лічильників engine (`Probe` у `tests/helpers.py`).
- `tests/conftest.py` ставить 5-секундний дедлайн на кожен async-тест: зависання = червоний тест.
- Новий тест має ловити відповідний баг: перевіряти мутацією коду (тимчасово зламати логіку →
  тест мусить впасти). Тест, що зелений за будь-якого коду, нічого не доводить.
- Перед комітом: `pytest`, `mypy`, `ruff` — усе зелене.
