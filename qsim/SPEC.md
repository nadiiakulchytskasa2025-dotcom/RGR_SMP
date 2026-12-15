# SPEC.md — Технічна специфікація бібліотеки `qsim`

**Автор:** Кульцицька Надія, група СА-22  
**Дисципліна:** Спеціальні мови програмування

## 1. Призначення та обмеження

- Бібліотека `qsim` є domain-agnostic інструментом дискретно-подійного моделювання систем масового обслуговування (СМО).
- Ядро бібліотеки реалізується виключно засобами стандартної бібліотеки Python >= 3.10 (`heapq`, `collections`, `dataclasses`, `typing`, `random`, `math`, `csv`).
- Візуалізація винесена в опціональну залежність `matplotlib` і не повинна блокувати імпорт основного пакета.

## 2. Контракти модулів

### 2.1 `qsim.core`
- `Event(time: float, seq: int, callback: Callable[[], None], name: str = "")` — порівнюваний датаклас (`order=True, slots=True`), де `seq` гарантує стабільний порядок виконання одночасних подій (FIFO при рівному `time`).
- `Environment(seed: int | None = None)`:
  - `now: float` — поточний модельний час (початково `0.0`).
  - `rng: random.Random` — ізольований генератор псевдовипадкових чисел; однаковий `seed` гарантує повний детермінізм.
  - `schedule(delay: float, callback, name="") -> Event` — планує подію на `now + delay`; викликає `TypeError` якщо `delay` не число або `callback` не callable, та `ValueError` якщо `delay < 0`.
  - `on_event(event_type: str)` — декоратор підписки на події (`enqueue`, `drop`, `service_start`, `service_complete`).
  - `step() -> bool` — виконує одну наступну подію з купи; повертає `False`, якщо черга порожня.
  - `run(until: float) -> None` — виконує всі події з `event.time <= until` і встановлює `now = until`; викликає `ValueError`, якщо `until < now`.

### 2.2 `qsim.entities`
- `Entity` (`slots=True`): `id`, `created_at`, `priority=0`, `total_wait=0.0`, `total_service=0.0`, `completed_at=None`, `metadata: dict`.
- Властивість `system_time` повертає `completed_at - created_at` або `None`, якщо заявка не завершена.

### 2.3 `qsim.distributions`
- Контракт `Distribution(Protocol)` вимагає метод `sample(self, rng: random.Random) -> float`.
- Реалізації: `Exponential(rate > 0)`, `Uniform(0 <= low <= high)`, `Normal(mean, std >= 0)` (усікається знизу нулем), `Deterministic(value >= 0)`, `CustomDistribution(fn)`.
- Некоректні типи аргументів викликають `TypeError`, некоректні межі — `ValueError`.

### 2.4 `qsim.queues`
- Контракт `QueueBuffer(Protocol)`: `capacity: int | None`, `push(entity) -> bool`, `pop() -> Entity | None`, `__len__() -> int`.
- Реалізації: `FIFOQueue`, `LIFOQueue`, `PriorityQueue` (менше значення `entity.priority` = вищий пріоритет; при рівному пріоритеті зберігається FIFO).
- `capacity` має бути `None` або цілим числом `>= 0` (інакше `TypeError`/`ValueError`).

### 2.5 `qsim.nodes`
- `Node(ABC)` підтримує оператор `>>` (`__rshift__`) для побудови орієнтованого графа СМО.
- `Source`: генерує заявки за `arrival_dist` (опціонально обмежено `max_entities` та `priority_fn`). Виклик `receive()` заборонено (`RuntimeError`).
- `QueueNode`: буферизує заявки, автоматично передає заявку напряму у вільний `Server`, підтримує інтегральний підрахунок `avg_length` та `max_length`.
- `Server`: підтримує `channels >= 1`, інтегральний підрахунок `utilization`, роботу як із підключеними `QueueNode`, так і без черги (система з відмовами).
- `Router`: маршрутизація за ймовірностями (`routes`, сума ймовірностей має дорівнювати `1.0` з допуском `1e-6`) або за довільною функцією `policy(entity) -> Node`.
- `Sink`: фіксує завершення заявок та формує зведення `summary()`.

### 2.6 `qsim.metrics`
- `MetricsRecorder(env)`: підписується на події рушія, фіксує часові ряди довжин черг, підраховує події, експортує у CSV.
- `analytical_mmc(lam, mu, c)`: обчислює точні характеристики $M/M/c$ ($\rho$, $P_0$, $P_{\text{wait}}$, $L_q$, $W_q$, $W$) для верифікації симуляції.
- `plot_queue_trace(...)`: будує графік довжини черги за допомогою опціональної бібліотеки `matplotlib`.
