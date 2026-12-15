# qsim — Бібліотека дискретно-подійного моделювання черг та СМО

> **РГР із дисципліни «Спеціальні мови програмування»**  
> **Виконала:** Кульцицька Надія, група СА-22

`qsim` — легковагова Python-бібліотека без обов'язкових зовнішніх залежностей для дискретно-подійного моделювання (Discrete-Event Simulation, DES) систем та мереж масового обслуговування (СМО).

## Основні можливості

- **Ядро DES (`qsim.core`)**: віртуальний годинник, бінарна купа подій (`heapq`), детермінізм за `seed`, система хуків через декоратор `@env.on_event(...)`.
- **Декларативний міні-DSL (`qsim.nodes`)**: поєднання вузлів мережі оператором `>>` (`source >> queue >> server >> sink`).
- **Дисципліни черг (`qsim.queues`)**: `FIFOQueue`, `LIFOQueue`, `PriorityQueue` із підтримкою обмеження ємності (системи з відмовами) та контрактом `QueueBuffer` (`typing.Protocol`).
- **Стохастичні розподіли (`qsim.distributions`)**: `Exponential`, `Uniform`, `Normal`, `Deterministic`, `CustomDistribution` через контракт `Distribution`.
- **Метрики та аналітика (`qsim.metrics`)**: запис часових рядів `MetricsRecorder`, експорт у CSV, аналітичні формули Ерланга для $M/M/c$ (`analytical_mmc`) та опціональна візуалізація через `matplotlib`.

## Встановлення

```bash
python3 -m pip install -e ".[dev]"
# Опціонально для побудови графіків:
python3 -m pip install -e ".[viz]"
```

## Швидкий старт

```python
from qsim import Environment, Exponential, FIFOQueue, QueueNode, Server, Sink, Source

env = Environment(seed=42)
source = Source(env, arrival_dist=Exponential(rate=4.0))
queue = QueueNode(env, buffer=FIFOQueue(capacity=50))
server = Server(env, service_dist=Exponential(rate=5.0), channels=1)
sink = Sink(env)

source >> queue >> server >> sink
env.run(until=10_000.0)

print(sink.summary())
print(f"Utilization: {server.utilization:.3f}, Avg queue length: {queue.avg_length:.3f}")
```

## Запуск тестів і прикладів

```bash
python3 -m pytest
python3 examples/validate_mmc.py
python3 examples/support_center_network.py
# Або відкрити інтерактивний записник examples/demo_qsim.ipynb у VS Code / Jupyter
```
