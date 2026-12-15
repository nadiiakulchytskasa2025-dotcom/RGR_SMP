# Посібник користувача `qsim`

## 1. Одноканальна система $M/M/1$

```python
from qsim import Environment, Exponential, FIFOQueue, QueueNode, Server, Sink, Source

env = Environment(seed=42)
src = Source(env, arrival_dist=Exponential(rate=4.0))
q = QueueNode(env, buffer=FIFOQueue())
srv = Server(env, service_dist=Exponential(rate=5.0), channels=1)
sink = Sink(env)

src >> q >> srv >> sink
env.run(until=10_000.0)
print(sink.summary())
```

## 2. Мережа з розгалуженням (`Router`) та пріоритетами (`PriorityQueue`)

```python
from qsim import (
    Environment,
    Exponential,
    FIFOQueue,
    PriorityQueue,
    QueueNode,
    Router,
    Server,
    Sink,
    Source,
)

env = Environment(seed=7)
src = Source(env, Exponential(rate=6.0), priority_fn=lambda: 0 if env.rng.random() < 0.2 else 1)
q_l1 = QueueNode(env, PriorityQueue(capacity=30), name="L1_Queue")
srv_l1 = Server(env, Exponential(rate=4.0), channels=2, name="L1_Support")
q_l2 = QueueNode(env, FIFOQueue(capacity=20), name="L2_Queue")
srv_l2 = Server(env, Exponential(rate=2.0), channels=2, name="L2_Engineers")
sink = Sink(env)

router = Router(env, routes=[(0.75, sink), (0.25, q_l2)], name="EscalationRouter")

src >> q_l1 >> srv_l1 >> router
q_l2 >> srv_l2 >> sink

env.run(until=5_000.0)
print(sink.summary())
```

## 3. Збір часових рядів та хуки

```python
from qsim import Deterministic, Environment, FIFOQueue, MetricsRecorder, QueueNode, Server, Sink, Source

env = Environment(seed=1)
recorder = MetricsRecorder(env)
dropped = []

@env.on_event("drop")
def on_drop(time, node, entity):
    dropped.append((time, node.name, entity.id))

src = Source(env, Deterministic(1.0), max_entities=5)
q = QueueNode(env, FIFOQueue(capacity=1), name="MainQ")
srv = Server(env, Deterministic(5.0), channels=1)
sink = Sink(env)

src >> q >> srv >> sink
env.run(until=20.0)
print("Dropped:", dropped)
print("Events:", dict(recorder.event_counts))
```
