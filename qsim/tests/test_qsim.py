"""Comprehensive pytest suite for the qsim library."""

from __future__ import annotations

import csv
import pytest

from qsim import (
    CustomDistribution,
    Deterministic,
    Entity,
    Environment,
    Exponential,
    FIFOQueue,
    LIFOQueue,
    MetricsRecorder,
    Normal,
    PriorityQueue,
    QueueNode,
    Router,
    Server,
    Sink,
    Source,
    Uniform,
    analytical_mmc,
    plot_queue_trace,
)


def test_deterministic_dd1_zero_wait():
    """In D/D/1 with inter-arrival 2.0 and service 1.5, no entity waits."""
    env = Environment()
    source = Source(env, arrival_dist=Deterministic(2.0), max_entities=5)
    queue = QueueNode(env, buffer=FIFOQueue())
    server = Server(env, service_dist=Deterministic(1.5), channels=1)
    sink = Sink(env)

    source >> queue >> server >> sink
    env.run(until=20.0)

    stats = sink.summary()
    assert stats["count"] == 5
    assert stats["avg_wait"] == pytest.approx(0.0)
    assert stats["avg_service"] == pytest.approx(1.5)
    assert stats["avg_system_time"] == pytest.approx(1.5)
    assert queue.max_length == 0


def test_deterministic_dd1_queue_accumulation():
    """Arrivals every 1.0, service 2.0 -> waits are [0.0, 1.0, 2.0]."""
    env = Environment()
    source = Source(env, arrival_dist=Deterministic(1.0), max_entities=3)
    queue = QueueNode(env, buffer=FIFOQueue())
    server = Server(env, service_dist=Deterministic(2.0), channels=1)
    sink = Sink(env)

    source >> queue >> server >> sink
    env.run(until=20.0)

    waits = [e.total_wait for e in sink.completed]
    assert waits == pytest.approx([0.0, 1.0, 2.0])
    assert queue.max_length == 1  # E1 completes at t=3.0 before E3 arrives at t=3.0


def test_step_execution_and_events_counter():
    """Environment.step executes events one by one until queue is empty."""
    env = Environment()
    log: list[float] = []
    env.schedule(2.5, lambda: log.append(env.now))
    env.schedule(1.0, lambda: log.append(env.now))

    assert env.pending_events == 2
    assert env.step() is True
    assert env.now == pytest.approx(1.0)
    assert env.step() is True
    assert env.now == pytest.approx(2.5)
    assert env.step() is False
    assert env.events_processed == 2
    assert log == [1.0, 2.5]


def test_queue_disciplines_fifo_lifo_priority():
    """Verify FIFO, LIFO, and PriorityQueue ordering (with FIFO tie-breaking)."""
    e1 = Entity(1, 0.0, priority=2)
    e2 = Entity(2, 0.0, priority=0)
    e3 = Entity(3, 0.0, priority=1)
    e4 = Entity(4, 0.0, priority=0)

    fifo, lifo, pq = FIFOQueue(), LIFOQueue(), PriorityQueue()
    for e in (e1, e2, e3, e4):
        assert fifo.push(e)
        assert lifo.push(e)
        assert pq.push(e)

    assert [fifo.pop().id for _ in range(4)] == [1, 2, 3, 4]
    assert [lifo.pop().id for _ in range(4)] == [4, 3, 2, 1]
    assert [pq.pop().id for _ in range(4)] == [2, 4, 3, 1]
    assert fifo.pop() is None


def test_queue_capacity_drops_and_hook():
    """Limited queue capacity drops excess entities and triggers @env.on_event('drop')."""
    env = Environment()
    dropped_ids: list[int] = []

    @env.on_event("drop")
    def on_drop(time, node, entity):
        dropped_ids.append(entity.id)

    source = Source(env, arrival_dist=Deterministic(1.0), max_entities=5)
    queue = QueueNode(env, buffer=FIFOQueue(capacity=1))
    server = Server(env, service_dist=Deterministic(10.0), channels=1)
    sink = Sink(env)

    source >> queue >> server >> sink
    env.run(until=50.0)

    assert queue.dropped == 3
    assert dropped_ids == [3, 4, 5]
    assert sink.summary()["count"] == 2


def test_direct_server_loss_system():
    """Server without QueueNode drops entities arriving while all channels are busy."""
    env = Environment()
    source = Source(env, Deterministic(1.0), max_entities=4)
    server = Server(env, Deterministic(2.5), channels=1)
    sink = Sink(env)

    source >> server >> sink
    env.run(until=20.0)

    assert server.served == 2
    assert server.dropped == 2
    assert sink.summary()["count"] == 2


def test_reproducibility_with_seed():
    """Identical seeds must yield bit-for-bit identical simulation statistics."""
    def run_once() -> dict[str, float]:
        env = Environment(seed=123)
        s = Source(env, Exponential(3.0))
        q = QueueNode(env)
        srv = Server(env, Exponential(4.0))
        sk = Sink(env)
        s >> q >> srv >> sk
        env.run(until=2000.0)
        return sk.summary()

    assert run_once() == run_once()


def test_router_probabilistic_and_policy():
    """Router supports both probabilistic splitting and deterministic policy routing."""
    env = Environment(seed=7)
    src = Source(env, Deterministic(1.0), max_entities=1000)
    sink_a = Sink(env, name="A")
    sink_b = Sink(env, name="B")
    router = Router(env, routes=[(0.3, sink_a), (0.7, sink_b)])

    src >> router
    env.run(until=2000.0)

    assert len(sink_a.completed) + len(sink_b.completed) == 1000
    assert 250 < len(sink_a.completed) < 350

    # Custom policy routing based on entity priority
    env2 = Environment()
    src2 = Source(
        env2,
        Deterministic(1.0),
        max_entities=10,
        priority_fn=lambda: 0 if src2.generated % 2 == 0 else 1,
    )
    vip_sink = Sink(env2, name="VIP")
    std_sink = Sink(env2, name="STD")
    policy_router = Router(
        env2,
        policy=lambda e: vip_sink if e.priority == 0 else std_sink,
    )
    src2 >> policy_router
    env2.run(until=20.0)

    assert len(vip_sink.completed) == 5
    assert len(std_sink.completed) == 5


def test_distributions_and_custom_distribution():
    """Uniform, Normal, and CustomDistribution produce valid non-negative samples."""
    env = Environment(seed=99)
    u = Uniform(1.0, 3.0)
    n = Normal(mean=0.5, std=2.0)
    c = CustomDistribution(lambda rng: rng.choice([0.5, 1.5]))

    for _ in range(100):
        assert 1.0 <= u.sample(env.rng) <= 3.0
        assert n.sample(env.rng) >= 0.0
        assert c.sample(env.rng) in (0.5, 1.5)


def test_metrics_recorder_and_csv_export(tmp_path):
    """MetricsRecorder logs queue traces and exports valid CSV files."""
    env = Environment(seed=11)
    recorder = MetricsRecorder(env)
    src = Source(env, Deterministic(1.0), max_entities=6)
    q = QueueNode(env, FIFOQueue(capacity=2), name="MainQ")
    srv = Server(env, Deterministic(3.0), channels=1)
    sk = Sink(env)

    src >> q >> srv >> sk
    env.run(until=30.0)

    assert recorder.event_counts["enqueue"] > 0
    assert recorder.event_counts["drop"] > 0
    csv_path = recorder.export_queue_trace_csv("MainQ", tmp_path / "trace.csv")
    with csv_path.open(encoding="utf-8") as fh:
        rows = list(csv.reader(fh))
    assert rows[0] == ["time", "queue_length"]
    assert len(rows) > 2


@pytest.mark.parametrize(
    "lam,mu,c",
    [
        (4.0, 5.0, 1),  # M/M/1, rho = 0.8
        (7.0, 3.0, 3),  # M/M/3, rho = 0.778
    ],
)
def test_mmc_matches_analytical_formulas(lam: float, mu: float, c: int):
    """Statistical validation of M/M/1 and M/M/3 against Erlang-C (within 5%)."""
    theory = analytical_mmc(lam, mu, c)
    env = Environment(seed=42)
    source = Source(env, Exponential(lam))
    queue = QueueNode(env)
    server = Server(env, Exponential(mu), channels=c)
    sink = Sink(env)

    source >> queue >> server >> sink
    env.run(until=60_000.0)

    sim = sink.summary()
    assert server.utilization == pytest.approx(theory["rho"], rel=0.05)
    assert queue.avg_length == pytest.approx(theory["Lq"], rel=0.05)
    assert sim["avg_wait"] == pytest.approx(theory["Wq"], rel=0.05)
    assert sim["avg_system_time"] == pytest.approx(theory["W"], rel=0.05)


def test_validation_exceptions():
    """Invalid types and parameter values raise TypeError or ValueError."""
    with pytest.raises(TypeError):
        Environment(seed="42")  # type: ignore[arg-type]

    env = Environment()
    with pytest.raises(ValueError):
        env.schedule(-1.0, lambda: None)
    with pytest.raises(TypeError):
        env.schedule("1.0", lambda: None)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        env.run(until=-5.0)

    with pytest.raises(ValueError):
        Exponential(0.0)
    with pytest.raises(ValueError):
        Uniform(5.0, 2.0)
    with pytest.raises(ValueError):
        Normal(1.0, -0.5)
    with pytest.raises(ValueError):
        Deterministic(-1.0)
    with pytest.raises(TypeError):
        FIFOQueue(capacity="10")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        FIFOQueue(capacity=-1)
    with pytest.raises(ValueError):
        Server(env, Deterministic(1.0), channels=0)
    with pytest.raises(ValueError):
        Router(env, routes=[(0.4, Sink(env)), (0.4, Sink(env))])
    with pytest.raises(ValueError):
        analytical_mmc(lam=5.0, mu=5.0, c=1)
    with pytest.raises(RuntimeError):
        Source(env, Deterministic(1.0)).receive(Entity(1, 0.0))


def test_optional_matplotlib_plotting(tmp_path):
    """Optional visualization test skips cleanly when matplotlib is not installed."""
    pytest.importorskip("matplotlib")
    import matplotlib
    matplotlib.use("Agg")

    trace = [(0.0, 0), (1.0, 1), (2.5, 3), (4.0, 1)]
    out_png = tmp_path / "queue_trace.png"
    fig = plot_queue_trace(trace, title="Test Trace", save_path=out_png)
    assert fig is not None
    assert out_png.exists() and out_png.stat().st_size > 0
