"""Two-tier IT support center network demo using PriorityQueue, Router, and hooks."""

from qsim import (
    Environment,
    Exponential,
    FIFOQueue,
    MetricsRecorder,
    PriorityQueue,
    QueueNode,
    Router,
    Server,
    Sink,
    Source,
)


def run_demo(horizon: float = 2_000.0, seed: int = 7) -> dict[str, float]:
    env = Environment(seed=seed)
    recorder = MetricsRecorder(env)

    # 20% VIP tickets (priority=0), 80% standard tickets (priority=1)
    source = Source(
        env,
        arrival_dist=Exponential(rate=5.0),
        priority_fn=lambda: 0 if env.rng.random() < 0.2 else 1,
        name="Tickets",
    )

    l1_queue = QueueNode(env, buffer=PriorityQueue(capacity=25), name="L1_Queue")
    l1_server = Server(env, service_dist=Exponential(rate=3.0), channels=2, name="L1_Agents")

    l2_queue = QueueNode(env, buffer=FIFOQueue(capacity=15), name="L2_Queue")
    l2_server = Server(env, service_dist=Exponential(rate=1.8), channels=2, name="L2_Engineers")

    sink_resolved = Sink(env, name="Resolved")

    # 70% resolved at L1, 30% escalated to L2
    router = Router(
        env,
        routes=[(0.70, sink_resolved), (0.30, l2_queue)],
        name="EscalationRouter",
    )

    source >> l1_queue >> l1_server >> router
    l2_queue >> l2_server >> sink_resolved

    env.run(until=horizon)

    summary = sink_resolved.summary()
    vip_waits = [e.total_wait for e in sink_resolved.completed if e.priority == 0]
    std_waits = [e.total_wait for e in sink_resolved.completed if e.priority == 1]

    print("=== Two-Tier IT Support Network Simulation ===")
    print(f"Generated tickets : {source.generated}")
    print(f"Resolved tickets  : {summary['count']}")
    print(f"Dropped (L1 / L2) : {l1_queue.dropped} / {l2_queue.dropped}")
    print(f"L1 utilization    : {l1_server.utilization:.3f} (avg queue={l1_queue.avg_length:.2f})")
    print(f"L2 utilization    : {l2_server.utilization:.3f} (avg queue={l2_queue.avg_length:.2f})")
    print(f"Avg wait VIP (p=0): {sum(vip_waits) / len(vip_waits):.4f}")
    print(f"Avg wait STD (p=1): {sum(std_waits) / len(std_waits):.4f}")
    print(f"Recorded events   : {dict(recorder.event_counts)}")
    return summary


if __name__ == "__main__":
    run_demo()
