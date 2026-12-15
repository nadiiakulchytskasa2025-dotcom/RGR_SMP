"""Validate qsim against exact analytical Erlang-C formulas for M/M/1 and M/M/c."""

from qsim import (
    Environment,
    Exponential,
    FIFOQueue,
    QueueNode,
    Server,
    Sink,
    Source,
    analytical_mmc,
)


def run_validation(lam: float, mu: float, c: int, horizon: float = 50_000.0) -> None:
    env = Environment(seed=42)
    source = Source(env, arrival_dist=Exponential(rate=lam))
    queue = QueueNode(env, buffer=FIFOQueue())
    server = Server(env, service_dist=Exponential(rate=mu), channels=c)
    sink = Sink(env)

    source >> queue >> server >> sink
    env.run(until=horizon)

    sim = sink.summary()
    theory = analytical_mmc(lam, mu, c)
    littles_lhs = queue.avg_length
    littles_rhs = sim["throughput"] * sim["avg_wait"]

    print(f"=== M/M/{c} (lambda={lam}, mu={mu}, T={horizon:.0f}) ===")
    rows = [
        ("Utilization (rho)", theory["rho"], server.utilization),
        ("Avg queue len (Lq)", theory["Lq"], queue.avg_length),
        ("Avg wait time (Wq)", theory["Wq"], sim["avg_wait"]),
        ("Avg system time (W)", theory["W"], sim["avg_system_time"]),
    ]
    for label, th, sm in rows:
        err = abs(sm - th) / th * 100.0
        print(f"{label:<22} | Theory: {th:8.4f} | Sim: {sm:8.4f} | Error: {err:5.2f}%")
    print(
        f"Little's Law check     | Lq = {littles_lhs:.4f} vs lambda*Wq = {littles_rhs:.4f}"
    )


if __name__ == "__main__":
    run_validation(lam=4.0, mu=5.0, c=1)
    print()
    run_validation(lam=7.0, mu=3.0, c=3)
