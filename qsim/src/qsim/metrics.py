"""Metrics recording, analytical Erlang-C validation, and optional plotting."""

from __future__ import annotations

import csv
import math
from collections import defaultdict
from pathlib import Path
from typing import Any

from .core import Environment


def analytical_mmc(lam: float, mu: float, c: int = 1) -> dict[str, float]:
    """Compute exact steady-state metrics for an M/M/c queue using Erlang-C."""
    if isinstance(c, bool) or not isinstance(c, int) or c < 1:
        raise ValueError(f"Number of channels c must be a positive integer, got {c}")
    if lam <= 0.0 or mu <= 0.0:
        raise ValueError("Arrival rate (lam) and service rate (mu) must be positive")

    a = lam / mu
    rho = lam / (c * mu)
    if rho >= 1.0:
        raise ValueError(f"System is unstable: rho = {rho:.4f} >= 1.0")

    sum_terms = sum((a**n) / math.factorial(n) for n in range(c))
    tail = (a**c) / (math.factorial(c) * (1.0 - rho))
    p0 = 1.0 / (sum_terms + tail)
    p_wait = tail * p0
    lq = p_wait * rho / (1.0 - rho)
    wq = lq / lam
    w = wq + 1.0 / mu
    l_total = lam * w
    return {
        "rho": rho,
        "P0": p0,
        "P_wait": p_wait,
        "Lq": lq,
        "L": l_total,
        "Wq": wq,
        "W": w,
    }


class MetricsRecorder:
    """Observer utility subscribing to Environment hooks to log queue traces and counts."""

    def __init__(self, env: Environment) -> None:
        self.env = env
        self.queue_traces: dict[str, list[tuple[float, int]]] = defaultdict(list)
        self.event_counts: dict[str, int] = defaultdict(int)
        self.dropped_entities: list[tuple[float, str, int]] = []

        @env.on_event("enqueue")
        def _on_enqueue(time: float, node: Any, entity: Any, length: int) -> None:
            self.event_counts["enqueue"] += 1
            self.queue_traces[node.name].append((time, length))

        @env.on_event("dequeue")
        def _on_dequeue(time: float, node: Any, entity: Any, length: int) -> None:
            self.event_counts["dequeue"] += 1
            self.queue_traces[node.name].append((time, length))

        @env.on_event("drop")
        def _on_drop(time: float, node: Any, entity: Any) -> None:
            self.event_counts["drop"] += 1
            self.dropped_entities.append((time, node.name, entity.id))

        @env.on_event("service_complete")
        def _on_complete(time: float, node: Any, entity: Any) -> None:
            self.event_counts["service_complete"] += 1

    def export_queue_trace_csv(self, queue_name: str, path: str | Path) -> Path:
        """Export recorded (time, length) trace for a queue node to CSV."""
        if queue_name not in self.queue_traces:
            raise KeyError(f"No trace recorded for queue {queue_name!r}")
        out_path = Path(path)
        with out_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(["time", "queue_length"])
            writer.writerows(self.queue_traces[queue_name])
        return out_path


def plot_queue_trace(
    trace: list[tuple[float, int]],
    title: str = "Queue Length Over Time",
    save_path: str | Path | None = None,
) -> Any:
    """Plot a step chart of queue length using optional matplotlib dependency."""
    try:
        import matplotlib.pyplot as plt
    except ImportError as exc:
        raise ImportError(
            "matplotlib is required for plotting. Install with: pip install 'qsim[viz]'"
        ) from exc

    if not trace:
        raise ValueError("Cannot plot an empty queue trace")

    times, lengths = zip(*trace)
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.step(times, lengths, where="post", linewidth=1.5)
    ax.set_title(title)
    ax.set_xlabel("Simulation Time")
    ax.set_ylabel("Queue Length")
    ax.grid(True, linestyle="--", alpha=0.5)
    fig.tight_layout()
    if save_path is not None:
        fig.savefig(save_path, dpi=150)
    return fig
