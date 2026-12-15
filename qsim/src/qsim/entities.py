"""Simulation entities flowing through queueing networks."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(slots=True)
class Entity:
    """Single job/request moving across queueing network nodes."""

    id: int
    created_at: float
    priority: int = 0
    total_wait: float = 0.0
    total_service: float = 0.0
    completed_at: float | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    _queue_entered_at: float | None = None

    @property
    def system_time(self) -> float | None:
        """Total sojourn time from creation to sink completion."""
        if self.completed_at is None:
            return None
        return self.completed_at - self.created_at
