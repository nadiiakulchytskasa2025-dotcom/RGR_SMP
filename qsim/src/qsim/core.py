"""Core discrete-event simulation engine built on a binary heap."""

from __future__ import annotations

import heapq
import math
import random
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable


def _validate_number(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name!r} must be a real number, got {type(value).__name__}")
    val = float(value)
    if math.isnan(val) or math.isinf(val):
        raise ValueError(f"{name!r} must be finite, got {value}")
    return val


@dataclass(order=True, slots=True)
class Event:
    """Discrete simulation event ordered by timestamp and insertion sequence."""

    time: float
    seq: int
    callback: Callable[[], None] = field(compare=False)
    name: str = field(default="", compare=False)


class Environment:
    """Discrete-event simulation engine with virtual clock and event hooks."""

    def __init__(self, seed: int | None = None) -> None:
        if seed is not None and (isinstance(seed, bool) or not isinstance(seed, int)):
            raise TypeError(f"'seed' must be an int or None, got {type(seed).__name__}")
        self.now: float = 0.0
        self.rng: random.Random = random.Random(seed)
        self._queue: list[Event] = []
        self._seq: int = 0
        self._events_processed: int = 0
        self._hooks: dict[str, list[Callable[..., None]]] = defaultdict(list)

    @property
    def events_processed(self) -> int:
        """Total number of executed events."""
        return self._events_processed

    @property
    def pending_events(self) -> int:
        """Number of scheduled events waiting in the priority queue."""
        return len(self._queue)

    def schedule(
        self,
        delay: float,
        callback: Callable[[], None],
        name: str = "",
    ) -> Event:
        """Schedule a callback to run after ``delay`` units of simulation time."""
        delay_val = _validate_number(delay, "delay")
        if delay_val < 0.0:
            raise ValueError(f"'delay' must be non-negative, got {delay_val}")
        if not callable(callback):
            raise TypeError("'callback' must be callable")

        self._seq += 1
        event = Event(self.now + delay_val, self._seq, callback, name)
        heapq.heappush(self._queue, event)
        return event

    def on_event(self, event_type: str) -> Callable[[Callable[..., None]], Callable[..., None]]:
        """Decorator to register a listener for named simulation hooks."""
        if not isinstance(event_type, str) or not event_type:
            raise ValueError("'event_type' must be a non-empty string")

        def decorator(fn: Callable[..., None]) -> Callable[..., None]:
            if not callable(fn):
                raise TypeError("Event handler must be callable")
            self._hooks[event_type].append(fn)
            return fn

        return decorator

    def emit(self, event_type: str, **payload: Any) -> None:
        """Notify all listeners subscribed to ``event_type``."""
        for handler in self._hooks.get(event_type, ()):
            handler(self.now, **payload)

    def step(self) -> bool:
        """Execute the single next scheduled event. Return False if queue is empty."""
        if not self._queue:
            return False
        event = heapq.heappop(self._queue)
        self.now = event.time
        self._events_processed += 1
        event.callback()
        return True

    def run(self, until: float) -> None:
        """Advance the simulation clock up to ``until`` executing due events."""
        until_val = _validate_number(until, "until")
        if until_val < self.now:
            raise ValueError(
                f"'until' ({until_val}) must be >= current simulation time ({self.now})"
            )
        while self._queue and self._queue[0].time <= until_val:
            event = heapq.heappop(self._queue)
            self.now = event.time
            self._events_processed += 1
            event.callback()
        self.now = until_val
