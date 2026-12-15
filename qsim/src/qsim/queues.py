"""Queueing disciplines implemented via the Strategy pattern (Protocol)."""

from __future__ import annotations

import heapq
from collections import deque
from typing import Any, Protocol, runtime_checkable

from .entities import Entity


def _validate_capacity(capacity: Any) -> int | None:
    if capacity is None:
        return None
    if isinstance(capacity, bool) or not isinstance(capacity, int):
        raise TypeError(f"'capacity' must be int or None, got {type(capacity).__name__}")
    if capacity < 0:
        raise ValueError(f"'capacity' must be non-negative, got {capacity}")
    return capacity


@runtime_checkable
class QueueBuffer(Protocol):
    """Strategy interface for queue storage disciplines."""

    capacity: int | None

    def push(self, entity: Entity) -> bool: ...
    def pop(self) -> Entity | None: ...
    def __len__(self) -> int: ...


class FIFOQueue:
    """First-In, First-Out queue buffer."""

    def __init__(self, capacity: int | None = None) -> None:
        self.capacity = _validate_capacity(capacity)
        self._items: deque[Entity] = deque()

    def push(self, entity: Entity) -> bool:
        if self.capacity is not None and len(self._items) >= self.capacity:
            return False
        self._items.append(entity)
        return True

    def pop(self) -> Entity | None:
        return self._items.popleft() if self._items else None

    def __len__(self) -> int:
        return len(self._items)


class LIFOQueue:
    """Last-In, First-Out (stack) queue buffer."""

    def __init__(self, capacity: int | None = None) -> None:
        self.capacity = _validate_capacity(capacity)
        self._items: list[Entity] = []

    def push(self, entity: Entity) -> bool:
        if self.capacity is not None and len(self._items) >= self.capacity:
            return False
        self._items.append(entity)
        return True

    def pop(self) -> Entity | None:
        return self._items.pop() if self._items else None

    def __len__(self) -> int:
        return len(self._items)


class PriorityQueue:
    """Priority queue buffer where lower entity.priority is served first (FIFO ties)."""

    def __init__(self, capacity: int | None = None) -> None:
        self.capacity = _validate_capacity(capacity)
        self._items: list[tuple[int, int, Entity]] = []
        self._seq: int = 0

    def push(self, entity: Entity) -> bool:
        if self.capacity is not None and len(self._items) >= self.capacity:
            return False
        self._seq += 1
        heapq.heappush(self._items, (entity.priority, self._seq, entity))
        return True

    def pop(self) -> Entity | None:
        if not self._items:
            return None
        return heapq.heappop(self._items)[2]

    def __len__(self) -> int:
        return len(self._items)
