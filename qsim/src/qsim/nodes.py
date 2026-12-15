"""Queueing network nodes and pipeline mini-DSL via operator overloading."""

from __future__ import annotations

import math
from abc import ABC, abstractmethod
from typing import Callable, Sequence

from .core import Environment
from .distributions import Distribution
from .entities import Entity
from .queues import FIFOQueue, QueueBuffer


class Node(ABC):
    """Base queueing network node supporting pipeline chaining via ``>>``."""

    def __init__(self, env: Environment, name: str = "") -> None:
        if not isinstance(env, Environment):
            raise TypeError(f"'env' must be an Environment, got {type(env).__name__}")
        self.env = env
        self.name = name or self.__class__.__name__
        self.downstream: Node | None = None

    def __rshift__(self, other: Node) -> Node:
        if not isinstance(other, Node):
            raise TypeError(f"Can only connect Node to Node, got {type(other).__name__}")
        self.downstream = other
        return other

    @abstractmethod
    def receive(self, entity: Entity) -> None: ...

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(name={self.name!r})"


class Source(Node):
    """Arrival generator producing entities according to a distribution."""

    def __init__(
        self,
        env: Environment,
        arrival_dist: Distribution,
        max_entities: int | None = None,
        priority_fn: Callable[[], int] | None = None,
        name: str = "Source",
    ) -> None:
        super().__init__(env, name)
        if not isinstance(arrival_dist, Distribution):
            raise TypeError("'arrival_dist' must implement Distribution protocol")
        if max_entities is not None:
            if isinstance(max_entities, bool) or not isinstance(max_entities, int):
                raise TypeError("'max_entities' must be an int or None")
            if max_entities < 0:
                raise ValueError("'max_entities' must be non-negative")
        if priority_fn is not None and not callable(priority_fn):
            raise TypeError("'priority_fn' must be callable or None")

        self.arrival_dist = arrival_dist
        self.max_entities = max_entities
        self.priority_fn = priority_fn
        self.generated: int = 0
        self._schedule_next()

    def _schedule_next(self) -> None:
        if self.max_entities is not None and self.generated >= self.max_entities:
            return
        delay = self.arrival_dist.sample(self.env.rng)
        self.env.schedule(delay, self._generate, name=f"{self.name}.arrive")

    def _generate(self) -> None:
        self.generated += 1
        priority = self.priority_fn() if self.priority_fn else 0
        entity = Entity(id=self.generated, created_at=self.env.now, priority=priority)
        self._schedule_next()
        if self.downstream is not None:
            self.downstream.receive(entity)

    def receive(self, entity: Entity) -> None:
        raise RuntimeError("Source cannot receive incoming entities")


class QueueNode(Node):
    """Buffering node with exact time-averaged queue length accounting."""

    def __init__(
        self,
        env: Environment,
        buffer: QueueBuffer | None = None,
        name: str = "Queue",
    ) -> None:
        super().__init__(env, name)
        if buffer is not None and not isinstance(buffer, QueueBuffer):
            raise TypeError("'buffer' must implement QueueBuffer protocol")
        self.buffer: QueueBuffer = buffer if buffer is not None else FIFOQueue()
        self.dropped: int = 0
        self.enqueued: int = 0
        self.max_length: int = 0
        self._area: float = 0.0
        self._last_change: float = env.now

    def __rshift__(self, other: Node) -> Node:
        super().__rshift__(other)
        if isinstance(other, Server):
            other.attach_queue(self)
        return other

    def _update_area(self) -> None:
        self._area += len(self.buffer) * (self.env.now - self._last_change)
        self._last_change = self.env.now

    def receive(self, entity: Entity) -> None:
        # Bypass buffer when downstream server is idle and buffer is empty.
        if (
            isinstance(self.downstream, Server)
            and self.downstream.has_free_channel()
            and len(self.buffer) == 0
        ):
            self.downstream.receive(entity)
            return

        self._update_area()
        if self.buffer.push(entity):
            entity._queue_entered_at = self.env.now
            self.enqueued += 1
            current_len = len(self.buffer)
            if current_len > self.max_length:
                self.max_length = current_len
            self.env.emit("enqueue", node=self, entity=entity, length=current_len)
        else:
            self.dropped += 1
            self.env.emit("drop", node=self, entity=entity)

    def pop_next(self) -> Entity | None:
        if len(self.buffer) == 0:
            return None
        self._update_area()
        entity = self.buffer.pop()
        if entity is not None and entity._queue_entered_at is not None:
            entity.total_wait += self.env.now - entity._queue_entered_at
            entity._queue_entered_at = None
        self.env.emit("dequeue", node=self, entity=entity, length=len(self.buffer))
        return entity

    @property
    def avg_length(self) -> float:
        """Time-integrated average queue length over [0, env.now]."""
        if self.env.now <= 0.0:
            return 0.0
        total_area = self._area + len(self.buffer) * (self.env.now - self._last_change)
        return total_area / self.env.now

    def __len__(self) -> int:
        return len(self.buffer)


class Server(Node):
    """Multi-channel service node supporting 1 or c parallel channels."""

    def __init__(
        self,
        env: Environment,
        service_dist: Distribution,
        channels: int = 1,
        name: str = "Server",
    ) -> None:
        super().__init__(env, name)
        if not isinstance(service_dist, Distribution):
            raise TypeError("'service_dist' must implement Distribution protocol")
        if isinstance(channels, bool) or not isinstance(channels, int):
            raise TypeError(f"'channels' must be an int, got {type(channels).__name__}")
        if channels < 1:
            raise ValueError(f"Server must have at least 1 channel, got {channels}")

        self.service_dist = service_dist
        self.channels = channels
        self.busy_channels: int = 0
        self.served: int = 0
        self.dropped: int = 0
        self._upstream_queues: list[QueueNode] = []
        self._busy_area: float = 0.0
        self._last_change: float = env.now

    def attach_queue(self, queue: QueueNode) -> None:
        if not isinstance(queue, QueueNode):
            raise TypeError("'queue' must be a QueueNode")
        if queue not in self._upstream_queues:
            self._upstream_queues.append(queue)

    def has_free_channel(self) -> bool:
        return self.busy_channels < self.channels

    def _update_busy_area(self) -> None:
        self._busy_area += self.busy_channels * (self.env.now - self._last_change)
        self._last_change = self.env.now

    def receive(self, entity: Entity) -> None:
        if not self.has_free_channel():
            # Loss system behavior when server is fed directly without a QueueNode.
            self.dropped += 1
            self.env.emit("drop", node=self, entity=entity)
            return

        self._update_busy_area()
        self.busy_channels += 1
        service_time = self.service_dist.sample(self.env.rng)
        self.env.emit("service_start", node=self, entity=entity, service_time=service_time)
        self.env.schedule(
            service_time,
            lambda e=entity, st=service_time: self._finish(e, st),
            name=f"{self.name}.done",
        )

    def _finish(self, entity: Entity, service_time: float) -> None:
        self._update_busy_area()
        self.busy_channels -= 1
        self.served += 1
        entity.total_service += service_time
        self.env.emit("service_complete", node=self, entity=entity)

        if self.downstream is not None:
            self.downstream.receive(entity)

        # Pull next waiting entity from attached upstream queues.
        for q in self._upstream_queues:
            next_entity = q.pop_next()
            if next_entity is not None:
                self.receive(next_entity)
                break

    @property
    def utilization(self) -> float:
        """Time-averaged fraction of busy server channels in [0, 1]."""
        if self.env.now <= 0.0:
            return 0.0
        area = self._busy_area + self.busy_channels * (self.env.now - self._last_change)
        return area / (self.env.now * self.channels)


class Router(Node):
    """Branching node routing entities probabilistically or via custom policy."""

    def __init__(
        self,
        env: Environment,
        routes: Sequence[tuple[float, Node]] | None = None,
        policy: Callable[[Entity], Node] | None = None,
        name: str = "Router",
    ) -> None:
        super().__init__(env, name)
        if (routes is None and policy is None) or (routes is not None and policy is not None):
            raise ValueError("Provide exactly one of 'routes' or 'policy'")

        self.routes: list[tuple[float, Node]] = []
        self.policy = policy

        if routes is not None:
            if not routes:
                raise ValueError("'routes' cannot be empty")
            total_prob = 0.0
            for prob, node in routes:
                if isinstance(prob, bool) or not isinstance(prob, (int, float)):
                    raise TypeError("Route probabilities must be real numbers")
                if prob < 0.0 or prob > 1.0 or math.isnan(prob):
                    raise ValueError(f"Route probability out of [0, 1]: {prob}")
                if not isinstance(node, Node):
                    raise TypeError("Route targets must be Node instances")
                total_prob += float(prob)
                self.routes.append((float(prob), node))
            if not math.isclose(total_prob, 1.0, abs_tol=1e-6):
                raise ValueError(f"Route probabilities must sum to 1.0, got {total_prob:.6f}")

        if policy is not None and not callable(policy):
            raise TypeError("'policy' must be callable")

    def receive(self, entity: Entity) -> None:
        if self.policy is not None:
            target = self.policy(entity)
            target.receive(entity)
            return

        r = self.env.rng.random()
        cumulative = 0.0
        for prob, node in self.routes:
            cumulative += prob
            if r <= cumulative:
                node.receive(entity)
                return
        self.routes[-1][1].receive(entity)


class Sink(Node):
    """Terminal node collecting completed entities and aggregate statistics."""

    def __init__(self, env: Environment, name: str = "Sink") -> None:
        super().__init__(env, name)
        self.completed: list[Entity] = []

    def receive(self, entity: Entity) -> None:
        entity.completed_at = self.env.now
        self.completed.append(entity)

    def summary(self) -> dict[str, float]:
        """Compute throughput, wait, service, and total sojourn metrics."""
        n = len(self.completed)
        if n == 0:
            return {
                "count": 0,
                "avg_wait": 0.0,
                "avg_service": 0.0,
                "avg_system_time": 0.0,
                "throughput": 0.0,
            }
        avg_wait = sum(e.total_wait for e in self.completed) / n
        avg_service = sum(e.total_service for e in self.completed) / n
        avg_sys = sum(e.system_time or 0.0 for e in self.completed) / n
        throughput = n / self.env.now if self.env.now > 0.0 else 0.0
        return {
            "count": n,
            "avg_wait": avg_wait,
            "avg_service": avg_service,
            "avg_system_time": avg_sys,
            "throughput": throughput,
        }
