"""Stochastic distributions and structural protocol for random sampling."""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from typing import Any, Callable, Protocol, runtime_checkable


def _ensure_finite_float(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name!r} must be a real number, got {type(value).__name__}")
    val = float(value)
    if math.isnan(val) or math.isinf(val):
        raise ValueError(f"{name!r} must be finite, got {value}")
    return val


@runtime_checkable
class Distribution(Protocol):
    """Structural interface for inter-arrival and service time distributions."""

    def sample(self, rng: random.Random) -> float: ...


@dataclass(frozen=True, slots=True)
class Exponential:
    """Exponential distribution with rate parameter lambda > 0."""

    rate: float

    def __post_init__(self) -> None:
        val = _ensure_finite_float(self.rate, "rate")
        if val <= 0.0:
            raise ValueError(f"Exponential rate must be positive, got {val}")

    def sample(self, rng: random.Random) -> float:
        return rng.expovariate(self.rate)


@dataclass(frozen=True, slots=True)
class Uniform:
    """Continuous uniform distribution on [low, high] with 0 <= low <= high."""

    low: float
    high: float

    def __post_init__(self) -> None:
        low_val = _ensure_finite_float(self.low, "low")
        high_val = _ensure_finite_float(self.high, "high")
        if low_val < 0.0 or high_val < low_val:
            raise ValueError(f"Invalid Uniform bounds: [{low_val}, {high_val}]")

    def sample(self, rng: random.Random) -> float:
        return rng.uniform(self.low, self.high)


@dataclass(frozen=True, slots=True)
class Normal:
    """Non-negative truncated Gaussian distribution (clamped at 0.0)."""

    mean: float
    std: float

    def __post_init__(self) -> None:
        _ensure_finite_float(self.mean, "mean")
        std_val = _ensure_finite_float(self.std, "std")
        if std_val < 0.0:
            raise ValueError(f"Standard deviation must be non-negative, got {std_val}")

    def sample(self, rng: random.Random) -> float:
        return max(0.0, rng.gauss(self.mean, self.std))


@dataclass(frozen=True, slots=True)
class Deterministic:
    """Constant delay distribution (used for D/D/c and unit tests)."""

    value: float

    def __post_init__(self) -> None:
        val = _ensure_finite_float(self.value, "value")
        if val < 0.0:
            raise ValueError(f"Deterministic value must be non-negative, got {val}")

    def sample(self, rng: random.Random) -> float:
        return float(self.value)


class CustomDistribution:
    """Adapter wrapping a user-supplied callable(rng) -> float."""

    def __init__(self, fn: Callable[[random.Random], float]) -> None:
        if not callable(fn):
            raise TypeError("CustomDistribution requires a callable taking rng")
        self._fn = fn

    def sample(self, rng: random.Random) -> float:
        val = _ensure_finite_float(self._fn(rng), "sample")
        if val < 0.0:
            raise ValueError(f"Distribution returned negative delay: {val}")
        return val
