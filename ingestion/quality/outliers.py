from __future__ import annotations

import json
import math
import threading
from collections import deque
from typing import TYPE_CHECKING

from ingestion.domain.contracts import QualityViolation

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent

_NUMERIC_KEYS = (
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "bid",
    "ask",
    "price",
)
_MIN_SAMPLES = 30  # minimum observations before z-score is reliable


class _RunningStats:
    """Welford online algorithm for running mean and variance."""

    def __init__(self, window: int = 500) -> None:
        self._window = window
        self._values: deque[float] = deque(maxlen=window)
        self._n = 0
        self._mean = 0.0
        self._m2 = 0.0  # sum of squared deviations

    def update(self, x: float) -> None:
        if len(self._values) == self._window:
            # Remove oldest observation from stats (approximate — re-compute from window)
            self._values.append(x)
            self._n = len(self._values)
            self._mean = sum(self._values) / self._n
            self._m2 = sum((v - self._mean) ** 2 for v in self._values)
        else:
            self._values.append(x)
            self._n += 1
            delta = x - self._mean
            self._mean += delta / self._n
            delta2 = x - self._mean
            self._m2 += delta * delta2

    @property
    def count(self) -> int:
        return self._n

    @property
    def stddev(self) -> float:
        if self._n < 2:
            return 0.0
        return math.sqrt(self._m2 / (self._n - 1))

    @property
    def mean(self) -> float:
        return self._mean

    def z_score(self, x: float) -> float:
        std = self.stddev
        if std == 0.0:
            return 0.0
        return abs(x - self._mean) / std


class OutlierRule:
    """Z-score outlier detector on numeric payload fields.

    Tracks running mean and standard deviation per (source, dataset, symbol, field).
    Flags values exceeding ``sigma`` standard deviations as warnings.

    Requires at least ``_MIN_SAMPLES`` observations before flagging to avoid
    false positives during warm-up.
    """

    def __init__(self, sigma: float = 4.0, window: int = 500) -> None:
        self._sigma = sigma
        self._window = window
        self._stats: dict[tuple[str, str, str, str], _RunningStats] = {}
        self._lock = threading.Lock()

    async def check(self, event: RawEvent) -> list[QualityViolation]:
        try:
            payload = json.loads(event.payload)
        except (json.JSONDecodeError, ValueError):
            return []

        if not isinstance(payload, dict):
            return []

        violations: list[QualityViolation] = []

        for field in _NUMERIC_KEYS:
            raw_value = payload.get(field)
            if raw_value is None:
                continue
            try:
                value = float(raw_value)
            except (TypeError, ValueError):
                continue

            key = (event.source, event.dataset, event.symbol, field)
            with self._lock:
                stats = self._stats.get(key)
                if stats is None:
                    stats = _RunningStats(window=self._window)
                    self._stats[key] = stats

                stats.update(value)

                if stats.count < _MIN_SAMPLES:
                    continue

                z = stats.z_score(value)

            if z > self._sigma:
                violations.append(
                    QualityViolation(
                        rule="outlier",
                        severity="warning",
                        message=(
                            f"Outlier in {event.source}/{event.dataset}/{event.symbol}.{field}: "
                            f"value={value:.4g}, z={z:.2f} (threshold={self._sigma})"
                        ),
                        field=field,
                    )
                )

        return violations
