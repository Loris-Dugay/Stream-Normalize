import logging
from collections import defaultdict
from time import time
from typing import Any, Dict


class PeriodicMetricsLogger:
    """
    Lightweight metrics aggregator that periodically logs counters and observations
    as structured JSON via the provided logger.
    """

    def __init__(self, name: str, logger: logging.Logger, interval_s: float = 15.0):
        self._name = name
        self._logger = logger
        self._interval_s = interval_s
        self._last_report = time()
        self._counters: Dict[str, int] = defaultdict(int)
        self._observations: Dict[str, Dict[str, float]] = defaultdict(
            lambda: {"count": 0, "total": 0.0, "max": 0.0}
        )

    def increment(self, name: str, amount: int = 1) -> None:
        self._counters[name] += amount

    def observe(self, name: str, value: float) -> None:
        stats = self._observations[name]
        stats["count"] += 1
        stats["total"] += float(value)
        stats["max"] = max(stats["max"], float(value))

    def _serialize_observations(self) -> Dict[str, Dict[str, float]]:
        observations: Dict[str, Dict[str, float]] = {}
        for key, stats in self._observations.items():
            avg = stats["total"] / stats["count"] if stats["count"] else 0.0
            observations[key] = {
                "count": int(stats["count"]),
                "avg": round(avg, 3),
                "max": round(stats["max"], 3),
            }
        return observations

    def report_if_needed(self) -> None:
        now = time()
        if now - self._last_report < self._interval_s:
            return

        observations = self._serialize_observations()
        self._logger.info(
            "metrics.report",
            extra={
                "metrics_name": self._name,
                "counters": dict(self._counters),
                "observations": observations,
                "interval_s": round(now - self._last_report, 2),
            },
        )

        self._counters.clear()
        self._observations.clear()
        self._last_report = now

    def flush(self) -> None:
        """Force a metrics report regardless of the interval."""
        self._last_report = 0
        self.report_if_needed()
