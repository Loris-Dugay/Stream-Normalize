import logging
from collections import defaultdict
from typing import Any


class MetricsTracker:
    """
    Minimal metrics helper to keep structured counters and aggregates.
    """

    def __init__(self, log: logging.Logger):
        self._log = log
        self._latencies: dict[str, dict[str, float | int]] = defaultdict(
            lambda: {"count": 0, "total_ms": 0.0, "max_ms": 0.0}
        )
        self._error_counts: dict[str, int] = defaultdict(int)
        self._batch_sizes: dict[str, list[int]] = defaultdict(list)

    def record_latency(self, producer_key: str, latency_ms: float) -> None:
        stats = self._latencies[producer_key]
        stats["count"] += 1
        stats["total_ms"] += latency_ms
        stats["max_ms"] = max(stats["max_ms"], latency_ms)
        self._log.debug(
            "metrics.produce_latency",
            extra={
                "metric": "produce_latency",
                "producer": producer_key,
                "latency_ms": round(latency_ms, 3),
                "avg_ms": round(stats["total_ms"] / stats["count"], 3),
                "max_ms": round(stats["max_ms"], 3),
            },
        )

    def record_batch(self, producer_key: str, size: int, symbol: str) -> None:
        self._batch_sizes[producer_key].append(size)
        self._log.info(
            "metrics.batch_flush",
            extra={
                "metric": "batch_flush",
                "producer": producer_key,
                "symbol": symbol,
                "batch_size": size,
                "total_batches": len(self._batch_sizes[producer_key]),
            },
        )

    def record_error(self, error_type: str, **details: Any) -> None:
        self._error_counts[error_type] += 1
        self._log.warning(
            "metrics.error",
            extra={
                "metric": "error",
                "error_type": error_type,
                "count": self._error_counts[error_type],
                **details,
            },
        )
