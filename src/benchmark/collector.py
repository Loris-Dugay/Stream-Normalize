"""
Lightweight latency collector that tracks per-stage timing across the pipeline.

Each stage (redis_read, redis_write, kafka_consumer, db_write, end_to_end)
accumulates min / max / avg / p50 / p99 / count over a configurable window.
"""

import logging
import threading
from collections import defaultdict
from dataclasses import dataclass, field
from time import perf_counter, time
from typing import Dict, List

logger = logging.getLogger(__name__)


@dataclass
class LatencyStats:
    """Immutable snapshot of latency statistics for one stage."""

    stage: str
    count: int
    min_ms: float
    max_ms: float
    avg_ms: float
    p50_ms: float
    p99_ms: float
    samples_per_sec: float
    window_s: float


class _StageAccumulator:
    """Thread-safe accumulator for a single pipeline stage."""

    __slots__ = ("_samples", "_lock")

    def __init__(self) -> None:
        self._samples: List[float] = []
        self._lock = threading.Lock()

    def record(self, latency_ms: float) -> None:
        with self._lock:
            self._samples.append(latency_ms)

    def snapshot_and_reset(self, stage: str, window_s: float) -> LatencyStats | None:
        with self._lock:
            if not self._samples:
                return None
            samples = sorted(self._samples)
            self._samples.clear()

        count = len(samples)
        avg = sum(samples) / count
        p50_idx = max(0, int(count * 0.50) - 1)
        p99_idx = max(0, int(count * 0.99) - 1)

        return LatencyStats(
            stage=stage,
            count=count,
            min_ms=samples[0],
            max_ms=samples[-1],
            avg_ms=round(avg, 3),
            p50_ms=samples[p50_idx],
            p99_ms=samples[p99_idx],
            samples_per_sec=round(count / window_s, 2) if window_s > 0 else 0,
            window_s=round(window_s, 2),
        )


class BenchmarkCollector:
    """
    Central collector for pipeline latency measurements.

    Usage::

        bench = BenchmarkCollector()

        # Record a single measurement
        bench.record("redis_read", latency_ms=0.42)

        # Context-manager style
        with bench.measure("kafka_consumer"):
            msg = consumer.poll(1)
            process(msg)

        # Periodic snapshot (returns list[LatencyStats] and resets counters)
        for stats in bench.snapshot():
            print(stats)
    """

    # Well-known stage names used across the pipeline
    REDIS_READ = "redis_read"
    REDIS_WRITE = "redis_write"
    KAFKA_CONSUMER_POLL = "kafka_consumer_poll"
    KAFKA_CONSUMER_PROCESS = "kafka_consumer_process"
    DB_WRITE = "db_write"
    DB_BATCH_FLUSH = "db_batch_flush"
    END_TO_END = "end_to_end"

    def __init__(self) -> None:
        self._stages: Dict[str, _StageAccumulator] = defaultdict(_StageAccumulator)
        self._last_snapshot = time()

    def record(self, stage: str, latency_ms: float) -> None:
        """Record a latency sample (milliseconds) for the given stage."""
        self._stages[stage].record(latency_ms)

    def measure(self, stage: str) -> "_MeasureContext":
        """Return a context manager that times the enclosed block."""
        return _MeasureContext(self, stage)

    def snapshot(self) -> List[LatencyStats]:
        """Take a snapshot of all stages, reset counters, return stats list."""
        now = time()
        window = now - self._last_snapshot
        self._last_snapshot = now

        results = []
        for stage_name, acc in list(self._stages.items()):
            stats = acc.snapshot_and_reset(stage_name, window)
            if stats is not None:
                results.append(stats)
        return results


class _MeasureContext:
    """Context manager returned by ``BenchmarkCollector.measure``."""

    __slots__ = ("_collector", "_stage", "_start")

    def __init__(self, collector: BenchmarkCollector, stage: str) -> None:
        self._collector = collector
        self._stage = stage
        self._start = 0.0

    def __enter__(self) -> "_MeasureContext":
        self._start = perf_counter()
        return self

    def __exit__(self, *_exc) -> None:
        elapsed_ms = (perf_counter() - self._start) * 1000
        self._collector.record(self._stage, elapsed_ms)
