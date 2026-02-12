"""
Periodic benchmark reporter that logs stats to console and persists to TimescaleDB.

Runs on a background daemon thread so it never blocks the main pipeline.
"""

import logging
import threading
from datetime import datetime, timezone
from time import time
from typing import List

from src.benchmark.collector import BenchmarkCollector, LatencyStats

logger = logging.getLogger(__name__)


class BenchmarkReporter:
    """
    Reads snapshots from a ``BenchmarkCollector`` on a timer and:
      1. Logs them as structured JSON via the standard logger.
      2. Optionally inserts rows into ``benchmark_latencies`` in TimescaleDB.
    """

    def __init__(
        self,
        collector: BenchmarkCollector,
        interval_s: float = 30.0,
        persist_to_db: bool = True,
        log_to_console: bool = True,
    ) -> None:
        self._collector = collector
        self._interval_s = interval_s
        self._persist_to_db = persist_to_db
        self._log_to_console = log_to_console
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._loop, name="benchmark-reporter", daemon=True
        )
        self._thread.start()
        logger.info(
            "Benchmark reporter started (interval=%.1fs, db=%s)",
            self._interval_s,
            self._persist_to_db,
        )

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)
        self._report()
        logger.info("Benchmark reporter stopped")

    def _loop(self) -> None:
        while not self._stop.wait(self._interval_s):
            try:
                self._report()
            except Exception:
                logger.exception("Benchmark reporter error")

    def _report(self) -> None:
        snapshots = self._collector.snapshot()
        if not snapshots:
            return

        if self._log_to_console:
            self._log_snapshots(snapshots)

        if self._persist_to_db:
            self._persist_snapshots(snapshots)

    @staticmethod
    def _log_snapshots(snapshots: List[LatencyStats]) -> None:
        for s in snapshots:
            logger.info(
                "benchmark.%s",
                s.stage,
                extra={
                    "benchmark_stage": s.stage,
                    "count": s.count,
                    "min_ms": s.min_ms,
                    "max_ms": s.max_ms,
                    "avg_ms": s.avg_ms,
                    "p50_ms": s.p50_ms,
                    "p99_ms": s.p99_ms,
                    "throughput": s.samples_per_sec,
                    "window_s": s.window_s,
                },
            )

    @staticmethod
    def _persist_snapshots(snapshots: List[LatencyStats]) -> None:
        try:
            from src.tools.db_connector import get_connection
        except Exception:
            logger.warning("Cannot import db_connector; skipping DB persistence")
            return

        now = datetime.now(timezone.utc)
        rows = [
            (
                now,
                s.stage,
                s.count,
                round(s.min_ms, 4),
                round(s.max_ms, 4),
                round(s.avg_ms, 4),
                round(s.p50_ms, 4),
                round(s.p99_ms, 4),
                s.samples_per_sec,
                round(s.window_s, 2),
            )
            for s in snapshots
        ]

        try:
            with get_connection() as conn:
                with conn.cursor() as cur:
                    cur.executemany(
                        """
                        INSERT INTO benchmark_latencies
                            (time, stage, sample_count, min_ms, max_ms, avg_ms,
                             p50_ms, p99_ms, throughput, window_s)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        rows,
                    )
                conn.commit()
        except Exception:
            logger.exception("Failed to persist benchmark snapshots to DB")
