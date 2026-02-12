import logging
from datetime import datetime
from time import perf_counter
from typing import Any, List, Tuple
from zoneinfo import ZoneInfo

from src.benchmark.collector import BenchmarkCollector
from src.tools.db_connector import get_connection

logger = logging.getLogger(__name__)


def _totimestampz(date: int):
    return datetime.fromtimestamp(date / 1000, tz=ZoneInfo("America/New_York"))


class TradeBatchWriter:
    def __init__(
        self,
        batch_size: int = 50,
        flush_interval_s: float = 1.0,
        bench: BenchmarkCollector | None = None,
    ):
        self._batch: List[Tuple[dict[str, Any], dict[str, Any]]] = []
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.insert_failures = 0
        self.last_flush_latency_ms: float | None = None
        self._last_flush = perf_counter()
        self._bench = bench

    def enqueue(self, trade_normalized: dict[str, Any], quote_used: dict[str, Any]):
        self._batch.append((trade_normalized, quote_used))
        self.flush()

    def flush(self, force: bool = False) -> None:
        if not self._batch:
            return
        now = perf_counter()
        if not force and len(self._batch) < self.batch_size:
            if now - self._last_flush < self.flush_interval_s:
                return

        start_time = now
        batch_len = len(self._batch)
        try:
            with get_connection() as conn:
                with conn.cursor() as cur:
                    for trade_normalized, quote_used in self._batch:
                        row_start = perf_counter()
                        self._insert_trade(cur, trade_normalized)
                        self._insert_quote(cur, quote_used)
                        if self._bench:
                            row_ms = (perf_counter() - row_start) * 1000
                            self._bench.record(BenchmarkCollector.DB_WRITE, row_ms)
                conn.commit()
            self.last_flush_latency_ms = (perf_counter() - start_time) * 1000
            if self._bench:
                self._bench.record(
                    BenchmarkCollector.DB_BATCH_FLUSH, self.last_flush_latency_ms
                )
            logger.info(
                "Flushed %s trade rows (%.2f ms)",
                batch_len,
                self.last_flush_latency_ms,
            )
            self._last_flush = perf_counter()
        except Exception as exc:
            self.insert_failures += len(self._batch)
            logger.exception(
                "Failed to flush %s trades/quotes batch: %s", len(self._batch), exc
            )
            # Keep batch for retry on next enqueue.
        else:
            self._batch.clear()

    def _insert_quote(self, cursor, quote_used: dict[str, Any]) -> None:
        cursor.execute(
            """
            INSERT INTO quotes_used (id, time, symbol, bid_price, ask_price, bid_size, ask_size)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                quote_used["id"],
                _totimestampz(quote_used["timestamp"]),
                quote_used["symbol"],
                quote_used["bid_price"],
                quote_used["ask_price"],
                quote_used["bid_size"],
                quote_used["ask_size"],
            ),
        )

    def _insert_trade(self, cursor, trade_normalized: dict[str, Any]) -> None:
        cursor.execute(
            """
            INSERT INTO trades_normalized (id, time, symbol, price, size, mid_price, spread_bps,
            imbalance, microprice, trade_over_microprice, is_stale)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                trade_normalized["id"],
                _totimestampz(trade_normalized["timestamp"]),
                trade_normalized["symbol"],
                trade_normalized["price"],
                trade_normalized["size"],
                trade_normalized["mid_price"],
                trade_normalized["spread_bps"],
                trade_normalized["imbalance"],
                trade_normalized["microprice"],
                trade_normalized["trade_over_microprice"],
                trade_normalized["is_stale"],
            ),
        )
