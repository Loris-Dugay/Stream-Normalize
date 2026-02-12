import json
import logging
import signal
import time
import uuid
from datetime import datetime
from pathlib import Path
from threading import Event
from time import perf_counter
from typing import Any

from confluent_kafka.schema_registry import SchemaRegistryClient

from src.benchmark.collector import BenchmarkCollector
from src.benchmark.reporter import BenchmarkReporter
from src.consumer.common import PROJECT_ROOT, register_schema_subject
from src.producer.config import ProducerConfig
from src.producer.kafka_helpers import build_kafka_producer
from src.tools.db_connector import connect
from src.tools.metrics import PeriodicMetricsLogger

from .batch_writer import TradeBatchWriter
from .config import TradeConsumerConfig, build_redis
from .kafka import build_kafka_consumer

logger = logging.getLogger(__name__)

SCHEMA_FILE = PROJECT_ROOT / "src/schemas/trades.avsc"
NORMALIZED_SCHEMA = PROJECT_ROOT / "src/schemas/trade_normalize.avsc"
SCHEMA_SUBJECT_TRADES = "trades_v1"
SCHEMA_SUBJECT_NORMALIZED = "trades_normalized_v1"


class AlpacaTradesConsumer:
    def __init__(
        self,
        config: TradeConsumerConfig,
        schema_path: Path = SCHEMA_FILE,
        normalized_schema: Path = NORMALIZED_SCHEMA,
    ):
        self._config = config
        schema_registry = SchemaRegistryClient({"url": config.schema_registry_url})
        register_schema_subject(schema_registry, SCHEMA_SUBJECT_TRADES, schema_path)
        register_schema_subject(
            schema_registry, SCHEMA_SUBJECT_NORMALIZED, normalized_schema
        )
        self._consumer = build_kafka_consumer(config, schema_path)
        self._normalized_trade = build_kafka_producer(
            ProducerConfig.from_env(), normalized_schema
        )
        self._cache = build_redis(config)
        self._pool = connect()
        self._bench = BenchmarkCollector()
        self._db_writer = TradeBatchWriter(
            batch_size=config.db_batch_size,
            flush_interval_s=config.db_flush_interval_s,
            bench=self._bench,
        )
        self._stop_event = Event()
        self._metrics = PeriodicMetricsLogger("trades_consumer", logger, interval_s=15)
        self._bench_reporter = BenchmarkReporter(
            self._bench, interval_s=30, persist_to_db=True
        )

    def _consume(self, topics: list[str]):
        consumer = self._consumer
        consumer.subscribe(topics)
        return consumer

    @staticmethod
    def _ack(err, msg) -> None:
        """
        Print error message or log info.
        """
        if err:
            logger.error(
                "Kafka delivery failed",
                extra={
                    "topic": msg.topic() if msg else None,
                    "partition": msg.partition() if msg else None,
                    "offset": msg.offset() if msg else None,
                    "error": str(err),
                },
            )
            return
        logger.debug(
            "Delivered message",
            extra={
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "key": msg.key(),
            },
        )

    def _get_last_quote(self, symbol: str):
        with self._bench.measure(BenchmarkCollector.REDIS_READ):
            raw_quote = self._cache.hgetall(f"last:{symbol}")

        required_fields = {
            "type",
            "symbol",
            "bid_price",
            "ask_price",
            "bid_size",
            "ask_size",
            "timestamp",
            "conditions",
            "bid_exchange",
            "ask_exchange",
            "tape",
        }

        missing_fields = required_fields.difference(raw_quote)
        if missing_fields:
            logger.warning(
                "Skipping trade for %s: quote cache missing fields: %s",
                symbol,
                ", ".join(sorted(missing_fields)),
            )
            self._metrics.increment("quote_cache_miss")
            return None

        try:
            result = {
                "type": raw_quote["type"],
                "symbol": raw_quote["symbol"],
                "bid_price": float(raw_quote["bid_price"]),
                "ask_price": float(raw_quote["ask_price"]),
                "bid_size": float(raw_quote["bid_size"]),
                "ask_size": float(raw_quote["ask_size"]),
                "timestamp": int(raw_quote["timestamp"]),
                "conditions": json.loads(raw_quote["conditions"]),
                "bid_exchange": raw_quote["bid_exchange"],
                "ask_exchange": raw_quote["ask_exchange"],
                "tape": raw_quote["tape"],
            }
            self._metrics.increment("quote_cache_hit")
            return result
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            logger.warning(
                "Skipping trade for %s: invalid quote cache values (%s)",
                symbol,
                exc,
            )
            self._metrics.increment("quote_cache_miss")
            return None

    def _is_stale(self, symbol: str, quote_ts: float, trade_ts: float) -> bool:
        threshold_seconds = self._config.staleness_threshold_ms / 1000
        quote_age = trade_ts - quote_ts
        is_stale = quote_age > threshold_seconds
        if is_stale:
            logger.info(
                "Quote for %s considered stale (age: %.3fs, threshold: %.3fs)",
                symbol,
                quote_age,
                threshold_seconds,
            )
        return is_stale

    def _compute_mid_price(self, bid_price: float, ask_price: float) -> float:
        return (bid_price + ask_price) / 2

    def _compute_spread(self, bid_price: float, ask_price: float) -> float:
        """Compute the spread in bps"""
        return (
            (ask_price - bid_price)
            / self._compute_mid_price(bid_price, ask_price)
            * 10000
        )

    def _compute_imbalance(self, bid_size: float, ask_size: float) -> float:
        return (bid_size - ask_size) / (bid_size + ask_size)

    def _compute_microprice(
        self, bid_price: float, ask_price: float, bid_size: float, ask_size: float
    ) -> float:
        return (bid_price * ask_size + ask_price * bid_size) / (bid_size + ask_size)

    def _compute_trade_over_microprice(self, price: float, microprice: float) -> float:
        return price - microprice

    def _create_id(self, partition, offset):
        date_str = datetime.now().strftime("%Y%m%d")
        id = f"{date_str}_{partition}_{offset}_{uuid.uuid4()}"
        return id

    def _handle_signal(self, signum, _frame) -> None:
        logger.info("Received signal %s, shutting down trade consumer", signum)
        self._stop_event.set()

    def _commit_offset(self, msg) -> None:
        try:
            self._consumer.commit(message=msg, asynchronous=False)
        except Exception as err:  # pragma: no cover - logging path
            logger.error(
                "Failed to commit offset",
                extra={
                    "topic": msg.topic() if msg else None,
                    "partition": msg.partition() if msg else None,
                    "offset": msg.offset() if msg else None,
                    "error": str(err),
                },
            )
            self._metrics.increment("commit_errors")

    def _centralize_compute(self, trade, last_quote, partition, offset):
        symbol = trade["symbol"]
        price = trade["price"]
        size = trade["size"]
        ts = trade["timestamp"]

        id = self._create_id(partition, offset)

        is_stale = self._is_stale(symbol, last_quote["timestamp"], ts)

        mid_price = self._compute_mid_price(
            last_quote["bid_price"], last_quote["ask_price"]
        )
        spread_bps = self._compute_spread(
            last_quote["bid_price"], last_quote["ask_price"]
        )
        imbalance = self._compute_imbalance(
            last_quote["bid_size"], last_quote["ask_size"]
        )
        microprice = self._compute_microprice(
            last_quote["bid_price"],
            last_quote["ask_price"],
            last_quote["bid_size"],
            last_quote["ask_size"],
        )
        trade_over_microprice = self._compute_trade_over_microprice(price, microprice)

        trade_normalized = {
            "id": id,
            "symbol": symbol,
            "price": price,
            "size": size,
            "timestamp": ts,
            "mid_price": mid_price,
            "spread_bps": spread_bps,
            "imbalance": imbalance,
            "microprice": microprice,
            "trade_over_microprice": trade_over_microprice,
            "is_stale": is_stale,
        }

        quote_used = {
            "id": id,
            "symbol": last_quote["symbol"],
            "bid_price": last_quote["bid_price"],
            "ask_price": last_quote["ask_price"],
            "bid_size": last_quote["bid_size"],
            "ask_size": last_quote["ask_size"],
            "timestamp": last_quote["timestamp"],
        }
        return trade_normalized, quote_used

    def _close(self) -> None:
        try:
            self._db_writer.flush(force=True)
        except Exception as err:
            logger.error("Error flushing db writer: %s", err)
        try:
            remaining = self._normalized_trade.flush(timeout=10)
            if remaining:
                logger.warning("Trade producer flush left %s messages", remaining)
        except Exception as err:  # pragma: no cover - logging path
            logger.error("Error flushing trade producer: %s", err)
        try:
            self._consumer.close()
        except Exception as err:  # pragma: no cover - logging path
            logger.error("Error closing trade consumer: %s", err)
        try:
            self._cache.close()
        except Exception as err:  # pragma: no cover - logging path
            logger.error("Error closing Redis cache: %s", err)
            self._metrics.flush()

    def run(self, topics: list[str]):
        if not topics:
            raise ValueError("At least one topic is required to receive stream data")
        consumer = self._consume(topics)

        signal.signal(signal.SIGINT, self._handle_signal)
        signal.signal(signal.SIGTERM, self._handle_signal)

        self._bench_reporter.start()
        backoff_seconds = 1

        try:
            while not self._stop_event.is_set():
                try:
                    with self._bench.measure(BenchmarkCollector.KAFKA_CONSUMER_POLL):
                        msg = consumer.poll(self._config.poll_timeout_s)
                except Exception as err:
                    logger.exception("Error polling Kafka for trades: %s", err)
                    self._metrics.increment("poll_errors")
                    time.sleep(backoff_seconds)
                    backoff_seconds = min(backoff_seconds * 2, 30)
                    continue

                backoff_seconds = 1

                if msg is None:
                    continue
                if msg.error():
                    logger.warning(
                        "Kafka trade consumer error",
                        extra={
                            "topic": msg.topic(),
                            "partition": msg.partition(),
                            "offset": msg.offset(),
                            "error": str(msg.error()),
                        },
                    )
                    self._metrics.increment("consumer_errors")
                    continue
                if msg.topic() == self._config.trades_topic:
                    process_start = perf_counter()
                    partition = msg.partition()
                    offset = msg.offset()
                    data_trade = msg.value()
                    timestamp_ms = msg.timestamp()[1] if msg.timestamp() else None
                    lag_ms = (
                        int(time.time() * 1000) - timestamp_ms
                        if timestamp_ms is not None
                        else None
                    )
                    self._metrics.increment("trades_consumed")
                    if lag_ms is not None:
                        self._metrics.observe("consumer_lag_ms", lag_ms)
                    key = f"last:{data_trade['symbol']}"
                    exists = self._cache.exists(key)
                    if not exists:
                        self._metrics.increment("quote_cache_miss")
                        logger.warning(
                            "No cached quote for trade",
                            extra={
                                "symbol": data_trade["symbol"],
                                "topic": msg.topic(),
                                "partition": partition,
                                "offset": offset,
                            },
                        )
                        self._commit_offset(msg)
                        continue
                    last_quote = self._get_last_quote(data_trade["symbol"])
                    if last_quote is None:
                        self._commit_offset(msg)
                        continue
                    trade_normalized, quote_used = self._centralize_compute(
                        data_trade, last_quote, partition, offset
                    )
                    self._normalized_trade.produce(
                        topic=self._config.normalized_trade_topic,
                        key=trade_normalized["symbol"],
                        value=trade_normalized,
                        on_delivery=self._ack,
                    )
                    self._normalized_trade.poll(0)
                    try:
                        self._db_writer.enqueue(trade_normalized, quote_used)
                    except Exception:
                        logger.exception(
                            "Failed to enqueue db writes for symbols %s",
                            data_trade["symbol"],
                        )
                    # ── Benchmark: kafka consumer process latency ────────
                    process_ms = (perf_counter() - process_start) * 1000
                    self._bench.record(
                        BenchmarkCollector.KAFKA_CONSUMER_PROCESS, process_ms
                    )
                    # ── Benchmark: end-to-end (Alpaca event ts → now) ────
                    alpaca_event_ts_ms = data_trade.get("timestamp")
                    if alpaca_event_ts_ms is not None:
                        e2e_ms = time.time() * 1000 - alpaca_event_ts_ms
                        self._bench.record(BenchmarkCollector.END_TO_END, e2e_ms)

                    logger.info(
                        "Processed trade",
                        extra={
                            "symbol": trade_normalized["symbol"],
                            "topic": msg.topic(),
                            "partition": partition,
                            "offset": offset,
                            "lag_ms": lag_ms,
                            "is_stale": trade_normalized["is_stale"],
                        },
                    )
                    self._commit_offset(msg)
                    self._metrics.report_if_needed()
        finally:
            self._bench_reporter.stop()
            self._close()
