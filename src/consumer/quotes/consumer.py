import json
import logging
import signal
import time
from pathlib import Path
from threading import Event
from typing import Any

from confluent_kafka.schema_registry import SchemaRegistryClient

from src.benchmark.collector import BenchmarkCollector
from src.benchmark.reporter import BenchmarkReporter
from src.consumer.common import PROJECT_ROOT, register_schema_subject
from src.producer.config import ProducerConfig
from src.producer.kafka_helpers import build_kafka_producer
from src.tools.metrics import PeriodicMetricsLogger

from .config import QuoteConsumerConfig, build_redis
from .kafka import build_kafka_consumer

logger = logging.getLogger(__name__)

SCHEMA_FILE = PROJECT_ROOT / "src/schemas/quotes.avsc"
NORMALIZED_SCHEMA = PROJECT_ROOT / "src/schemas/trade_normalize.avsc"
SCHEMA_SUBJECT_QUOTES = "quotes_v1"
SCHEMA_SUBJECT_NORMALIZED = "trades_normalized_v1"


class KafkaQuoteConsumer:
    def __init__(
        self,
        config: QuoteConsumerConfig,
        schema_path: Path = SCHEMA_FILE,
        normalized_schema: Path = NORMALIZED_SCHEMA,
    ):
        self._config = config
        schema_registry = SchemaRegistryClient({"url": config.schema_registry_url})
        register_schema_subject(schema_registry, SCHEMA_SUBJECT_QUOTES, schema_path)
        register_schema_subject(
            schema_registry, SCHEMA_SUBJECT_NORMALIZED, normalized_schema
        )
        self._consumer = build_kafka_consumer(config, schema_path)
        self._normalized_trade = build_kafka_producer(
            ProducerConfig.from_env(), normalized_schema
        )
        self._cache = build_redis(config)
        self._stop_event = Event()
        self._metrics = PeriodicMetricsLogger("quotes_consumer", logger, interval_s=15)
        self._bench = BenchmarkCollector()
        self._bench_reporter = BenchmarkReporter(
            self._bench, interval_s=30, persist_to_db=True
        )

    def _consume(self, topics: list[str]):
        consumer = self._consumer
        consumer.subscribe(topics)
        return consumer

    def _normalize_for_cache(self, data: dict[str, Any]) -> dict[str, str]:
        normalized = {}
        for key, value in data.items():
            if isinstance(value, (list, dict)):
                normalized[key] = json.dumps(value)
            elif value is None:
                normalized[key] = ""
            else:
                normalized[key] = str(value)
        return normalized

    def _set_last_quote(self, data: dict[str, Any]) -> None:
        last_quote = data["events"][-1]
        symbol = last_quote["symbol"]
        normalize = self._normalize_for_cache(last_quote)
        with self._bench.measure(BenchmarkCollector.REDIS_WRITE):
            self._cache.hset(f"last:{symbol}", mapping=normalize)
            self._cache.expire(f"last:{symbol}", self._config.redis_ttl_seconds)
        self._metrics.increment("cache_writes")
        logger.info(
            "Cached last quote",
            extra={"symbol": symbol, "topic": self._config.quotes_topic},
        )

    @staticmethod
    def _ack(err, msg) -> None:
        if err:
            logger.error("Kafka delivery failed: %s", err)
            return
        logger.debug(
            "Delivered %s [%s] @ %s", msg.topic(), msg.partition(), msg.offset()
        )

    def _handle_signal(self, signum, _frame) -> None:
        logger.info("Received signal %s, shutting down quote consumer", signum)
        self._stop_event.set()

    def _commit_offset(self, msg) -> None:
        try:
            self._consumer.commit(message=msg, asynchronous=False)
        except Exception as err:  # pragma: no cover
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

    def _close(self) -> None:
        try:
            remaining = self._normalized_trade.flush(timeout=10)
            if remaining:
                logger.warning("Quote producer flush left %s messages", remaining)
        except Exception as err:  # pragma: no cover
            logger.error("Error flushing producer: %s", err)
        try:
            self._consumer.close()
        except Exception as err:  # pragma: no cover
            logger.error("Error closing consumer: %s", err)
        try:
            self._cache.close()
        except Exception as err:  # pragma: no cover
            logger.error("Error closing Redis cache: %s", err)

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
                    msg = consumer.poll(self._config.poll_timeout_s)
                except Exception as err:
                    logger.exception("Error polling Kafka for quotes: %s", err)
                    self._metrics.increment("poll_errors")
                    time.sleep(backoff_seconds)
                    backoff_seconds = min(backoff_seconds * 2, 30)
                    continue

                backoff_seconds = 1

                if msg is None:
                    continue
                if msg.error():
                    logger.warning(
                        "Kafka quote consumer error",
                        extra={
                            "topic": msg.topic(),
                            "partition": msg.partition(),
                            "offset": msg.offset(),
                            "error": str(msg.error()),
                        },
                    )
                    self._metrics.increment("consumer_errors")
                    continue
                if msg.topic() == self._config.quotes_topic:
                    data_quote = msg.value()
                    timestamp_ms = msg.timestamp()[1] if msg.timestamp() else None
                    lag_ms = (
                        int(time.time() * 1000) - timestamp_ms
                        if timestamp_ms is not None
                        else None
                    )
                    self._metrics.increment("quotes_consumed")
                    if lag_ms is not None:
                        self._metrics.observe("consumer_lag_ms", lag_ms)
                    self._set_last_quote(data_quote)
                    logger.info(
                        "Processed quote batch",
                        extra={
                            "topic": msg.topic(),
                            "partition": msg.partition(),
                            "offset": msg.offset(),
                            "lag_ms": lag_ms,
                            "symbol_count": len(data_quote.get("events", [])),
                        },
                    )
                    self._commit_offset(msg)
                    self._metrics.report_if_needed()
        finally:
            self._bench_reporter.stop()
            self._metrics.flush()
            self._close()
