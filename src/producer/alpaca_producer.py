import json
import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from time import time
from typing import Any
from zoneinfo import ZoneInfo

from alpaca.data.enums import DataFeed
from alpaca.data.live import CryptoDataStream, StockDataStream
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

from src.tools.config_utils import (
    load_env,
    parse_bool,
    parse_int,
    redact_config,
)
from src.tools.loggin_utils import configure_logging
from src.tools.metrics import PeriodicMetricsLogger
from src.tools.schema_registry import (
    ensure_schema_compatibility,
    load_schema,
    schema_subject_name,
)

configure_logging()
logger = logging.getLogger(__name__)


PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_ROOT / ".env"
SCHEMA_TRADE = PROJECT_ROOT / "src/schemas/trades.avsc"
SCHEMA_QUOTE = PROJECT_ROOT / "src/schemas/quotes.avsc"
SCHEMA_SUBJECT_TRADE = "trades_v1"
SCHEMA_SUBJECT_QUOTE = "quotes_v1"
REQUIRED_ENV_KEYS = ("API_KEY_MARKET", "API_SECRET_ALPACA_MARKET")


def _safe_float(value: float | int | None) -> float | None:
    return float(value) if value is not None else None


def _to_millis(timestamp: datetime | None) -> int | ValueError:
    if timestamp is None:
        raise ValueError("timestamp is required to build the record")
    return int(timestamp.timestamp() * 1000)


# def _load_schema(schema_path: Path) -> str:
#     if not schema_path.exists():
#         raise FileNotFoundError(f"Missing Avro schema at {schema_path}")
#     schema_str = schema_path.read_text()
#     _ = avro.schema.parse(schema_str)
#     return schema_str


def _register_schema_subject(
    config: "ProducerConfig", subject_name: str, schema_path: Path
) -> None:
    schema_str = load_schema(schema_path)
    full_name = schema_subject_name(schema_str)
    if full_name != subject_name:
        logger.warning(
            "Schema subject mismatch (expected=%s actual=%s)",
            subject_name,
            full_name,
        )
    ensure_schema_compatibility(config.schema_registry_client, subject_name, schema_str)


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


def quote_to_record(quote: dict[str, Any], event_type: str) -> dict[str, Any]:
    """
    Create a safe dict with all the info of quote.
    """
    return {
        "type": event_type,
        "symbol": getattr(quote, "symbol"),
        "bid_price": _safe_float(getattr(quote, "bid_price", None)),
        "ask_price": _safe_float(getattr(quote, "ask_price", None)),
        "bid_size": _safe_float(getattr(quote, "bid_size", None)),
        "ask_size": _safe_float(getattr(quote, "ask_size", None)),
        "timestamp": _to_millis(getattr(quote, "timestamp", None)),
        "conditions": list(getattr(quote, "conditions", []) or []),
        "bid_exchange": getattr(quote, "bid_exchange", None),
        "ask_exchange": getattr(quote, "ask_exchange", None),
        "tape": getattr(quote, "tape", None),
    }


def trade_to_record(trade: dict[str, Any], event_type: str) -> dict[str, Any]:
    """
    Create a safe dict with all the info of trade.
    """
    # print(
    #     f"QUOTE {getattr(trade, 'symbol')} PRICE : {getattr(trade, 'price')} SIZE : {_safe_float(getattr(trade, 'size'))}"
    # )
    return {
        "type": event_type,
        "symbol": getattr(trade, "symbol"),
        "price": _safe_float(getattr(trade, "price", None)),
        "size": _safe_float(getattr(trade, "size", None)),
        "timestamp": _to_millis(getattr(trade, "timestamp", None)),
        "conditions": list(getattr(trade, "conditions", []) or []),
        "exchange": getattr(trade, "exchange", None),
        "tape": getattr(trade, "tape", None),
    }


@dataclass(frozen=True)
class ProducerConfig:
    """
    A class with all the variable linked with the config on the producer.
    Cam be override.
    """

    api_key: str
    api_secret: str
    bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    compression: str = "snappy"
    quotes_topic: str = "quotes_v1"
    trades_topic: str = "trades_v1"
    normalized_trade: str = "trades_normalized_v1"
    batch_size: int = 1048576
    min_records_per_batch: int = 10
    max_records_per_batch: int = 200
    max_delay_ms: int = 200
    linger_ms: int = 5
    poll_interval: int = 10
    data_feed: DataFeed = DataFeed.IEX
    max_buffer_retries: int = 3
    enable_dead_letter: bool = False
    dead_letter_topic: str = "alpaca_dead_letter"
    dead_letter_use_json: bool = True
    # schema_registry_client: SchemaRegistryClient = SchemaRegistryClient(
    #     {"url": schema_registry_url}
    # )
    schema_registry_client: SchemaRegistryClient | None = None

    def __post_init__(self) -> None:
        if self.schema_registry_client is None:
            object.__setattr__(
                self,
                "schema_registry_client",
                SchemaRegistryClient({"url": self.schema_registry_url}),
            )

    def validate(self) -> None:
        errors = []
        if self.batch_size <= 0:
            errors.append("batch_size must be > 0")
        if self.min_records_per_batch <= 0:
            errors.append("min_records_per_batch must be > 0")
        if self.max_records_per_batch <= 0:
            errors.append("max_records_per_batch must be > 0")
        if self.min_records_per_batch > self.max_records_per_batch:
            errors.append("min_records_per_batch must be <= max_records_per_batch")
        if self.max_delay_ms < 0:
            errors.append("max_delay_ms must be >= 0")
        if self.linger_ms < 0:
            errors.append("linger_ms must be >= 0")
        if self.poll_interval <= 0:
            errors.append("poll_interval must be > 0")
        if self.max_buffer_retries < 0:
            errors.append("max_buffer_retries must be >= 0")
        if errors:
            raise ValueError("Invalid ProducerConfig: " + "; ".join(errors))

    def to_dict(self) -> dict[str, object]:
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "schema_registry_url": self.schema_registry_url,
            "compression": self.compression,
            "quotes_topic": self.quotes_topic,
            "trades_topic": self.trades_topic,
            "normalized_trade": self.normalized_trade,
            "batch_size": self.batch_size,
            "min_records_per_batch": self.min_records_per_batch,
            "max_records_per_batch": self.max_records_per_batch,
            "max_delay_ms": self.max_delay_ms,
            "linger_ms": self.linger_ms,
            "poll_interval": self.poll_interval,
            "data_feed": str(self.data_feed),
            "max_buffer_retries": self.max_buffer_retries,
            "enable_dead_letter": self.enable_dead_letter,
            "dead_letter_topic": self.dead_letter_topic,
            "dead_letter_use_json": self.dead_letter_use_json,
        }

    @classmethod
    def from_env(cls, env_path: Path = ENV_FILE, **overrides):
        # env_config = dotenv_values(env_path)
        # if not env_config:
        #     raise FileNotFoundError(f"No environment file found at {env_path}")

        env_config = load_env(env_path)
        missing = [key for key in REQUIRED_ENV_KEYS if not env_config.get(key)]
        if missing:
            raise ValueError(
                f"Missing required environment variables: {', '.join(missing)}"
            )

        base_kwargs = {
            "api_key": env_config["API_KEY_MARKET"],
            "api_secret": env_config["API_SECRET_ALPACA_MARKET"],
            "bootstrap_servers": env_config.get(
                "KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers
            ),
            "schema_registry_url": env_config.get(
                "SCHEMA_REGISTRY_URL", cls.schema_registry_url
            ),
            "compression": env_config.get("KAFKA_COMPRESSION", cls.compression),
            "quotes_topic": env_config.get("QUOTES_TOPIC", cls.quotes_topic),
            "trades_topic": env_config.get("TRADES_TOPIC", cls.trades_topic),
            "normalized_trade": env_config.get(
                "NORMALIZED_TRADE_TOPIC", cls.normalized_trade
            ),
            "batch_size": parse_int(env_config, "PRODUCER_BATCH_SIZE", cls.batch_size),
            "min_records_per_batch": parse_int(
                env_config, "PRODUCER_MIN_RECORDS_PER_BATCH", cls.min_records_per_batch
            ),
            "max_records_per_batch": parse_int(
                env_config, "PRODUCER_MAX_RECORDS_PER_BATCH", cls.max_records_per_batch
            ),
            "max_delay_ms": parse_int(
                env_config, "PRODUCER_MAX_DELAY_MS", cls.max_delay_ms
            ),
            "linger_ms": parse_int(env_config, "PRODUCER_LINGER_MS", cls.linger_ms),
            "poll_interval": parse_int(
                env_config, "PRODUCER_POLL_INTERVAL", cls.poll_interval
            ),
            "max_buffer_retries": parse_int(
                env_config, "PRODUCER_MAX_BUFFER_RETRIES", cls.max_buffer_retries
            ),
            "enable_dead_letter": parse_bool(
                env_config, "PRODUCER_ENABLE_DEAD_LETTER", cls.enable_dead_letter
            ),
            "dead_letter_topic": env_config.get(
                "PRODUCER_DEAD_LETTER_TOPIC", cls.dead_letter_topic
            ),
            "dead_letter_use_json": parse_bool(
                env_config,
                "PRODUCER_DEAD_LETTER_USE_JSON",
                cls.dead_letter_use_json,
            ),
        }
        base_kwargs.update(overrides)
        return cls(**base_kwargs)

    def log_effective(self, log: logging.Logger) -> None:
        redacted = redact_config(
            self.to_dict(),
            secrets={"api_key", "api_secret"},
        )
        log.info("Effective producer config", extra={"config": redacted})


def build_kafka_producer(
    config: ProducerConfig, schema_path: Path
) -> SerializingProducer:
    """
    Build the Kafka producer.
    """
    schema_str = load_schema(schema_path)
    avro_serializer = AvroSerializer(
        schema_registry_client=config.schema_registry_client, schema_str=schema_str
    )
    return SerializingProducer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "key.serializer": StringSerializer("utf_8"),
            "value.serializer": avro_serializer,
            "batch.size": config.batch_size,
            "linger.ms": config.linger_ms,
            "compression.type": config.compression,
            "acks": "all",
            "retries": 5,
            "max.in.flight.requests.per.connection": 5,
        }
    )


class AlpacaKafkaProducer:
    """
    Stream quotes/trades from Alpaca to Kafka.
    """

    def __init__(
        self,
        config: ProducerConfig,
        type: str,
        schema_trade: Path = SCHEMA_TRADE,
        schema_quote: Path = SCHEMA_QUOTE,
    ):
        """
        Args:
            config: Configuration Kafka + Alpaca (immuable).
            schema_trade: Path to avro schema.
        """
        self._config = config
        self._type = type
        _register_schema_subject(config, SCHEMA_SUBJECT_TRADE, schema_trade)
        _register_schema_subject(config, SCHEMA_SUBJECT_QUOTE, schema_quote)
        now = time()
        self._metrics = MetricsTracker(logger)
        self._metrics_logger = PeriodicMetricsLogger(
            "alpaca_producer", logger, interval_s=15
        )
        self._dead_letter_producer = (
            self._build_dead_letter_producer() if config.enable_dead_letter else None
        )
        self._producers = {
            "trade": {
                "producer": build_kafka_producer(config, schema_trade),
                "count": 0,
                "name": "trade",
            },
            "quote": {
                "producer": build_kafka_producer(config, schema_quote),
                "count": 0,
                "name": "quote",
            },
        }
        self._buffers = {
            "trade": defaultdict(
                lambda: {
                    "records": [],
                    "last_flush": now,
                    "topic": self._config.trades_topic,
                }
            ),
            "quote": defaultdict(
                lambda: {
                    "records": [],
                    "last_flush": now,
                    "topic": self._config.quotes_topic,
                }
            ),
        }

    @staticmethod
    def _json_serializer(value: dict[str, Any], _ctx) -> bytes:
        return json.dumps(value).encode("utf-8")

    def _build_dead_letter_producer(self) -> SerializingProducer:
        if not self._config.dead_letter_use_json:
            logger.warning(
                "dead_letter_use_json is disabled, but no Avro schema is provided. Falling back to JSON serializer."
            )
        logger.info(
            "Initializing dead letter producer (topic=%s, json=%s)",
            self._config.dead_letter_topic,
            self._config.dead_letter_use_json,
        )
        return SerializingProducer(
            {
                "bootstrap.servers": self._config.bootstrap_servers,
                "key.serializer": StringSerializer("utf_8"),
                "value.serializer": self._json_serializer,
                "compression.type": self._config.compression,
                "acks": "all",
            }
        )

    def _produce(
        self, producer_key: str, topic: str, key: str, value: dict[str, object]
    ) -> None:
        """
        Send one message to Kafka.
        """
        producer_entry = self._producers[producer_key]
        producer = producer_entry["producer"]
        attempts = 0
        start_time = time()
        while True:
            attempts += 1
            try:
                producer.produce(
                    topic=topic, key=key, value=value, on_delivery=self._ack
                )
                producer_entry["count"] += 1
                self._metrics_logger.increment("produced_messages")

                if producer_entry["count"] % self._config.poll_interval == 0:
                    producer.poll(0)

                elapsed_ms = (time() - start_time) * 1000
                self._metrics.record_latency(producer_key, elapsed_ms)
                self._metrics_logger.observe("produce_latency_ms", elapsed_ms)
                self._metrics_logger.report_if_needed()
                return
            except BufferError:
                self._metrics.record_error(
                    "buffer_error", producer=producer_entry["name"], attempt=attempts
                )
                self._metrics_logger.increment("buffer_errors")
                logger.warning(
                    "Producer buffer full, flushing",
                    extra={
                        "producer": producer_entry["name"],
                        "attempt": attempts,
                        "max_retries": self._config.max_buffer_retries,
                        "topic": topic,
                        "key": key,
                    },
                )
                producer.poll(1)
                if attempts >= self._config.max_buffer_retries:
                    self._metrics_logger.increment("buffer_retries_exhausted")
                    logger.error(
                        "Max buffer retries reached, sending to dead letter if enabled",
                        extra={
                            "producer": producer_entry["name"],
                            "topic": topic,
                            "key": key,
                        },
                    )
                    self._handle_dead_letter(topic, key, value, "BufferError")
                    return
            except Exception as exc:
                self._metrics.record_error(
                    "produce_exception",
                    producer=producer_entry["name"],
                    attempt=attempts,
                    exc_type=type(exc).__name__,
                )
                self._metrics_logger.increment("produce_errors")
                logger.exception(
                    "Error producing message",
                    extra={
                        "producer": producer_entry["name"],
                        "attempt": attempts,
                        "topic": topic,
                        "key": key,
                        "error": str(exc),
                    },
                )
                self._handle_dead_letter(topic, key, value, str(exc))
                return

    def _flush_batch(self, producer_key: str, symbol: str) -> None:
        buffer = self._buffers[producer_key][symbol]
        if not buffer["records"]:
            return

        batch_payload = {
            "batch_type": f"{self._type}_{producer_key}",
            "batch_ts": _to_millis(datetime.now(ZoneInfo("America/New_York"))),
            "count": len(buffer["records"]),
            "events": list(buffer["records"]),
        }
        self._produce(
            producer_key,
            buffer["topic"],
            f"{self._type}_{producer_key}",
            batch_payload,
        )
        self._metrics.record_batch(producer_key, len(batch_payload["events"]), symbol)
        self._metrics_logger.increment("flushed_batches")
        buffer["records"].clear()
        buffer["last_flush"] = time()

    def _queue_record(
        self, producer_key: str, symbol: str, record: dict[str, Any]
    ) -> None:
        buffers = self._buffers[producer_key]
        buffer = buffers[symbol]
        buffer["records"].append(record)
        time_since_flush = time() - buffer["last_flush"]

        if len(buffer["records"]) >= self._config.max_records_per_batch:
            self._flush_batch(producer_key, symbol)
            return
        if time_since_flush * 1000 >= self._config.max_delay_ms:
            self._flush_batch(producer_key, symbol)
            return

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
        logger.error(
            "Delivered message",
            extra={
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "key": msg.key(),
            },
        )

    async def on_quote(self, quote: dict[str, Any]) -> None:
        """
        Get a raw Quote from Alpaca, convert it and send it.
        """
        record = quote_to_record(quote, self._type)
        self._queue_record("quote", record["symbol"], record)

    async def on_trade(self, trade: dict[str, Any]) -> None:
        """
        Get a raw Trade from Alpaca, convert it and send it.
        """
        record = trade_to_record(trade, self._type)
        self._produce("trade", self._config.trades_topic, record["symbol"], record)

    def _handle_dead_letter(
        self, failed_topic: str, failed_key: str, value: dict[str, Any], reason: str
    ) -> None:
        payload = {
            "failed_topic": failed_topic,
            "failed_key": failed_key,
            "reason": reason,
            "timestamp": _to_millis(datetime.now(ZoneInfo("America/New_York"))),
            "payload": value,
        }
        if not self._dead_letter_producer:
            logger.error(
                "Dropping record after retries exhausted (dead letter disabled)",
                extra={"topic": failed_topic, "reason": reason},
            )
            self._metrics.record_error(
                "dropped_record", topic=failed_topic, reason=reason
            )
            return

        try:
            self._dead_letter_producer.produce(
                topic=self._config.dead_letter_topic,
                key=failed_key,
                value=payload,
                on_delivery=self._ack,
            )
            self._dead_letter_producer.poll(0)
            self._metrics.record_error("dead_letter_sent", topic=failed_topic)
        except BufferError:
            self._metrics.record_error(
                "dead_letter_buffer_error", topic=self._config.dead_letter_topic
            )
            logger.warning(
                "Dead letter buffer is full, attempting to flush (topic=%s)",
                self._config.dead_letter_topic,
            )
            self._dead_letter_producer.poll(1)
        except Exception as exc:  # noqa: BLE001
            self._metrics.record_error(
                "dead_letter_failure",
                topic=self._config.dead_letter_topic,
                exc_type=type(exc).__name__,
            )
            logger.exception(
                "Failed to send record to dead letter topic %s: %s",
                self._config.dead_letter_topic,
                exc,
            )

    def run(self, symbols: list[str]) -> None:
        """
        Start to get data from Alpaca based on symbols given.
        """
        if not symbols:
            raise ValueError("At least one symbol is required to stream data")

        stream = StockDataStream(
            self._config.api_key,
            self._config.api_secret,
            feed=self._config.data_feed,
        )

        # stream = CryptoDataStream(
        #     self._config.api_key,
        #     self._config.api_secret,
        #     # feed=self._config.data_feed,
        # )

        stream.subscribe_quotes(self.on_quote, *symbols)
        stream.subscribe_trades(self.on_trade, *symbols)

        logger.info(
            "Streaming %s to Kafka (quotes=%s, trades=%s)",
            ", ".join(symbols),
            self._config.quotes_topic,
            self._config.trades_topic,
        )
        try:
            stream.run()
        except KeyboardInterrupt:
            logger.info("Stopping stream")
        finally:
            logger.info("Flushing remaining messages")
            for stream_type, buffers in self._buffers.items():  # quote / trade
                for symbol in list(buffers.keys()):
                    self._flush_batch(stream_type, symbol)
            for producer_key, producer_entry in self._producers.items():
                remaining_msg = producer_entry["producer"].flush(timeout=10)
                if remaining_msg > 0:
                    logger.warning(
                        "%s producer: %s messages could not be delivered",
                        producer_key,
                        remaining_msg,
                    )
            if self._dead_letter_producer:
                remaining_dead_letters = self._dead_letter_producer.flush(timeout=10)
                if remaining_dead_letters > 0:
                    logger.warning(
                        "dead_letter producer: %s messages could not be delivered",
                        remaining_dead_letters,
                    )
            self._metrics_logger.flush()
            logger.info("Producers closed")


def run(symbols: list[str], type: str) -> None:
    # gere les différents type style OptionsFeed et CryptoFeed
    config = ProducerConfig.from_env()
    config.validate()
    config.log_effective(logger)
    if type == "stock":
        producer = AlpacaKafkaProducer(config, type)
        producer.run(symbols)
        return
    if type == "crypto":
        producer = AlpacaKafkaProducer(config, type)
        producer.run(symbols)
        return
    raise ValueError(f"Unspported stream type {type}")


if __name__ == "__main__":
    run(["AAPL", "TSLA"], "stock")
    # run(["BTC/USD", "ETH/USD"], "crypto")
