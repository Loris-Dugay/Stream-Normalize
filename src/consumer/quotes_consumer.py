import json
import logging
import signal
import time
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from typing import Any

import redis
from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

from src.producer.alpaca_producer import ProducerConfig, build_kafka_producer
from src.tools.config_utils import load_env, parse_float, parse_int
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
SCHEMA_FILE = PROJECT_ROOT / "src/schemas/quotes.avsc"
NORMALIZED_SCHEMA = PROJECT_ROOT / "src/schemas/trade_normalize.avsc"
SCHEMA_SUBJECT_QUOTES = "quotes_v1"
SCHEMA_SUBJECT_NORMALIZED = "trades_normalized_v1"
REDIS_PASSWORD = "testpassword"


# def _load_schema(schema_path: Path) -> str:
#     if not schema_path.exists():
#         raise FileNotFoundError(f"Missing Avro schema at {schema_path}")
#     schema_str = schema_path.read_text()
#     _ = avro.schema.parse(schema_str)
#     return schema_str


def _register_schema_subject(
    client: SchemaRegistryClient, subject_name: str, schema_path: Path
) -> None:
    schema_str = load_schema(schema_path)
    full_name = schema_subject_name(schema_str)
    if full_name != subject_name:
        logger.warning(
            "Schema subject mismatch (expected=%s actual=%s)",
            subject_name,
            full_name,
        )
    ensure_schema_compatibility(client, subject_name, schema_str)


@dataclass(frozen=True)
class QuoteConsumerConfig:
    bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    redis_host: str = "localhost"
    redis_port: int = 6379
    group_id: str = "alpaca_market"
    quotes_topic: str = "quotes_v1"
    auto_offset_reset: str = "earliest"
    redis_ttl_seconds: int = 3600
    poll_timeout_s: int = 1

    def validate(self) -> None:
        errors = []
        if self.redis_ttl_seconds <= 0:
            errors.append("redis_ttl_seconds must be > 0")
        if self.poll_timeout_s <= 0:
            errors.append("poll_timeout_s must be > 0")
        if errors:
            raise ValueError("Invalid QuoteConsumerConfig: " + "; ".join(errors))

    def to_dict(self) -> dict[str, object]:
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "schema_registry_url": self.schema_registry_url,
            "redis_host": self.redis_host,
            "redis_port": self.redis_port,
            "group_id": self.group_id,
            "auto_offset_reset": self.auto_offset_reset,
            "quotes_topic": self.quotes_topic,
            "redis_ttl_seconds": self.redis_ttl_seconds,
            "poll_timeout_s": self.poll_timeout_s,
        }

    def log_effective(self, log: logging.Logger) -> None:
        log.info("Effective quote consumer config", extra={"config": self.to_dict()})

    @classmethod
    def from_env(cls, env_path: Path = ENV_FILE, **overrides):
        env_config = load_env(env_path)
        base_kwargs = {
            "bootstrap_servers": env_config.get(
                "KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers
            ),
            "schema_registry_url": env_config.get(
                "SCHEMA_REGISTRY_URL", cls.schema_registry_url
            ),
            "redis_host": env_config.get("REDIS_HOST", cls.redis_host),
            "redis_port": parse_int(env_config, "REDIS_PORT", cls.redis_port),
            "group_id": env_config.get("QUOTES_CONSUMER_GROUP_ID", cls.group_id),
            "auto_offset_reset": env_config.get(
                "QUOTES_CONSUMER_OFFSET_RESET", cls.auto_offset_reset
            ),
            "quotes_topic": env_config.get("QUOTES_TOPIC", cls.quotes_topic),
            "redis_ttl_seconds": parse_int(
                env_config, "QUOTES_REDIS_TTL_SECONDS", cls.redis_ttl_seconds
            ),
            "poll_timeout_s": parse_int(
                env_config, "QUOTES_POLL_TIMEOUT_S", cls.poll_timeout_s
            ),
        }
        base_kwargs.update(overrides)
        return cls(**base_kwargs)


def build_redis(config: QuoteConsumerConfig):
    return redis.Redis(
        host=config.redis_host,
        port=config.redis_port,
        password=REDIS_PASSWORD,
        decode_responses=True,
    )


def build_kafka_consumer(
    config: QuoteConsumerConfig, schema_path: Path
) -> DeserializingConsumer:
    schema_str = load_schema(schema_path)
    schema_registry = SchemaRegistryClient({"url": config.schema_registry_url})
    deserializer = AvroDeserializer(
        schema_registry_client=schema_registry, schema_str=schema_str
    )
    return DeserializingConsumer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "group.id": config.group_id,
            "auto.offset.reset": config.auto_offset_reset,
            "enable.auto.commit": False,
            "value.deserializer": deserializer,
        }
    )


class KafkaQuoteConsumer:
    def __init__(
        self,
        config: QuoteConsumerConfig,
        schema_path: Path = SCHEMA_FILE,
        normalized_schema: Path = NORMALIZED_SCHEMA,
    ):
        self._config = config
        schema_registry = SchemaRegistryClient({"url": config.schema_registry_url})
        _register_schema_subject(schema_registry, SCHEMA_SUBJECT_QUOTES, schema_path)
        _register_schema_subject(
            schema_registry, SCHEMA_SUBJECT_NORMALIZED, normalized_schema
        )
        self._consumer = build_kafka_consumer(config, schema_path)
        self._normalized_trade = build_kafka_producer(
            ProducerConfig.from_env(), normalized_schema
        )
        self._cache = build_redis(config)
        self._stop_event = Event()
        self._metrics = PeriodicMetricsLogger("quotes_consumer", logger, interval_s=15)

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
        self._cache.hset(f"last:{symbol}", mapping=normalize)
        self._cache.expire(f"last:{symbol}", self._config.redis_ttl_seconds)
        self._metrics.increment("cache_writes")
        logger.info(
            "Cached last quote",
            extra={"symbol": symbol, "topic": self._config.quotes_topic},
        )

    @staticmethod
    def _ack(err, msg) -> None:
        """
        Print error message or log info.
        """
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

    def _close(self) -> None:
        try:
            remaining = self._normalized_trade.flush(timeout=10)
            if remaining:
                logger.warning("Quote producer flush left %s messages", remaining)
        except Exception as err:  # pragma: no cover - logging path
            logger.error("Error flushing producer: %s", err)
        try:
            self._consumer.close()
        except Exception as err:  # pragma: no cover - logging path
            logger.error("Error closing consumer: %s", err)
        try:
            self._cache.close()
        except Exception as err:  # pragma: no cover - logging path
            logger.error("Error closing Redis cache: %s", err)

    def run(self, topics: list[str]):
        if not topics:
            raise ValueError("At least one topic is required to receive stream data")
        consumer = self._consume(topics)

        signal.signal(signal.SIGINT, self._handle_signal)
        signal.signal(signal.SIGTERM, self._handle_signal)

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
            self._metrics.flush()
            self._close()


def run(topics: list[str]) -> None:
    config = QuoteConsumerConfig.from_env()
    config.validate()
    config.log_effective(logger)
    consumer = KafkaQuoteConsumer(config)
    consumer.run(topics)


if __name__ == "__main__":
    run([QuoteConsumerConfig.quotes_topic])
