import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import avro.schema
import redis
from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

from src.producer.alpaca_producer import ProducerConfig, build_kafka_producer

logger = logging.getLogger(__name__)

if not logger.handlers:
    logging.basicConfig(level=logging.INFO)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_FILE = PROJECT_ROOT / "src/schemas/quotes.avsc"
NORMALIZED_SCHEMA = PROJECT_ROOT / "src/schemas/trade_normalize.avsc"
REDIS_PASSWORD = "testpassword"


def _load_schema(schema_path: Path) -> str:
    if not schema_path.exists():
        raise FileNotFoundError(f"Missing Avro schema at {schema_path}")
    schema_str = schema_path.read_text()
    _ = avro.schema.parse(schema_str)
    return schema_str


@dataclass(frozen=True)
class QuoteConsumerConfig:
    bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    redis_host: str = "localhost"
    redis_port: int = 6379
    group_id: str = "alpaca_market"
    auto_offset_reset: str = "earliest"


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
    schema_str = _load_schema(schema_path)
    schema_registry = SchemaRegistryClient({"url": config.schema_registry_url})
    deserializer = AvroDeserializer(
        schema_registry_client=schema_registry, schema_str=schema_str
    )
    return DeserializingConsumer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "group.id": config.group_id,
            "auto.offset.reset": config.auto_offset_reset,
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
        self._consumer = build_kafka_consumer(config, schema_path)
        self._normalized_trade = build_kafka_producer(
            ProducerConfig.from_env(), normalized_schema
        )
        self._cache = build_redis(config)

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
        self._cache.expire(f"last:{symbol}", 3600)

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

    def run(self, topics: list[str]):
        if not topics:
            raise ValueError("At least one topic is required to receive stream data")
        consumer = self._consume(topics)

        while True:
            msg = consumer.poll(1)
            if msg is None or msg.error():
                continue
            if msg.topic() == "alpaca_quotes_V2":
                data_quote = msg.value()
                self._set_last_quote(data_quote)


def run(topics: list[str]) -> None:
    config = QuoteConsumerConfig()
    consumer = KafkaQuoteConsumer(config)
    consumer.run(topics)


if __name__ == "__main__":
    run(["alpaca_quotes_V2"])
