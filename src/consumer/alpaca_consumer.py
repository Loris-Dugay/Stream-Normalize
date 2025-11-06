from dataclasses import dataclass
from pathlib import Path
from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
import avro.schema


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_FILE = PROJECT_ROOT / "src/producer/trade.avsc"


def _load_schema(schema_path: Path) -> str:
    if not schema_path.exists():
        raise FileNotFoundError(f"Missing Avro schema at {schema_path}")
    schema_str = schema_path.read_text()
    _ = avro.schema.parse(schema_str)
    return schema_str


@dataclass(frozen=True)
class ConsumerConfig:
    bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    group_id: str = "alpaca_market"
    auto_offset_reset: str = "earliest"


def build_kafka_consumer(
    config: ConsumerConfig, schema_path: Path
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


class AlpacaKafkaConsumer:
    def __init__(self, config: ConsumerConfig, schema_path: Path = SCHEMA_FILE):
        self._config = config
        self._consumer = build_kafka_consumer(config, schema_path)

    def _consume(self, topics: list[str]):
        consumer = self._consumer
        consumer.subscribe(topics)
        return consumer

    def run(self, topics: list[str]):
        if not topics:
            raise ValueError("At least one topic is required to receive stream data")
        consumer = self._consume(topics)

        while True:
            msg = consumer.poll(1)
            if msg and not msg.error():
                data = msg.value()
                symbol = data["symbol"]
                price = data["price"]
                print(
                    f"Trade reçu : {symbol} à {price}$ (timestamp: {data['timestamp']})"
                )


def run(topics: list[str]) -> None:
    config = ConsumerConfig()
    consumer = AlpacaKafkaConsumer(config)
    consumer.run(topics)


if __name__ == "__main__":
    run(["alpaca_trades"])
