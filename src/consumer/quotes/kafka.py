from pathlib import Path

from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

from src.tools.schema_registry import load_schema

from .config import QuoteConsumerConfig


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
