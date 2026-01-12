import logging
from pathlib import Path

from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

from src.tools.schema_registry import (
    ensure_schema_compatibility,
    load_schema,
    schema_subject_name,
)

from .config import ProducerConfig

logger = logging.getLogger(__name__)


def register_schema_subject(
    config: ProducerConfig, subject_name: str, schema_path: Path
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


def build_kafka_producer(
    config: ProducerConfig, schema_path: Path
) -> SerializingProducer:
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
