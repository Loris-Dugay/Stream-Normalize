import logging
from pathlib import Path

import avro.schema
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

logger = logging.getLogger(__name__)


def load_schema(schema_path: Path) -> str:
    if not schema_path.exists():
        raise FileNotFoundError(f"Missing Avro schema at {schema_path}")
    schema_str = schema_path.read_text()
    _ = avro.schema.parse(schema_str)
    return schema_str


def schema_subject_name(schema_str: str) -> str:
    return avro.schema.parse(schema_str).fullname


def ensure_schema_compatibility(
    client: SchemaRegistryClient, subject_name: str, schema_str: str
) -> None:
    schema = Schema(schema_str, "AVRO")
    subjects = set(client.get_subjects() or [])
    if subject_name not in subjects:
        schema_id = client.register_schema(subject_name, schema)
        logger.info(
            "Registered schema subject",
            extra={"subject": subject_name, "schema_id": schema_id},
        )
        return
    compatible = client.test_compatibility(subject_name, schema)
    if not compatible:
        raise ValueError(f"Schema for {subject_name} is not compatible with registry")
    logger.info(
        "Schema compatibility check passed",
        extra={"subject": subject_name},
    )
