import logging
from pathlib import Path
from typing import Final

from confluent_kafka.schema_registry import SchemaRegistryClient

from src.tools.schema_registry import (
    ensure_schema_compatibility,
    load_schema,
    schema_subject_name,
)

logger = logging.getLogger(__name__)

PROJECT_ROOT: Final = Path(__file__).resolve().parents[2]
ENV_FILE: Final = PROJECT_ROOT / ".env"


def register_schema_subject(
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
