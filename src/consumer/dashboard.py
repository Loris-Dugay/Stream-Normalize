# import logging
# from dataclasses import dataclass
# from pathlib import Path
# from typing import Any

# from confluent_kafka import DeserializingConsumer
# from confluent_kafka.schema_registry import SchemaRegistryClient
# from confluent_kafka.schema_registry.avro import AvroDeserializer
# import avro.schema

# logger = logging.getLogger(__name__)

# if not logger.handlers:
#     logging.basicConfig(level=logging.INFO)


# PROJECT_ROOT = Path(__file__).resolve().parents[2]
# SCHEMA_FILE = PROJECT_ROOT / "src/consumer/trade_normalize.avsc"


# def _load_schema(schema_path: Path) -> str:
#     if not schema_path.exists():
#         raise FileNotFoundError(f"Missing Avro schema at {schema_path}")
#     schema_str = schema_path.read_text()
#     _ = avro.schema.parse(schema_str)
#     return schema_str


# @dataclass(frozen=True)
# class DashboardConfig:
#     bootstrap_servers: str = "localhost:9092"
#     schema_registry_url: str = "http://localhost:8081"
#     group_id: str = "dashboard_normalized"
#     auto_offset_reset: str = "earliest"


# def build_kafka_consumer(
#     config: DashboardConfig, schema_path: Path
# ) -> DeserializingConsumer:
#     schema_str = _load_schema(schema_path)
#     schema_registry = SchemaRegistryClient({"url": config.schema_registry_url})
#     deserializer = AvroDeserializer(
#         schema_registry_client=schema_registry, schema_str=schema_str
#     )
#     return DeserializingConsumer(
#         {
#             "bootstrap.servers": config.bootstrap_servers,
#             "group.id": config.group_id,
#             "auto.offset.reset": config.auto_offset_reset,
#             "value.deserializer": deserializer,
#         }
#     )

# class DashboardKafkaConsumer:
#     def __init__(
#         self,
#         config: DashboardConfig,
#         schema_path: Path = SCHEMA_FILE
#     ):
#         self._config = config
#         self._consumer = build_kafka_consumer(config, schema_path)

#     def _consume(self, topics: str):
#         consumer = self._consumer
#         consumer.subscribe(topics)
#         return consumer

#     def run(self, topic: str):
#         if not topic:
#             raise ValueError("The normalize topic send by AlpacaKafkaConsumer should be present here !")
#         consumer = self._consume(topic)

#         while True:
#             msg = consumer.poll(1)
#             if msg is None or msg.error():
#                 continue
#             if msg.topic() == "normalized_trade":
#                 data = msg.value()
