import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
import avro.schema

from src.producer.alpaca_producer import ProducerConfig, build_kafka_producer


logger = logging.getLogger(__name__)

if not logger.handlers:
    logging.basicConfig(level=logging.INFO)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_FILE = PROJECT_ROOT / "src/producer/trade.avsc"
NORMALIZED_SCHEMA = PROJECT_ROOT / "src/consumer/trade_normalize.avsc"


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
    group_id: str = "alpaca_market_V2"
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
    def __init__(
        self,
        config: ConsumerConfig,
        schema_path: Path = SCHEMA_FILE,
        normalized_schema: Path = NORMALIZED_SCHEMA,
    ):
        self._config = config
        self._consumer = build_kafka_consumer(config, schema_path)
        self._normalized_trade = build_kafka_producer(
            ProducerConfig.from_env(), normalized_schema
        )
        self._cache = {}

    def _consume(self, topics: list[str]):
        consumer = self._consumer
        consumer.subscribe(topics)
        return consumer

    def _set_last_quote(self, data: dict[str, Any]) -> None:
        symbol = data["symbol"]
        ts = data["timestamp"]
        self._cache[symbol] = {"quote": data, "ts": ts}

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

    def _get_last_quote(self, symbol: str) -> dict[str, Any]:
        return self._cache[symbol]

    def _is_stale(self, symbol: str, trade_ts: float) -> bool:
        duration_seconds = 5000 / 1000
        return trade_ts - self._cache[symbol]["ts"] > duration_seconds

    def _compute_mid_price(self, bid_price: float, ask_price: float) -> float:
        return (bid_price + ask_price) / 2

    def _compute_spread(self, bid_price: float, ask_price: float) -> float:
        """Compute the spread in bps"""
        return (
            (ask_price - bid_price)
            / self._compute_mid_price(bid_price, ask_price)
            * 10000
        )

    def _compute_imbalance(self, bid_size: float, ask_size: float) -> float:
        return (bid_size - ask_size) / (bid_size + ask_size)

    def _compute_microprice(
        self, bid_price: float, ask_price: float, bid_size: float, ask_size: float
    ) -> float:
        return (bid_price * ask_size + ask_price * bid_size) / (bid_size + ask_size)

    def _compute_trade_over_microprice(self, price: float, microprice: float) -> float:
        return price - microprice

    def _centralize_compute(self, data):
        symbol = data["symbol"]
        price = data["price"]
        size = data["size"]
        ts = data["timestamp"]

        last_quote = self._get_last_quote(symbol)
        is_stale = self._is_stale(symbol, ts)

        mid_price = self._compute_mid_price(
            last_quote["quote"]["bid_price"], last_quote["quote"]["ask_price"]
        )
        spread_bps = self._compute_spread(
            last_quote["quote"]["bid_price"], last_quote["quote"]["ask_price"]
        )
        imbalance = self._compute_imbalance(
            last_quote["quote"]["bid_size"], last_quote["quote"]["ask_size"]
        )
        microprice = self._compute_microprice(
            last_quote["quote"]["bid_price"],
            last_quote["quote"]["ask_price"],
            last_quote["quote"]["bid_size"],
            last_quote["quote"]["ask_size"],
        )
        trade_over_microprice = self._compute_trade_over_microprice(price, microprice)

        trade_normalized = {
            "symbol": symbol,
            "price": price,
            "size": size,
            "timestamp": ts,
            "mid_price": mid_price,
            "spread_bps": spread_bps,
            "imbalance": imbalance,
            "microprice": microprice,
            "trade_over_microprice": trade_over_microprice,
            "is_stale": is_stale,
        }
        return trade_normalized

    def run(self, topics: list[str]):
        if not topics:
            raise ValueError("At least one topic is required to receive stream data")
        consumer = self._consume(topics)

        while True:
            msg = consumer.poll(1)
            if msg is None or msg.error():
                continue
            if msg.topic() == "alpaca_quotes":
                data_quote = msg.value()
                self._set_last_quote(data_quote)
            if msg.topic() == "alpaca_trades":
                data_trade = msg.value()
                if data_trade["symbol"] not in self._cache:
                    continue
                trade_normalized = self._centralize_compute(data_trade)
                self._normalized_trade.produce(
                    topic=ProducerConfig.normalized_trade,
                    key=trade_normalized["symbol"],
                    value=trade_normalized,
                    on_delivery=self._ack,
                )
                self._normalized_trade.poll(0)
                print(
                    f"Trade reçu : {trade_normalized['symbol']} | {trade_normalized['price']} | {trade_normalized['size']} | {trade_normalized['timestamp']} | {trade_normalized['is_stale']}"
                )


def run(topics: list[str]) -> None:
    config = ConsumerConfig()
    consumer = AlpacaKafkaConsumer(config)
    consumer.run(topics)


if __name__ == "__main__":
    run(["alpaca_trades", "alpaca_quotes"])
