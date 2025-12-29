import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import avro.schema
import redis
from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

from src.producer.alpaca_producer import ProducerConfig, build_kafka_producer
from src.tools.config_parser import load_config
from src.tools.db_connector import connect

logger = logging.getLogger(__name__)

if not logger.handlers:
    logging.basicConfig(level=logging.INFO)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_FILE = PROJECT_ROOT / "src/schemas/trades.avsc"
NORMALIZED_SCHEMA = PROJECT_ROOT / "src/schemas/trade_normalize.avsc"
REDIS_PASSWORD = "testpassword"


def _load_schema(schema_path: Path) -> str:
    if not schema_path.exists():
        raise FileNotFoundError(f"Missing Avro schema at {schema_path}")
    schema_str = schema_path.read_text()
    _ = avro.schema.parse(schema_str)
    return schema_str


def _totimestampz(date: int):
    date_ny = datetime.fromtimestamp(date / 1000, tz=ZoneInfo("America/New_York"))
    return date_ny


@dataclass(frozen=True)
class ConsumerConfig:
    bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    redis_host: str = "localhost"
    redis_port: int = 6379
    group_id: str = "alpaca_market_V2"
    auto_offset_reset: str = "earliest"


def build_redis(config: ConsumerConfig):
    return redis.Redis(
        host=config.redis_host,
        port=config.redis_port,
        password=REDIS_PASSWORD,
        decode_responses=True,
    )


def _connect_db():
    config_db = load_config(PROJECT_ROOT / "src/tools/database.ini")
    return connect(config_db)


def _insert_quotes_used(quote_used):
    conn = _connect_db()
    cur = conn.cursor()

    id = quote_used["id"]
    time = _totimestampz(quote_used["timestamp"])
    symbol = quote_used["symbol"]
    bid_price = quote_used["bid_price"]
    ask_price = quote_used["ask_price"]
    bid_size = quote_used["bid_size"]
    ask_size = quote_used["ask_size"]

    cur.execute(
        """
        INSERT INTO quotes_used (id, time, symbol, bid_price, ask_price, bid_size, ask_size)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (id, time, symbol, bid_price, ask_price, bid_size, ask_size),
    )
    conn.commit()


def _insert_trades_normalized(trade_normalized):
    conn = _connect_db()
    cur = conn.cursor()

    id = trade_normalized["id"]
    time = _totimestampz(trade_normalized["timestamp"])
    symbol = trade_normalized["symbol"]
    price = trade_normalized["price"]
    size = trade_normalized["size"]
    mid_price = trade_normalized["mid_price"]
    spread_bps = trade_normalized["spread_bps"]
    imbalance = trade_normalized["imbalance"]
    microprice = trade_normalized["microprice"]
    trade_over_microprice = trade_normalized["trade_over_microprice"]
    is_stale = trade_normalized["is_stale"]

    cur.execute(
        """
        INSERT INTO trades_normalized (id, time, symbol, price, size, mid_price, spread_bps,
        imbalance, microprice, trade_over_microprice, is_stale)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            id,
            time,
            symbol,
            price,
            size,
            mid_price,
            spread_bps,
            imbalance,
            microprice,
            trade_over_microprice,
            is_stale,
        ),
    )

    conn.commit()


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
        self._cache = build_redis(config)

    def _consume(self, topics: list[str]):
        consumer = self._consumer
        consumer.subscribe(topics)
        return consumer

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

    def _get_last_quote(self, symbol: str):
        raw_quote = self._cache.hgetall(f"last:{symbol}")

        return {
            "type": raw_quote["type"],
            "symbol": raw_quote["symbol"],
            "bid_price": float(raw_quote["bid_price"]),
            "ask_price": float(raw_quote["ask_price"]),
            "bid_size": float(raw_quote["bid_size"]),
            "ask_size": float(raw_quote["ask_size"]),
            "timestamp": int(raw_quote["timestamp"]),
            "conditions": json.loads(raw_quote["conditions"]),
            "bid_exchange": raw_quote["bid_exchange"],
            "ask_exchange": raw_quote["ask_exchange"],
            "tape": raw_quote["tape"],
        }

    def _is_stale(self, quote_ts: float, trade_ts: float) -> bool:
        duration_seconds = 5000 / 1000
        return trade_ts - quote_ts > duration_seconds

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

    def _create_id(self, partition, offset):
        date_str = datetime.now().strftime("%Y%m%d")
        id = f"{date_str}_{partition}_{offset}_{uuid.uuid4()}"
        return id

    def _centralize_compute(self, trade, last_quote, partition, offset):
        symbol = trade["symbol"]
        price = trade["price"]
        size = trade["size"]
        ts = trade["timestamp"]

        id = self._create_id(partition, offset)

        is_stale = self._is_stale(last_quote["timestamp"], ts)

        mid_price = self._compute_mid_price(
            last_quote["bid_price"], last_quote["ask_price"]
        )
        spread_bps = self._compute_spread(
            last_quote["bid_price"], last_quote["ask_price"]
        )
        imbalance = self._compute_imbalance(
            last_quote["bid_size"], last_quote["ask_size"]
        )
        microprice = self._compute_microprice(
            last_quote["bid_price"],
            last_quote["ask_price"],
            last_quote["bid_size"],
            last_quote["ask_size"],
        )
        trade_over_microprice = self._compute_trade_over_microprice(price, microprice)

        trade_normalized = {
            "id": id,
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

        quote_used = {
            "id": id,
            "symbol": last_quote["symbol"],
            "bid_price": last_quote["bid_price"],
            "ask_price": last_quote["ask_price"],
            "bid_size": last_quote["bid_size"],
            "ask_size": last_quote["ask_size"],
            "timestamp": last_quote["timestamp"],
        }
        return trade_normalized, quote_used

    def run(self, topics: list[str]):
        if not topics:
            raise ValueError("At least one topic is required to receive stream data")
        consumer = self._consume(topics)

        while True:
            msg = consumer.poll(1)
            if msg is None or msg.error():
                continue
            if msg.topic() == "alpaca_trades":
                partition = msg.partition()
                offset = msg.offset()
                data_trade = msg.value()
                key = f"last:{data_trade['symbol']}"
                exists = self._cache.exists(key)
                if not exists:
                    continue
                last_quote = self._get_last_quote(data_trade["symbol"])
                trade_normalized, quote_used = self._centralize_compute(
                    data_trade, last_quote, partition, offset
                )
                self._normalized_trade.produce(
                    topic=ProducerConfig.normalized_trade,
                    key=trade_normalized["symbol"],
                    value=trade_normalized,
                    on_delivery=self._ack,
                )
                self._normalized_trade.poll(0)
                _insert_trades_normalized(trade_normalized)
                _insert_quotes_used(quote_used)
                print(
                    f"Trade reçu : {trade_normalized['symbol']} | {trade_normalized['price']} | {trade_normalized['size']} | {trade_normalized['timestamp']} | {trade_normalized['is_stale']}"
                )


def run(topics: list[str]) -> None:
    config = ConsumerConfig()
    consumer = AlpacaKafkaConsumer(config)
    consumer.run(topics)


if __name__ == "__main__":
    run(["alpaca_trades"])


## Ajoute les donnée normalize dans la bdd
