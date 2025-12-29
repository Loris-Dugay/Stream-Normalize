import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from time import time
from typing import Any
from zoneinfo import ZoneInfo

import avro.schema
from alpaca.data.enums import DataFeed
from alpaca.data.live import StockDataStream
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer
from dotenv import dotenv_values

logger = logging.getLogger(__name__)

if not logger.handlers:
    logging.basicConfig(level=logging.INFO)


PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_ROOT / ".env"
SCHEMA_TRADE = PROJECT_ROOT / "src/schemas/trades.avsc"
SCHEMA_QUOTE = PROJECT_ROOT / "src/schemas/quotes.avsc"
REQUIRED_ENV_KEYS = ("API_KEY_MARKET", "API_SECRET_ALPACA_MARKET")


def _safe_float(value: float | int | None) -> float | None:
    return float(value) if value is not None else None


def _to_millis(timestamp: datetime | None) -> int | ValueError:
    if timestamp is None:
        raise ValueError("timestamp is required to build the record")
    return int(timestamp.timestamp() * 1000)


def _load_schema(schema_path: Path) -> str:
    if not schema_path.exists():
        raise FileNotFoundError(f"Missing Avro schema at {schema_path}")
    schema_str = schema_path.read_text()
    _ = avro.schema.parse(schema_str)
    return schema_str


def quote_to_record(quote: dict[str, Any], event_type: str) -> dict[str, Any]:
    """
    Create a safe dict with all the info of quote.
    """
    return {
        "type": event_type,
        "symbol": getattr(quote, "symbol"),
        "bid_price": _safe_float(getattr(quote, "bid_price", None)),
        "ask_price": _safe_float(getattr(quote, "ask_price", None)),
        "bid_size": _safe_float(getattr(quote, "bid_size", None)),
        "ask_size": _safe_float(getattr(quote, "ask_size", None)),
        "timestamp": _to_millis(getattr(quote, "timestamp", None)),
        "conditions": list(getattr(quote, "conditions", []) or []),
        "bid_exchange": getattr(quote, "bid_exchange", None),
        "ask_exchange": getattr(quote, "ask_exchange", None),
        "tape": getattr(quote, "tape", None),
    }


def trade_to_record(trade: dict[str, Any], event_type: str) -> dict[str, Any]:
    """
    Create a safe dict with all the info of trade.
    """
    # print(
    #     f"QUOTE {getattr(trade, 'symbol')} PRICE : {getattr(trade, 'price')} SIZE : {_safe_float(getattr(trade, 'size'))}"
    # )
    return {
        "type": event_type,
        "symbol": getattr(trade, "symbol"),
        "price": _safe_float(getattr(trade, "price", None)),
        "size": _safe_float(getattr(trade, "size", None)),
        "timestamp": _to_millis(getattr(trade, "timestamp", None)),
        "conditions": list(getattr(trade, "conditions", []) or []),
        "exchange": getattr(trade, "exchange", None),
        "tape": getattr(trade, "tape", None),
    }


@dataclass(frozen=True)
class ProducerConfig:
    """
    A class with all the variable linked with the config on the producer.
    Cam be override.
    """

    api_key: str
    api_secret: str
    bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    compression: str = "snappy"
    quotes_topic: str = "alpaca_quotes_V2"
    trades_topic: str = "alpaca_trades"
    normalized_trade: str = "normalized_trade"
    batch_size: int = 1048576
    min_records_per_batch: int = 10
    max_records_per_batch: int = 200
    max_delay_ms: int = 200
    linger_ms: int = 5
    poll_interval: int = 10
    data_feed: DataFeed = DataFeed.IEX
    schema_registry_client: SchemaRegistryClient = SchemaRegistryClient(
        {"url": schema_registry_url}
    )

    @classmethod
    def from_env(cls, env_path: Path = ENV_FILE, **overrides):
        env_config = dotenv_values(env_path)
        if not env_config:
            raise FileNotFoundError(f"No environment file found at {env_path}")

        missing = [key for key in REQUIRED_ENV_KEYS if not env_config.get(key)]
        if missing:
            raise ValueError(
                f"Missing required environment variables: {', '.join(missing)}"
            )

        base_kwargs = {
            "api_key": env_config["API_KEY_MARKET"],
            "api_secret": env_config["API_SECRET_ALPACA_MARKET"],
        }
        base_kwargs.update(overrides)
        return cls(**base_kwargs)


def build_kafka_producer(
    config: ProducerConfig, schema_path: Path
) -> SerializingProducer:
    """
    Build the Kafka producer.
    """
    schema_str = _load_schema(schema_path)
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


class AlpacaKafkaProducer:
    """
    Stream quotes/trades from Alpaca to Kafka.
    """

    def __init__(
        self,
        config: ProducerConfig,
        type: str,
        schema_trade: Path = SCHEMA_TRADE,
        schema_quote: Path = SCHEMA_QUOTE,
    ):
        """
        Args:
            config: Configuration Kafka + Alpaca (immuable).
            schema_trade: Path to avro schema.
        """
        self._config = config
        self._type = type
        now = time()
        self._producers = {
            "trade": {
                "producer": build_kafka_producer(config, schema_trade),
                "count": 0,
                "name": "trade",
            },
            "quote": {
                "producer": build_kafka_producer(config, schema_quote),
                "count": 0,
                "name": "quote",
            },
        }
        self._buffers = {
            "trade": defaultdict(
                lambda: {
                    "records": [],
                    "last_flush": now,
                    "topic": self._config.trades_topic,
                }
            ),
            "quote": defaultdict(
                lambda: {
                    "records": [],
                    "last_flush": now,
                    "topic": self._config.quotes_topic,
                }
            ),
        }

    def _produce(
        self, producer_key: str, topic: str, key: str, value: dict[str, object]
    ) -> None:
        """
        Send one message to Kafka.
        """
        producer_entry = self._producers[producer_key]
        producer = producer_entry["producer"]
        try:
            producer.produce(topic=topic, key=key, value=value, on_delivery=self._ack)
            producer_entry["count"] += 1

            if producer_entry["count"] % self._config.poll_interval == 0:
                producer.poll(0)
        except BufferError:
            logger.warning(
                "Producer buffer full for %s messages, flushing...",
                producer_entry["name"],
            )
            producer.poll(1)
            self._produce(producer_key, topic, key, value)

    def _flush_batch(self, producer_key: str, symbol: str) -> None:
        buffer = self._buffers[producer_key][symbol]
        if not buffer["records"]:
            return

        batch_payload = {
            "batch_type": f"{self._type}_{producer_key}",
            "batch_ts": _to_millis(datetime.now(ZoneInfo("America/New_York"))),
            "count": len(buffer["records"]),
            "events": list(buffer["records"]),
        }
        self._produce(
            producer_key,
            buffer["topic"],
            f"{self._type}_{producer_key}",
            batch_payload,
        )
        buffer["records"].clear()
        buffer["last_flush"] = time()

    def _queue_record(
        self, producer_key: str, symbol: str, record: dict[str, Any]
    ) -> None:
        buffers = self._buffers[producer_key]
        buffer = buffers[symbol]
        buffer["records"].append(record)
        time_since_flush = time() - buffer["last_flush"]

        if len(buffer["records"]) >= self._config.max_records_per_batch:
            self._flush_batch(producer_key, symbol)
            return
        if time_since_flush * 1000 >= self._config.max_delay_ms:
            self._flush_batch(producer_key, symbol)
            return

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

    async def on_quote(self, quote: dict[str, Any]) -> None:
        """
        Get a raw Quote from Alpaca, convert it and send it.
        """
        record = quote_to_record(quote, self._type)
        self._queue_record("quote", record["symbol"], record)

    async def on_trade(self, trade: dict[str, Any]) -> None:
        """
        Get a raw Trade from Alpaca, convert it and send it.
        """
        record = trade_to_record(trade, self._type)
        self._produce("trade", self._config.trades_topic, record["symbol"], record)

    def run(self, symbols: list[str]) -> None:
        """
        Start to get data from Alpaca based on symbols given.
        """
        if not symbols:
            raise ValueError("At least one symbol is required to stream data")

        stream = StockDataStream(
            self._config.api_key,
            self._config.api_secret,
            feed=self._config.data_feed,
        )
        stream.subscribe_quotes(self.on_quote, *symbols)
        stream.subscribe_trades(self.on_trade, *symbols)

        logger.info(
            "Streaming %s to Kafka (quotes=%s, trades=%s)",
            ", ".join(symbols),
            self._config.quotes_topic,
            self._config.trades_topic,
        )
        try:
            stream.run()
        except KeyboardInterrupt:
            logger.info("Stopping stream")
        finally:
            logger.info("Flushing remaining messages")
            for stream_type, buffers in self._buffers.items():  # quote / trade
                for symbol in list(buffers.keys()):
                    self._flush_batch(stream_type, symbol)
            for producer_key, producer_entry in self._producers.items():
                remaining_msg = producer_entry["producer"].flush(timeout=10)
                if remaining_msg > 0:
                    logger.warning(
                        "%s producer: %s messages could not be delivered",
                        producer_key,
                        remaining_msg,
                    )
            logger.info("Producers closed")


def run(symbols: list[str], type: str) -> None:
    # gere les différents type style OptionsFeed et CryptoFeed
    config = ProducerConfig.from_env()
    if type == "stock":
        producer = AlpacaKafkaProducer(config, type)
        producer.run(symbols)


if __name__ == "__main__":
    run(["AAPL", "TSLA"], "stock")
