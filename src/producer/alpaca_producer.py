import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from datetime import datetime

from alpaca.data.enums import DataFeed
from alpaca.data.live import StockDataStream
import avro.schema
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
SCHEMA_FILE = PROJECT_ROOT / "src/producer/trade.avsc"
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


def quote_to_record(quote: dict[str, Any]) -> dict[str, Any]:
    """
    Create a safe dict with all the info of quote.
    """
    return {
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
        "price": None,
        "size": None,
    }


def trade_to_record(trade: dict[str, Any]) -> dict[str, Any]:
    """
    Create a safe dict with all the info of trade.
    """
    print(
        f"QUOTE {getattr(trade, 'symbol')} PRICE : {getattr(trade, 'price')} SIZE : {_safe_float(getattr(trade, 'size'))}"
    )
    return {
        "symbol": getattr(trade, "symbol"),
        "price": _safe_float(getattr(trade, "price", None)),
        "size": _safe_float(getattr(trade, "size", None)),
        "timestamp": _to_millis(getattr(trade, "timestamp", None)),
        "conditions": list(getattr(trade, "conditions", []) or []),
        "exchange": getattr(trade, "exchange", None),
        "tape": getattr(trade, "tape", None),
        "bid_price": None,
        "ask_price": None,
        "bid_size": None,
        "ask_size": None,
        "bid_exchange": None,
        "ask_exchange": None,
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
    quotes_topic: str = "alpaca_quotes"
    trades_topic: str = "alpaca_trades"
    normalized_trade: str = "normalized_trade"
    data_feed: DataFeed = DataFeed.IEX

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
    schema_registry_client = SchemaRegistryClient({"url": config.schema_registry_url})
    avro_serializer = AvroSerializer(
        schema_registry_client=schema_registry_client, schema_str=schema_str
    )
    return SerializingProducer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "key.serializer": StringSerializer("utf_8"),
            "value.serializer": avro_serializer,
            "acks": "all",
            "retries": 5,
        }
    )


class AlpacaKafkaProducer:
    """
    Stream quotes/trades from Alpaca to Kafka.
    """

    def __init__(
        self,
        config: ProducerConfig,
        schema_path: Path = SCHEMA_FILE,
    ):
        """
        Args:
            config: Configuration Kafka + Alpaca (immuable).
            schema_path: Path to avro schema.
        """
        self._config = config
        self._producer = build_kafka_producer(config, schema_path)

    def _produce(self, topic: str, key: str, value: dict[str, object]) -> None:
        """
        Send one message to Kafka.
        """
        self._producer.produce(topic=topic, key=key, value=value, on_delivery=self._ack)
        self._producer.poll(0)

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
        record = quote_to_record(quote)
        self._produce(self._config.quotes_topic, quote.symbol, record)

    async def on_trade(self, trade: dict[str, Any]) -> None:
        """
        Get a raw Trade from Alpaca, convert it and send it.
        """
        record = trade_to_record(trade)
        self._produce(self._config.trades_topic, trade.symbol, record)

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
        stream.run()


def run(symbols: list[str]) -> None:
    config = ProducerConfig.from_env()
    producer = AlpacaKafkaProducer(config)
    producer.run(symbols)


if __name__ == "__main__":
    run(["AAPL"])
