import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from alpaca.data.enums import CryptoFeed, DataFeed
from alpaca.data.live.crypto import CryptoDataStream
from confluent_kafka.schema_registry import SchemaRegistryClient

from src.tools.config_utils import load_env, parse_bool, parse_int, redact_config

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_ROOT / ".env"
SCHEMA_TRADE = PROJECT_ROOT / "src/schemas/trades.avsc"
SCHEMA_QUOTE = PROJECT_ROOT / "src/schemas/quotes.avsc"
SCHEMA_SUBJECT_TRADE = "trades_v1"
SCHEMA_SUBJECT_QUOTE = "quotes_v1"
REQUIRED_ENV_KEYS = ("API_KEY_MARKET", "API_SECRET_ALPACA_MARKET")


@dataclass(frozen=True)
class ProducerConfig:
    """
    Configuration for the Alpaca Kafka producers with sane defaults.
    """

    api_key: str
    api_secret: str
    bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    compression: str = "snappy"
    quotes_topic: str = "quotes_v1"
    trades_topic: str = "trades_v1"
    normalized_trade: str = "trades_normalized_v1"
    batch_size: int = 1048576
    min_records_per_batch: int = 10
    max_records_per_batch: int = 200
    max_delay_ms: int = 200
    linger_ms: int = 5
    poll_interval: int = 10
    data_feed: DataFeed = DataFeed.IEX
    crypto_feed: CryptoFeed = CryptoFeed.US
    max_buffer_retries: int = 3
    enable_dead_letter: bool = False
    dead_letter_topic: str = "alpaca_dead_letter"
    dead_letter_use_json: bool = True
    schema_registry_client: SchemaRegistryClient | None = None

    def __post_init__(self) -> None:
        if self.schema_registry_client is None:
            object.__setattr__(
                self,
                "schema_registry_client",
                SchemaRegistryClient({"url": self.schema_registry_url}),
            )

    def validate(self) -> None:
        errors = []
        if self.batch_size <= 0:
            errors.append("batch_size must be > 0")
        if self.min_records_per_batch <= 0:
            errors.append("min_records_per_batch must be > 0")
        if self.max_records_per_batch <= 0:
            errors.append("max_records_per_batch must be > 0")
        if self.min_records_per_batch > self.max_records_per_batch:
            errors.append("min_records_per_batch must be <= max_records_per_batch")
        if self.max_delay_ms < 0:
            errors.append("max_delay_ms must be >= 0")
        if self.linger_ms < 0:
            errors.append("linger_ms must be >= 0")
        if self.poll_interval <= 0:
            errors.append("poll_interval must be > 0")
        if self.max_buffer_retries < 0:
            errors.append("max_buffer_retries must be >= 0")
        if errors:
            raise ValueError("Invalid ProducerConfig: " + "; ".join(errors))

    def to_dict(self) -> dict[str, object]:
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "schema_registry_url": self.schema_registry_url,
            "compression": self.compression,
            "quotes_topic": self.quotes_topic,
            "trades_topic": self.trades_topic,
            "normalized_trade": self.normalized_trade,
            "batch_size": self.batch_size,
            "min_records_per_batch": self.min_records_per_batch,
            "max_records_per_batch": self.max_records_per_batch,
            "max_delay_ms": self.max_delay_ms,
            "linger_ms": self.linger_ms,
            "poll_interval": self.poll_interval,
            "data_feed": str(self.data_feed),
            "crypto_feed": str(self.crypto_feed),
            "max_buffer_retries": self.max_buffer_retries,
            "enable_dead_letter": self.enable_dead_letter,
            "dead_letter_topic": self.dead_letter_topic,
            "dead_letter_use_json": self.dead_letter_use_json,
        }

    @classmethod
    def from_env(cls, env_path: Path = ENV_FILE, **overrides: Any) -> "ProducerConfig":
        env_config = load_env(env_path)
        missing = [key for key in REQUIRED_ENV_KEYS if not env_config.get(key)]
        if missing:
            raise ValueError(
                f"Missing required environment variables: {', '.join(missing)}"
            )

        base_kwargs = {
            "api_key": env_config["API_KEY_MARKET"],
            "api_secret": env_config["API_SECRET_ALPACA_MARKET"],
            "bootstrap_servers": env_config.get(
                "KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers
            ),
            "schema_registry_url": env_config.get(
                "SCHEMA_REGISTRY_URL", cls.schema_registry_url
            ),
            "compression": env_config.get("KAFKA_COMPRESSION", cls.compression),
            "quotes_topic": env_config.get("QUOTES_TOPIC", cls.quotes_topic),
            "trades_topic": env_config.get("TRADES_TOPIC", cls.trades_topic),
            "normalized_trade": env_config.get(
                "NORMALIZED_TRADE_TOPIC", cls.normalized_trade
            ),
            "batch_size": parse_int(env_config, "PRODUCER_BATCH_SIZE", cls.batch_size),
            "min_records_per_batch": parse_int(
                env_config, "PRODUCER_MIN_RECORDS_PER_BATCH", cls.min_records_per_batch
            ),
            "max_records_per_batch": parse_int(
                env_config, "PRODUCER_MAX_RECORDS_PER_BATCH", cls.max_records_per_batch
            ),
            "max_delay_ms": parse_int(
                env_config, "PRODUCER_MAX_DELAY_MS", cls.max_delay_ms
            ),
            "linger_ms": parse_int(env_config, "PRODUCER_LINGER_MS", cls.linger_ms),
            "poll_interval": parse_int(
                env_config, "PRODUCER_POLL_INTERVAL", cls.poll_interval
            ),
            "max_buffer_retries": parse_int(
                env_config, "PRODUCER_MAX_BUFFER_RETRIES", cls.max_buffer_retries
            ),
            "enable_dead_letter": parse_bool(
                env_config, "PRODUCER_ENABLE_DEAD_LETTER", cls.enable_dead_letter
            ),
            "dead_letter_topic": env_config.get(
                "PRODUCER_DEAD_LETTER_TOPIC", cls.dead_letter_topic
            ),
            "dead_letter_use_json": parse_bool(
                env_config,
                "PRODUCER_DEAD_LETTER_USE_JSON",
                cls.dead_letter_use_json,
            ),
        }
        base_kwargs.update(overrides)
        return cls(**base_kwargs)

    def log_effective(self, log: logging.Logger) -> None:
        redacted = redact_config(
            self.to_dict(),
            secrets={"api_key", "api_secret"},
        )
        log.info("Effective producer config", extra={"config": redacted})
