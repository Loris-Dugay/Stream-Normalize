import logging
from dataclasses import dataclass
from pathlib import Path

import redis

from src.consumer.common import ENV_FILE
from src.tools.config_utils import load_env, parse_float, parse_int

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TradeConsumerConfig:
    bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_password: str | None = None
    group_id: str = "alpaca_market_V2"
    auto_offset_reset: str = "earliest"
    trades_topic: str = "trades_v1"
    normalized_trade_topic: str = "trades_normalized_v1"
    staleness_threshold_ms: int = 5000
    poll_timeout_s: int = 1
    db_batch_size: int = 50
    db_flush_interval_s: float = 1.0

    def validate(self) -> None:
        errors = []
        if self.staleness_threshold_ms <= 0:
            errors.append("staleness_threshold_ms must be >= 0")
        if self.poll_timeout_s <= 0:
            errors.append("poll_timeout_s must be > 0")
        if self.db_batch_size <= 0:
            errors.append("db_batch_size must be > 0")
        if self.db_flush_interval_s <= 0:
            errors.append("db_flush_interval_s must be > 0")
        if errors:
            raise ValueError("Invalid TradeConsumerConfig: " + "; ".join(errors))

    def to_dict(self) -> dict[str, object]:
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "schema_registry_url": self.schema_registry_url,
            "redis_host": self.redis_host,
            "redis_port": self.redis_port,
            "redis_password": self.redis_password,
            "group_id": self.group_id,
            "auto_offset_reset": self.auto_offset_reset,
            "trades_topic": self.trades_topic,
            "normalized_trade_topic": self.normalized_trade_topic,
            "staleness_threshold_ms": self.staleness_threshold_ms,
            "poll_timeout_s": self.poll_timeout_s,
            "db_batch_size": self.db_batch_size,
            "db_flush_interval_s": self.db_flush_interval_s,
        }

    def log_effective(self, log: logging.Logger) -> None:
        log.info("Effective trade consumer config", extra={"config": self.to_dict()})

    @classmethod
    def from_env(cls, env_path: Path = ENV_FILE, **overrides):
        env_config = load_env(env_path)
        base_kwargs = {
            "bootstrap_servers": env_config.get(
                "KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers
            ),
            "schema_registry_url": env_config.get(
                "SCHEMA_REGISTRY_URL", cls.schema_registry_url
            ),
            "redis_host": env_config.get("REDIS_HOST", cls.redis_host),
            "redis_port": parse_int(env_config, "REDIS_PORT", cls.redis_port),
            "redis_password": env_config.get("REDIS_PASSWORD", cls.redis_password),
            "group_id": env_config.get("TRADES_CONSUMER_GROUP_ID", cls.group_id),
            "auto_offset_reset": env_config.get(
                "TRADES_CONSUMER_OFFSET_RESET", cls.auto_offset_reset
            ),
            "trades_topic": env_config.get("TRADES_TOPIC", cls.trades_topic),
            "normalized_trade_topic": env_config.get(
                "NORMALIZED_TRADE_TOPIC", cls.normalized_trade_topic
            ),
            "staleness_threshold_ms": parse_int(
                env_config, "TRADES_STALENESS_THRESHOLD_MS", cls.staleness_threshold_ms
            ),
            "poll_timeout_s": parse_int(
                env_config, "TRADES_POLL_TIMEOUT_S", cls.poll_timeout_s
            ),
            "db_batch_size": parse_int(
                env_config, "TRADES_DB_BATCH_SIZE", cls.db_batch_size
            ),
            "db_flush_interval_s": parse_float(
                env_config, "TRADES_DB_FLUSH_INTERVAL_S", cls.db_flush_interval_s
            ),
        }
        base_kwargs.update(overrides)
        return cls(**base_kwargs)


def build_redis(config: TradeConsumerConfig):
    return redis.Redis(
        host=config.redis_host,
        port=config.redis_port,
        password=config.redis_password,
        decode_responses=True,
    )
