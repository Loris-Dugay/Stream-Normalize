import logging
from dataclasses import dataclass
from pathlib import Path

import redis

from src.consumer.common import ENV_FILE
from src.tools.config_utils import load_env, parse_int

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class QuoteConsumerConfig:
    bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    redis_host: str = "localhost"
    redis_port: int = 6379
    group_id: str = "alpaca_market"
    quotes_topic: str = "quotes_v1"
    auto_offset_reset: str = "earliest"
    redis_ttl_seconds: int = 3600
    poll_timeout_s: int = 1

    def validate(self) -> None:
        errors = []
        if self.redis_ttl_seconds <= 0:
            errors.append("redis_ttl_seconds must be > 0")
        if self.poll_timeout_s <= 0:
            errors.append("poll_timeout_s must be > 0")
        if errors:
            raise ValueError("Invalid QuoteConsumerConfig: " + "; ".join(errors))

    def to_dict(self) -> dict[str, object]:
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "schema_registry_url": self.schema_registry_url,
            "redis_host": self.redis_host,
            "redis_port": self.redis_port,
            "group_id": self.group_id,
            "auto_offset_reset": self.auto_offset_reset,
            "quotes_topic": self.quotes_topic,
            "redis_ttl_seconds": self.redis_ttl_seconds,
            "poll_timeout_s": self.poll_timeout_s,
        }

    def log_effective(self, log: logging.Logger) -> None:
        log.info("Effective quote consumer config", extra={"config": self.to_dict()})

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
            "group_id": env_config.get("QUOTES_CONSUMER_GROUP_ID", cls.group_id),
            "auto_offset_reset": env_config.get(
                "QUOTES_CONSUMER_OFFSET_RESET", cls.auto_offset_reset
            ),
            "quotes_topic": env_config.get("QUOTES_TOPIC", cls.quotes_topic),
            "redis_ttl_seconds": parse_int(
                env_config, "QUOTES_REDIS_TTL_SECONDS", cls.redis_ttl_seconds
            ),
            "poll_timeout_s": parse_int(
                env_config, "QUOTES_POLL_TIMEOUT_S", cls.poll_timeout_s
            ),
        }
        base_kwargs.update(overrides)
        return cls(**base_kwargs)


def build_redis(config: QuoteConsumerConfig):
    return redis.Redis(
        host=config.redis_host,
        port=config.redis_port,
        password="testpassword",
        decode_responses=True,
    )
