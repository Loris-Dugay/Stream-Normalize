"""Benchmark configuration loaded from environment variables."""

import logging
from dataclasses import dataclass
from pathlib import Path

from src.consumer.common import ENV_FILE
from src.tools.config_utils import load_env, parse_float, parse_int

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BenchmarkConfig:
    enabled: bool = True
    report_interval_s: float = 30.0
    persist_to_db: bool = True
    log_to_console: bool = True
    # Standalone runner settings
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_password: str | None = None
    kafka_bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    db_host: str = "localhost"
    db_name: str = "trading_db"
    db_user: str = "trading_user"
    db_password: str = ""
    # Standalone runner: number of iterations for isolated benchmarks
    runner_iterations: int = 1000
    runner_payload_symbols: int = 10

    def validate(self) -> None:
        errors = []
        if self.report_interval_s <= 0:
            errors.append("report_interval_s must be > 0")
        if self.runner_iterations <= 0:
            errors.append("runner_iterations must be > 0")
        if errors:
            raise ValueError("Invalid BenchmarkConfig: " + "; ".join(errors))

    @classmethod
    def from_env(cls, env_path: Path = ENV_FILE, **overrides):
        env = load_env(env_path)
        base = {
            "enabled": env.get("BENCHMARK_ENABLED", "true").lower() == "true",
            "report_interval_s": parse_float(
                env, "BENCHMARK_REPORT_INTERVAL_S", cls.report_interval_s
            ),
            "persist_to_db": env.get("BENCHMARK_PERSIST_TO_DB", "true").lower()
            == "true",
            "log_to_console": env.get("BENCHMARK_LOG_TO_CONSOLE", "true").lower()
            == "true",
            "redis_host": env.get("REDIS_HOST", cls.redis_host),
            "redis_port": parse_int(env, "REDIS_PORT", cls.redis_port),
            "redis_password": env.get("REDIS_PASSWORD", cls.redis_password),
            "kafka_bootstrap_servers": env.get(
                "KAFKA_BOOTSTRAP_SERVERS", cls.kafka_bootstrap_servers
            ),
            "schema_registry_url": env.get(
                "SCHEMA_REGISTRY_URL", cls.schema_registry_url
            ),
            "db_host": env.get("DB_HOST", cls.db_host),
            "db_name": env.get("DB_NAME", cls.db_name),
            "db_user": env.get("DB_USER", cls.db_user),
            "db_password": env.get("DB_PASSWORD", cls.db_password),
            "runner_iterations": parse_int(
                env, "BENCHMARK_RUNNER_ITERATIONS", cls.runner_iterations
            ),
            "runner_payload_symbols": parse_int(
                env, "BENCHMARK_RUNNER_PAYLOAD_SYMBOLS", cls.runner_payload_symbols
            ),
        }
        base.update(overrides)
        return cls(**base)
