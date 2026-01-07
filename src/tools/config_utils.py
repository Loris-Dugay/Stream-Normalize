import os
from pathlib import Path
from typing import Any

from dotenv import dotenv_values


def load_env(env_path: Path) -> dict[str, str]:
    env_values = dotenv_values(env_path) if env_path.exists() else {}
    merged = {**env_values, **os.environ}
    return {k: str(v) for k, v in merged.items() if v is not None}


def parse_int(env: dict[str, str], key: str, default: int) -> int:
    value = env.get(key)
    if value is None or value == "":
        return default
    try:
        return int(value)
    except ValueError as exc:  # pragma: no cover - validation path
        raise ValueError(f"Invalid int for {key}: {value}") from exc


def parse_float(env: dict[str, str], key: str, default: float) -> float:
    value = env.get(key)
    if value is None or value == "":
        return default
    try:
        return float(value)
    except ValueError as exc:  # pragma: no cover - validation path
        raise ValueError(f"Invalid float for {key}: {value}") from exc


def parse_bool(env: dict[str, str], key: str, default: bool) -> bool:
    value = env.get(key)
    if value is None or value == "":
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "y", "on"}:
        return True
    if normalized in {"0", "false", "no", "n", "off"}:
        return False
    raise ValueError(f"Invalid bool for {key}: {value}")


def redact_config(config: dict[str, Any], secrets: set[str]) -> dict[str, Any]:
    return {key: ("***" if key in secrets else value) for key, value in config.items()}
