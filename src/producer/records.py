from datetime import datetime
from typing import Any


def safe_float(value: float | int | None) -> float | None:
    return float(value) if value is not None else None


def to_millis(timestamp: datetime | None) -> int:
    if timestamp is None:
        raise ValueError("timestamp is required to build the record")
    return int(timestamp.timestamp() * 1000)


def quote_to_record(quote: dict[str, Any], event_type: str) -> dict[str, Any]:
    """
    Normalize an Alpaca quote object into a serializable payload.
    """
    return {
        "type": event_type,
        "symbol": getattr(quote, "symbol"),
        "bid_price": safe_float(getattr(quote, "bid_price", None)),
        "ask_price": safe_float(getattr(quote, "ask_price", None)),
        "bid_size": safe_float(getattr(quote, "bid_size", None)),
        "ask_size": safe_float(getattr(quote, "ask_size", None)),
        "timestamp": to_millis(getattr(quote, "timestamp", None)),
        "conditions": list(getattr(quote, "conditions", []) or []),
        "bid_exchange": getattr(quote, "bid_exchange", None),
        "ask_exchange": getattr(quote, "ask_exchange", None),
        "tape": getattr(quote, "tape", None),
    }


def trade_to_record(trade: dict[str, Any], event_type: str) -> dict[str, Any]:
    """
    Normalize an Alpaca trade object into a serializable payload.
    """
    return {
        "type": event_type,
        "symbol": getattr(trade, "symbol"),
        "price": safe_float(getattr(trade, "price", None)),
        "size": safe_float(getattr(trade, "size", None)),
        "timestamp": to_millis(getattr(trade, "timestamp", None)),
        "conditions": list(getattr(trade, "conditions", []) or []),
        "exchange": getattr(trade, "exchange", None),
        "tape": getattr(trade, "tape", None),
    }
