import json
import logging
import signal
import time
import uuid
from ast import ExceptHandler
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from threading import Event
from time import perf_counter
from typing import Any, List, Tuple
from zoneinfo import ZoneInfo

import redis
from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

from src.producer.alpaca_producer import ENV_FILE, ProducerConfig, build_kafka_producer
from src.tools.config_parser import load_config
from src.tools.config_utils import load_env, parse_float, parse_int
from src.tools.db_connector import connect, get_connection
from src.tools.loggin_utils import configure_logging
from src.tools.metrics import PeriodicMetricsLogger
from src.tools.schema_registry import (
    ensure_schema_compatibility,
    load_schema,
    schema_subject_name,
)

configure_logging()

logger = logging.getLogger(__name__)


PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_ROOT / ".env"
SCHEMA_FILE = PROJECT_ROOT / "src/schemas/trades.avsc"
NORMALIZED_SCHEMA = PROJECT_ROOT / "src/schemas/trade_normalize.avsc"
SCHEMA_SUBJECT_TRADES = "trades_v1"
SCHEMA_SUBJECT_NORMALIZED = "trades_normalized_v1"
REDIS_PASSWORD = "testpassword"


# def _load_schema(schema_path: Path) -> str:
#     if not schema_path.exists():
#         raise FileNotFoundError(f"Missing Avro schema at {schema_path}")
#     schema_str = schema_path.read_text()
#     _ = avro.schema.parse(schema_str)
#     return schema_str


def _register_schema_subject(
    client: SchemaRegistryClient, subject_name: str, schema_path: Path
) -> None:
    schema_str = load_schema(schema_path)
    full_name = schema_subject_name(schema_str)
    if full_name != subject_name:
        logger.warning(
            "Schema subject mismatch (expected=%s actual=%s)",
            subject_name,
            full_name,
        )
    ensure_schema_compatibility(client, subject_name, schema_str)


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
            raise ValueError("Invalid ConsumerConfig: " + "; ".join(errors))

    def to_dict(self) -> dict[str, object]:
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "schema_registry_url": self.schema_registry_url,
            "redis_host": self.redis_host,
            "redis_port": self.redis_port,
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


def build_redis(config: ConsumerConfig):
    return redis.Redis(
        host=config.redis_host,
        port=config.redis_port,
        password=REDIS_PASSWORD,
        decode_responses=True,
    )


class TradeBatchWriter:
    def __init__(self, batch_size: int = 50, flush_interval_s: float = 1.0):
        self._batch: List[Tuple[dict[str, Any], dict[str, Any]]] = []
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.insert_failures = 0
        self.last_flush_latency_ms: float | None = None
        self._last_flush = perf_counter()

    def enqueue(self, trade_normalized: dict[str, Any], quote_used: dict[str, Any]):
        self._batch.append((trade_normalized, quote_used))
        self.flush()

    def flush(self, force: bool = False) -> None:
        if not self._batch:
            return
        now = perf_counter()
        if not force and len(self._batch) < self.batch_size:
            if now - self._last_flush < self.flush_interval_s:
                return

        start_time = now
        try:
            with get_connection() as conn:
                with conn.cursor() as cur:
                    for trade_normalized, quote_used in self._batch:
                        self._insert_trade(cur, trade_normalized)
                        self._insert_quote(cur, quote_used)
                conn.commit()
            self.last_flush_latency_ms = (perf_counter() - start_time) * 1000
            logger.info(
                "Flushed %s trade rows (%.2f ms)",
                len(self._batch),
                self.last_flush_latency_ms,
            )
            self._last_flush = perf_counter()
        except Exception as exc:
            self.insert_failures += len(self._batch)
            logger.exception(
                "Failed to flush %s trades/quotes batch: %s", len(self._batch), exc
            )
            # Keep batch for retry on next enqueue.
        else:
            self._batch.clear()

    def _insert_quote(self, cursor, quote_used: dict[str, Any]) -> None:
        cursor.execute(
            """
            INSERT INTO quotes_used (id, time, symbol, bid_price, ask_price, bid_size, ask_size)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                quote_used["id"],
                _totimestampz(quote_used["timestamp"]),
                quote_used["symbol"],
                quote_used["bid_price"],
                quote_used["ask_price"],
                quote_used["bid_size"],
                quote_used["ask_size"],
            ),
        )

    def _insert_trade(self, cursor, trade_normalized: dict[str, Any]) -> None:
        cursor.execute(
            """
            INSERT INTO trades_normalized (id, time, symbol, price, size, mid_price, spread_bps,
            imbalance, microprice, trade_over_microprice, is_stale)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                trade_normalized["id"],
                _totimestampz(trade_normalized["timestamp"]),
                trade_normalized["symbol"],
                trade_normalized["price"],
                trade_normalized["size"],
                trade_normalized["mid_price"],
                trade_normalized["spread_bps"],
                trade_normalized["imbalance"],
                trade_normalized["microprice"],
                trade_normalized["trade_over_microprice"],
                trade_normalized["is_stale"],
            ),
        )


def build_kafka_consumer(
    config: ConsumerConfig, schema_path: Path
) -> DeserializingConsumer:
    schema_str = load_schema(schema_path)
    schema_registry = SchemaRegistryClient({"url": config.schema_registry_url})
    deserializer = AvroDeserializer(
        schema_registry_client=schema_registry, schema_str=schema_str
    )
    return DeserializingConsumer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "group.id": config.group_id,
            "auto.offset.reset": config.auto_offset_reset,
            "enable.auto.commit": False,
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
        schema_registry = SchemaRegistryClient({"url": config.schema_registry_url})
        _register_schema_subject(schema_registry, SCHEMA_SUBJECT_TRADES, schema_path)
        _register_schema_subject(
            schema_registry, SCHEMA_SUBJECT_NORMALIZED, normalized_schema
        )
        self._consumer = build_kafka_consumer(config, schema_path)
        self._normalized_trade = build_kafka_producer(
            ProducerConfig.from_env(), normalized_schema
        )
        self._cache = build_redis(config)
        self._db_config = load_config(PROJECT_ROOT / "src/tools/database.ini")
        self._pool = connect(self._db_config)
        self._db_writer = TradeBatchWriter(
            batch_size=config.db_batch_size,
            flush_interval_s=config.db_flush_interval_s,
        )
        self._stop_event = Event()
        self._metrics = PeriodicMetricsLogger("trades_consumer", logger, interval_s=15)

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
            logger.error(
                "Kafka delivery failed",
                extra={
                    "topic": msg.topic() if msg else None,
                    "partition": msg.partition() if msg else None,
                    "offset": msg.offset() if msg else None,
                    "error": str(err),
                },
            )
            return
        logger.debug(
            "Delivered message",
            extra={
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "key": msg.key(),
            },
        )

    def _get_last_quote(self, symbol: str):
        raw_quote = self._cache.hgetall(f"last:{symbol}")

        required_fields = {
            "type",
            "symbol",
            "bid_price",
            "ask_price",
            "bid_size",
            "ask_size",
            "timestamp",
            "conditions",
            "bid_exchange",
            "ask_exchange",
            "tape",
        }

        missing_fields = required_fields.difference(raw_quote)
        if missing_fields:
            logger.warning(
                "Skipping trade for %s: quote cache missing fields: %s",
                symbol,
                ", ".join(sorted(missing_fields)),
            )
            self._metrics.increment("quote_cache_miss")
            return None

        try:
            result = {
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
            self._metrics.increment("quote_cache_hit")
            return result
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            logger.warning(
                "Skipping trade for %s: invalid quote cache values (%s)",
                symbol,
                exc,
            )
            self._metrics.increment("quote_cache_miss")
            return None

    def _is_stale(self, symbol: str, quote_ts: float, trade_ts: float) -> bool:
        threshold_seconds = self._config.staleness_threshold_ms / 1000
        quote_age = trade_ts - quote_ts
        is_stale = quote_age > threshold_seconds
        if is_stale:
            logger.info(
                "Quote for %s considered stale (age: %.3fs, threshold: %.3fs)",
                symbol,
                quote_age,
                threshold_seconds,
            )
        return is_stale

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

    def _handle_signal(self, signum, _frame) -> None:
        logger.info("Received signal %s, shutting down trade consumer", signum)
        self._stop_event.set()

    def _commit_offset(self, msg) -> None:
        try:
            self._consumer.commit(message=msg, asynchronous=False)
        except Exception as err:  # pragma: no cover - logging path
            logger.error(
                "Failed to commit offset",
                extra={
                    "topic": msg.topic() if msg else None,
                    "partition": msg.partition() if msg else None,
                    "offset": msg.offset() if msg else None,
                    "error": str(err),
                },
            )
            self._metrics.increment("commit_errors")

    def _centralize_compute(self, trade, last_quote, partition, offset):
        symbol = trade["symbol"]
        price = trade["price"]
        size = trade["size"]
        ts = trade["timestamp"]

        id = self._create_id(partition, offset)

        is_stale = self._is_stale(symbol, last_quote["timestamp"], ts)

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

        signal.signal(signal.SIGINT, self._handle_signal)
        signal.signal(signal.SIGTERM, self._handle_signal)

        backoff_seconds = 1

        try:
            while not self._stop_event.is_set():
                try:
                    msg = consumer.poll(self._config.poll_timeout_s)
                except Exception as err:
                    logger.exception("Error polling Kafka for trades: %s", err)
                    self._metrics.increment("poll_errors")
                    time.sleep(backoff_seconds)
                    backoff_seconds = min(backoff_seconds * 2, 30)
                    continue

                backoff_seconds = 1

                if msg is None:
                    continue
                if msg.error():
                    logger.warning(
                        "Kafka trade consumer error",
                        extra={
                            "topic": msg.topic(),
                            "partition": msg.partition(),
                            "offset": msg.offset(),
                            "error": str(msg.error()),
                        },
                    )
                    self._metrics.increment("consumer_errors")
                    continue
                if msg.topic() == self._config.trades_topic:
                    partition = msg.partition()
                    offset = msg.offset()
                    data_trade = msg.value()
                    timestamp_ms = msg.timestamp()[1] if msg.timestamp() else None
                    lag_ms = (
                        int(time.time() * 1000) - timestamp_ms
                        if timestamp_ms is not None
                        else None
                    )
                    self._metrics.increment("trades_consumed")
                    if lag_ms is not None:
                        self._metrics.observe("consumer_lag_ms", lag_ms)
                    key = f"last:{data_trade['symbol']}"
                    exists = self._cache.exists(key)
                    if not exists:
                        self._metrics.increment("quote_cache_miss")
                        logger.warning(
                            "No cached quote for trade",
                            extra={
                                "symbol": data_trade["symbol"],
                                "topic": msg.topic(),
                                "partition": partition,
                                "offset": offset,
                            },
                        )
                        self._commit_offset(msg)
                        continue
                    last_quote = self._get_last_quote(data_trade["symbol"])
                    if last_quote is None:
                        self._commit_offset(msg)
                        continue
                    trade_normalized, quote_used = self._centralize_compute(
                        data_trade, last_quote, partition, offset
                    )
                    self._normalized_trade.produce(
                        topic=self._config.normalized_trade_topic,
                        key=trade_normalized["symbol"],
                        value=trade_normalized,
                        on_delivery=self._ack,
                    )
                    self._normalized_trade.poll(0)
                    try:
                        self._db_writer.enqueue(trade_normalized, quote_used)
                    except Exception:
                        logger.exception(
                            "Failed to enqueue db writes for symbols %s",
                            data_trade["symbol"],
                        )
                    # print(
                    #     f"Trade reçu : {trade_normalized['symbol']} | {trade_normalized['price']} | {trade_normalized['size']} | {trade_normalized['timestamp']} | {trade_normalized['is_stale']}"
                    # )
                    logger.info(
                        "Processed trade",
                        extra={
                            "symbol": trade_normalized["symbol"],
                            "topic": msg.topic(),
                            "partition": partition,
                            "offset": offset,
                            "lag_ms": lag_ms,
                            "is_stale": trade_normalized["is_stale"],
                        },
                    )
                    self._commit_offset(msg)
                    self._metrics.report_if_needed()
        finally:
            try:
                self._db_writer.flush(force=True)
            except Exception as err:
                logger.error("Error flushing db writer: %s", err)
            try:
                remaining = self._normalized_trade.flush(timeout=10)
                if remaining:
                    logger.warning("Trade producer flush left %s messages", remaining)
            except Exception as err:  # pragma: no cover - logging path
                logger.error("Error flushing trade producer: %s", err)
            try:
                self._consumer.close()
            except Exception as err:  # pragma: no cover - logging path
                logger.error("Error closing trade consumer: %s", err)
            try:
                self._cache.close()
            except Exception as err:  # pragma: no cover - logging path
                logger.error("Error closing Redis cache: %s", err)
                self._metrics.flush()


def run(topics: list[str]) -> None:
    config = ConsumerConfig.from_env()
    config.validate()
    config.log_effective(logger)
    consumer = AlpacaKafkaConsumer(config)
    consumer.run(topics)


if __name__ == "__main__":
    run([ConsumerConfig.trades_topic])
