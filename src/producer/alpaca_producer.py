import json
import logging
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from time import time
from typing import Any
from zoneinfo import ZoneInfo

from alpaca.data.live import CryptoDataStream, StockDataStream
from confluent_kafka import SerializingProducer
from confluent_kafka.serialization import StringSerializer

from src.producer.config import (
    SCHEMA_QUOTE,
    SCHEMA_SUBJECT_QUOTE,
    SCHEMA_SUBJECT_TRADE,
    SCHEMA_TRADE,
    ProducerConfig,
)
from src.producer.kafka_helpers import build_kafka_producer, register_schema_subject
from src.producer.metrics_tracker import MetricsTracker
from src.producer.records import quote_to_record, to_millis, trade_to_record
from src.tools.loggin_utils import configure_logging
from src.tools.metrics import PeriodicMetricsLogger

configure_logging()
logger = logging.getLogger(__name__)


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
        register_schema_subject(config, SCHEMA_SUBJECT_TRADE, schema_trade)
        register_schema_subject(config, SCHEMA_SUBJECT_QUOTE, schema_quote)
        now = time()
        self._metrics = MetricsTracker(logger)
        self._metrics_logger = PeriodicMetricsLogger(
            "alpaca_producer", logger, interval_s=15
        )
        self._dead_letter_producer = (
            self._build_dead_letter_producer() if config.enable_dead_letter else None
        )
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

    @staticmethod
    def _json_serializer(value: dict[str, Any], _ctx) -> bytes:
        return json.dumps(value).encode("utf-8")

    def _build_dead_letter_producer(self) -> SerializingProducer:
        if not self._config.dead_letter_use_json:
            logger.warning(
                "dead_letter_use_json is disabled, but no Avro schema is provided. Falling back to JSON serializer."
            )
        logger.info(
            "Initializing dead letter producer (topic=%s, json=%s)",
            self._config.dead_letter_topic,
            self._config.dead_letter_use_json,
        )
        return SerializingProducer(
            {
                "bootstrap.servers": self._config.bootstrap_servers,
                "key.serializer": StringSerializer("utf_8"),
                "value.serializer": self._json_serializer,
                "compression.type": self._config.compression,
                "acks": "all",
            }
        )

    def _produce(
        self, producer_key: str, topic: str, key: str, value: dict[str, object]
    ) -> None:
        """
        Send one message to Kafka.
        """
        producer_entry = self._producers[producer_key]
        producer = producer_entry["producer"]
        attempts = 0
        start_time = time()
        while True:
            attempts += 1
            try:
                producer.produce(
                    topic=topic, key=key, value=value, on_delivery=self._ack
                )
                producer_entry["count"] += 1
                self._metrics_logger.increment("produced_messages")

                if producer_entry["count"] % self._config.poll_interval == 0:
                    producer.poll(0)

                elapsed_ms = (time() - start_time) * 1000
                self._metrics.record_latency(producer_key, elapsed_ms)
                self._metrics_logger.observe("produce_latency_ms", elapsed_ms)
                self._metrics_logger.report_if_needed()
                return
            except BufferError:
                self._metrics.record_error(
                    "buffer_error", producer=producer_entry["name"], attempt=attempts
                )
                self._metrics_logger.increment("buffer_errors")
                logger.warning(
                    "Producer buffer full, flushing",
                    extra={
                        "producer": producer_entry["name"],
                        "attempt": attempts,
                        "max_retries": self._config.max_buffer_retries,
                        "topic": topic,
                        "key": key,
                    },
                )
                producer.poll(1)
                if attempts >= self._config.max_buffer_retries:
                    self._metrics_logger.increment("buffer_retries_exhausted")
                    logger.error(
                        "Max buffer retries reached, sending to dead letter if enabled",
                        extra={
                            "producer": producer_entry["name"],
                            "topic": topic,
                            "key": key,
                        },
                    )
                    self._handle_dead_letter(topic, key, value, "BufferError")
                    return
            except Exception as exc:
                self._metrics.record_error(
                    "produce_exception",
                    producer=producer_entry["name"],
                    attempt=attempts,
                    exc_type=type(exc).__name__,
                )
                self._metrics_logger.increment("produce_errors")
                logger.exception(
                    "Error producing message",
                    extra={
                        "producer": producer_entry["name"],
                        "attempt": attempts,
                        "topic": topic,
                        "key": key,
                        "error": str(exc),
                    },
                )
                self._handle_dead_letter(topic, key, value, str(exc))
                return

    def _flush_batch(self, producer_key: str, symbol: str) -> None:
        buffer = self._buffers[producer_key][symbol]
        if not buffer["records"]:
            return

        batch_payload = {
            "batch_type": f"{self._type}_{producer_key}",
            "batch_ts": to_millis(datetime.now(ZoneInfo("America/New_York"))),
            "count": len(buffer["records"]),
            "events": list(buffer["records"]),
        }
        self._produce(
            producer_key,
            buffer["topic"],
            f"{self._type}_{producer_key}",
            batch_payload,
        )
        self._metrics.record_batch(producer_key, len(batch_payload["events"]), symbol)
        self._metrics_logger.increment("flushed_batches")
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
        logger.error(
            "Delivered message",
            extra={
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "key": msg.key(),
            },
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

    def _handle_dead_letter(
        self, failed_topic: str, failed_key: str, value: dict[str, Any], reason: str
    ) -> None:
        payload = {
            "failed_topic": failed_topic,
            "failed_key": failed_key,
            "reason": reason,
            "timestamp": to_millis(datetime.now(ZoneInfo("America/New_York"))),
            "payload": value,
        }
        if not self._dead_letter_producer:
            logger.error(
                "Dropping record after retries exhausted (dead letter disabled)",
                extra={"topic": failed_topic, "reason": reason},
            )
            self._metrics.record_error(
                "dropped_record", topic=failed_topic, reason=reason
            )
            return

        try:
            self._dead_letter_producer.produce(
                topic=self._config.dead_letter_topic,
                key=failed_key,
                value=payload,
                on_delivery=self._ack,
            )
            self._dead_letter_producer.poll(0)
            self._metrics.record_error("dead_letter_sent", topic=failed_topic)
        except BufferError:
            self._metrics.record_error(
                "dead_letter_buffer_error", topic=self._config.dead_letter_topic
            )
            logger.warning(
                "Dead letter buffer is full, attempting to flush (topic=%s)",
                self._config.dead_letter_topic,
            )
            self._dead_letter_producer.poll(1)
        except Exception as exc:  # noqa: BLE001
            self._metrics.record_error(
                "dead_letter_failure",
                topic=self._config.dead_letter_topic,
                exc_type=type(exc).__name__,
            )
            logger.exception(
                "Failed to send record to dead letter topic %s: %s",
                self._config.dead_letter_topic,
                exc,
            )

    def _build_stream(self) -> CryptoDataStream | StockDataStream:
        if self._type == "stock":
            return StockDataStream(
                self._config.api_key,
                self._config.api_secret,
                feed=self._config.data_feed,
            )
        if self._type == "crypto":
            return CryptoDataStream(
                self._config.api_key,
                self._config.api_secret,
            )
        raise ValueError(f"Unsupported stream type {self._type}")

    def run(self, symbols: list[str]) -> None:
        """
        Start to get data from Alpaca based on symbols given.
        """
        if not symbols:
            raise ValueError("At least one symbol is required to stream data")

        stream = self._build_stream()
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
            if self._dead_letter_producer:
                remaining_dead_letters = self._dead_letter_producer.flush(timeout=10)
                if remaining_dead_letters > 0:
                    logger.warning(
                        "dead_letter producer: %s messages could not be delivered",
                        remaining_dead_letters,
                    )
            self._metrics_logger.flush()
            logger.info("Producers closed")


def run(symbols: list[str], type: str) -> None:
    config = ProducerConfig.from_env()
    config.validate()
    config.log_effective(logger)
    if type not in {"stock", "crypto"}:
        raise ValueError(f"Unspported stream type {type}")
    producer = AlpacaKafkaProducer(config, type)
    producer.run(symbols)


if __name__ == "__main__":
    run(["AAPL", "TSLA"], "stock")
    # run(["BTC/USD", "ETH/USD"], "crypto")
