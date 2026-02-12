"""
Standalone benchmark runner for isolated component testing.

Run with:
    python -m src.benchmark.runner [--component redis|kafka|db|all]

Exercises each infrastructure component independently so you can measure
raw latency without the overhead of the full pipeline.
"""

import argparse
import json
import logging
import sys
import time
from statistics import mean, median, quantiles
from time import perf_counter
from typing import List

from src.benchmark.config import BenchmarkConfig
from src.tools.loggin_utils import configure_logging

configure_logging()
logger = logging.getLogger(__name__)


def _print_stats(label: str, latencies_ms: List[float]) -> dict:
    """Print and return a stats summary dict for a list of latency values."""
    if not latencies_ms:
        logger.warning("No samples for %s", label)
        return {}
    latencies_ms.sort()
    p99_idx = max(0, int(len(latencies_ms) * 0.99) - 1)
    stats = {
        "label": label,
        "count": len(latencies_ms),
        "min_ms": round(latencies_ms[0], 4),
        "max_ms": round(latencies_ms[-1], 4),
        "avg_ms": round(mean(latencies_ms), 4),
        "median_ms": round(median(latencies_ms), 4),
        "p99_ms": round(latencies_ms[p99_idx], 4),
    }
    logger.info("benchmark_result.%s", label, extra=stats)
    print(f"\n{'=' * 60}")
    print(f"  {label}")
    print(f"{'=' * 60}")
    for k, v in stats.items():
        if k != "label":
            print(f"  {k:>12s}: {v}")
    return stats


# ── Redis benchmarks ─────────────────────────────────────────────────────

def bench_redis(config: BenchmarkConfig) -> dict:
    import redis as redis_lib

    r = redis_lib.Redis(
        host=config.redis_host,
        port=config.redis_port,
        password=config.redis_password,
        decode_responses=True,
    )
    r.ping()

    n = config.runner_iterations
    symbols = [f"BENCH_{i}" for i in range(config.runner_payload_symbols)]

    sample_quote = {
        "type": "stock",
        "symbol": "",
        "bid_price": "150.25",
        "ask_price": "150.35",
        "bid_size": "1000.0",
        "ask_size": "500.0",
        "timestamp": str(int(time.time() * 1000)),
        "conditions": json.dumps(["R"]),
        "bid_exchange": "BATS",
        "ask_exchange": "NYSE",
        "tape": "A",
    }

    # ── HSET benchmark ──
    write_lats: List[float] = []
    for i in range(n):
        sym = symbols[i % len(symbols)]
        payload = {**sample_quote, "symbol": sym}
        key = f"bench:last:{sym}"
        t0 = perf_counter()
        r.hset(key, mapping=payload)
        write_lats.append((perf_counter() - t0) * 1000)

    write_stats = _print_stats("redis_hset", write_lats)

    # ── HGETALL benchmark ──
    read_lats: List[float] = []
    for i in range(n):
        sym = symbols[i % len(symbols)]
        key = f"bench:last:{sym}"
        t0 = perf_counter()
        r.hgetall(key)
        read_lats.append((perf_counter() - t0) * 1000)

    read_stats = _print_stats("redis_hgetall", read_lats)

    # ── EXISTS benchmark ──
    exists_lats: List[float] = []
    for i in range(n):
        sym = symbols[i % len(symbols)]
        key = f"bench:last:{sym}"
        t0 = perf_counter()
        r.exists(key)
        exists_lats.append((perf_counter() - t0) * 1000)

    exists_stats = _print_stats("redis_exists", exists_lats)

    # ── Pipeline benchmark (HSET + EXPIRE batched) ──
    pipe_lats: List[float] = []
    for i in range(n):
        sym = symbols[i % len(symbols)]
        payload = {**sample_quote, "symbol": sym}
        key = f"bench:last:{sym}"
        t0 = perf_counter()
        pipe = r.pipeline(transaction=False)
        pipe.hset(key, mapping=payload)
        pipe.expire(key, 3600)
        pipe.execute()
        pipe_lats.append((perf_counter() - t0) * 1000)

    pipe_stats = _print_stats("redis_pipeline_hset_expire", pipe_lats)

    # Cleanup
    for sym in symbols:
        r.delete(f"bench:last:{sym}")
    r.close()

    return {
        "redis_hset": write_stats,
        "redis_hgetall": read_stats,
        "redis_exists": exists_stats,
        "redis_pipeline": pipe_stats,
    }


# ── Kafka consumer benchmark ────────────────────────────────────────────

def bench_kafka(config: BenchmarkConfig) -> dict:
    from confluent_kafka import Consumer, Producer

    topic = "__benchmark_latency_test"
    n = config.runner_iterations

    # ── Producer: seed messages ──
    producer = Producer({
        "bootstrap.servers": config.kafka_bootstrap_servers,
        "linger.ms": 0,
        "acks": "all",
    })

    produce_lats: List[float] = []
    for i in range(n):
        payload = json.dumps({
            "seq": i,
            "ts_ms": time.time() * 1000,
        }).encode()
        t0 = perf_counter()
        producer.produce(topic, value=payload, key=str(i))
        producer.poll(0)
        produce_lats.append((perf_counter() - t0) * 1000)
    producer.flush(timeout=10)

    produce_stats = _print_stats("kafka_produce", produce_lats)

    # ── Consumer: poll & measure ──
    consumer = Consumer({
        "bootstrap.servers": config.kafka_bootstrap_servers,
        "group.id": "__benchmark_runner",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])

    poll_lats: List[float] = []
    e2e_lats: List[float] = []
    consumed = 0
    empty_polls = 0

    while consumed < n and empty_polls < 50:
        t0 = perf_counter()
        msg = consumer.poll(1.0)
        poll_ms = (perf_counter() - t0) * 1000

        if msg is None or msg.error():
            empty_polls += 1
            continue

        empty_polls = 0
        consumed += 1
        poll_lats.append(poll_ms)

        try:
            body = json.loads(msg.value())
            produce_ts = body.get("ts_ms")
            if produce_ts:
                e2e_lats.append(time.time() * 1000 - produce_ts)
        except (json.JSONDecodeError, TypeError):
            pass

    consumer.close()

    poll_stats = _print_stats("kafka_consumer_poll", poll_lats)
    e2e_kafka_stats = _print_stats("kafka_produce_to_consume", e2e_lats)

    return {
        "kafka_produce": produce_stats,
        "kafka_consumer_poll": poll_stats,
        "kafka_produce_to_consume": e2e_kafka_stats,
    }


# ── TimescaleDB benchmark ───────────────────────────────────────────────

def bench_db(config: BenchmarkConfig) -> dict:
    from src.tools.db_connector import close_pool, connect, get_connection

    connect({
        "host": config.db_host,
        "database": config.db_name,
        "user": config.db_user,
        "password": config.db_password,
    })

    # Ensure benchmark table exists
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS benchmark_latencies (
                    time          TIMESTAMPTZ      NOT NULL,
                    stage         TEXT             NOT NULL,
                    sample_count  INTEGER          NOT NULL,
                    min_ms        DOUBLE PRECISION NOT NULL,
                    max_ms        DOUBLE PRECISION NOT NULL,
                    avg_ms        DOUBLE PRECISION NOT NULL,
                    p50_ms        DOUBLE PRECISION NOT NULL,
                    p99_ms        DOUBLE PRECISION NOT NULL,
                    throughput    DOUBLE PRECISION NOT NULL,
                    window_s      DOUBLE PRECISION NOT NULL
                )
            """)
        conn.commit()

    n = config.runner_iterations

    # ── Single INSERT benchmark ──
    from datetime import datetime, timezone

    insert_lats: List[float] = []
    for i in range(n):
        now = datetime.now(timezone.utc)
        t0 = perf_counter()
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO benchmark_latencies
                        (time, stage, sample_count, min_ms, max_ms, avg_ms,
                         p50_ms, p99_ms, throughput, window_s)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (now, "__bench_single", 1, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0),
                )
            conn.commit()
        insert_lats.append((perf_counter() - t0) * 1000)

    insert_stats = _print_stats("db_single_insert", insert_lats)

    # ── Batch INSERT benchmark (batches of 50) ──
    batch_size = 50
    batch_lats: List[float] = []
    num_batches = max(1, n // batch_size)

    for b in range(num_batches):
        now = datetime.now(timezone.utc)
        rows = [
            (now, "__bench_batch", 1, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
            for _ in range(batch_size)
        ]
        t0 = perf_counter()
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO benchmark_latencies
                        (time, stage, sample_count, min_ms, max_ms, avg_ms,
                         p50_ms, p99_ms, throughput, window_s)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    rows,
                )
            conn.commit()
        batch_lats.append((perf_counter() - t0) * 1000)

    batch_stats = _print_stats(f"db_batch_insert_{batch_size}", batch_lats)

    # ── SELECT benchmark ──
    select_lats: List[float] = []
    for _ in range(min(n, 200)):
        t0 = perf_counter()
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM benchmark_latencies WHERE stage = '__bench_single' ORDER BY time DESC LIMIT 10"
                )
                cur.fetchall()
        select_lats.append((perf_counter() - t0) * 1000)

    select_stats = _print_stats("db_select_latest", select_lats)

    # Cleanup benchmark rows
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM benchmark_latencies WHERE stage LIKE '__bench_%'"
            )
        conn.commit()

    close_pool()

    return {
        "db_single_insert": insert_stats,
        f"db_batch_insert_{batch_size}": batch_stats,
        "db_select_latest": select_stats,
    }


# ── Main ─────────────────────────────────────────────────────────────────

COMPONENTS = {
    "redis": bench_redis,
    "kafka": bench_kafka,
    "db": bench_db,
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream-Normalize benchmark runner")
    parser.add_argument(
        "--component",
        choices=["redis", "kafka", "db", "all"],
        default="all",
        help="Which component to benchmark (default: all)",
    )
    parser.add_argument(
        "--iterations",
        type=int,
        default=None,
        help="Override number of iterations (default: from config / 1000)",
    )
    args = parser.parse_args()

    overrides = {}
    if args.iterations is not None:
        overrides["runner_iterations"] = args.iterations

    config = BenchmarkConfig.from_env(**overrides)
    config.validate()

    targets = list(COMPONENTS.keys()) if args.component == "all" else [args.component]
    all_results = {}

    print(f"\nBenchmark runner  |  iterations={config.runner_iterations}")
    print(f"{'─' * 60}")

    for name in targets:
        print(f"\n>>> Running {name} benchmarks ...")
        try:
            result = COMPONENTS[name](config)
            all_results[name] = result
        except Exception:
            logger.exception("Failed to run %s benchmark", name)
            all_results[name] = {"error": True}

    print(f"\n{'═' * 60}")
    print("  All benchmarks complete.")
    print(f"{'═' * 60}\n")

    # Dump JSON summary for CI / scripting
    print(json.dumps(all_results, indent=2))


if __name__ == "__main__":
    main()
