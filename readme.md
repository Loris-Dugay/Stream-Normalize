# Stream-Normalize

## Overview
Stream-Normalize is a real-time market data pipeline that ingests Alpaca trade/quote streams, normalizes trades with microstructure features, and stores the enriched data for analytics. The system is designed for low-latency streaming and quantitative research workflows, using Kafka for transport, Redis for quote caching, and TimescaleDB for time-series storage.

## What it does

**Input**
- Alpaca live market data streams (trades and quotes).

**Processing**
- Quotes are buffered into batches and published to Kafka.
- The quote consumer stores the most recent quote per symbol in Redis.
- The trade consumer joins each trade with the latest cached quote and computes microstructure features:
  - Mid price
  - Spread (bps)
  - Order book imbalance
  - Microprice
  - Trade over microprice
  - Quote staleness flag

**Output**
- Normalized trades are published to Kafka and persisted in TimescaleDB.
- Quotes used for normalization are stored in TimescaleDB for auditability.

## Architecture

```
Alpaca -> Producer -> Kafka (trades/quotes) -> Consumers
                                 |              |
                                 |              +-> Redis (last quote)
                                 |
                                 +-> Schema Registry

Trades Consumer -> Kafka (normalized trades) -> TimescaleDB
Quotes Consumer -> Redis cache (last quote)
```

## Key Components

- **Producer** (`src/producer/alpaca_producer.py`)
  - Streams Alpaca trades/quotes and publishes them to Kafka.
  - Batches quotes to reduce overhead.

- **Quote Consumer** (`src/consumer/quotes/consumer.py`)
  - Caches the last quote for each symbol in Redis.

- **Trade Consumer** (`src/consumer/trades/consumer.py`)
  - Joins trades with cached quotes.
  - Computes microstructure features.
  - Writes results to Kafka and TimescaleDB.

- **DB Writer** (`src/consumer/trades/batch_writer.py`)
  - Persists normalized trades and quotes used into TimescaleDB.

## Data Models

### Kafka Schemas
- `src/schemas/trades.avsc`
- `src/schemas/quotes.avsc`
- `src/schemas/trade_normalize.avsc`

### TimescaleDB Tables
Created by `sql/init_db.sql`:
- `quotes_used`
- `trades_normalized`

## Configuration

The system reads configuration from environment variables (or `.env` in the project root). Key settings:

- **Alpaca**
  - `API_KEY_MARKET`
  - `API_SECRET_ALPACA_MARKET`

- **Kafka**
  - `KAFKA_BOOTSTRAP_SERVERS`
  - `SCHEMA_REGISTRY_URL`
  - `QUOTES_TOPIC`
  - `TRADES_TOPIC`
  - `NORMALIZED_TRADE_TOPIC`

- **Redis**
  - `REDIS_HOST`
  - `REDIS_PORT`
  - `REDIS_PASSWORD`

- **TimescaleDB**
  - `DB_HOST`
  - `DB_NAME`
  - `DB_USER`
  - `DB_PASSWORD`

## Running the stack

### 1) Start infrastructure services

```
docker-compose up -d
```

This starts:
- Kafka broker + Schema Registry
- Redis
- TimescaleDB
- Optional UI tooling (Kafka UI, Redis Commander, pgAdmin, Grafana)

### 2) Run the producer

```
python -m src.producer.alpaca_producer
```

### 3) Run consumers

```
python -m src.consumer.quotes_consumer
python -m src.consumer.trades_consumer
```

## Notes

- Quote normalization uses the most recent quote per symbol at processing time. For higher-precision event-time alignment, you can extend the Redis cache to store multiple quotes by timestamp.
- TimescaleDB tables are created automatically from `sql/init_db.sql`.

## Development

Install Python dependencies:

```
pip install -r requirements.txt
```
