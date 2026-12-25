# Bluesky Real-Time Community & Trend Detection

A streaming data pipeline that ingests live public activity from the Bluesky social network,
detects communities in the interaction graph, and tracks what each community talks about over time.

## Architecture

```
Bluesky Jetstream (WebSocket)
        │
  Python producer ──► Kafka (bsky.posts, bsky.likes, bsky.reposts, bsky.follows, bsky.other)
                          │
             Spark Structured Streaming
              │                    │
   Bronze/Silver/Gold (Delta)   Live metrics
              │                    │
   Airflow daily job:           Dashboard
   graph + Leiden communities
```

## Quick start

Requirements: Docker Desktop, Python 3.10+

```bash
# 1. Start Kafka + Kafka UI
docker compose up -d

# 2. Python environment
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# 3. Start ingesting (Ctrl+C to stop; it resumes from its saved cursor next time)
python ingestion/producer.py

# 4. In a second terminal: check data is landing
python ingestion/check_topics.py --seconds 30
```

Browse topics and messages in Kafka UI at http://localhost:8080.

## Ingestion design decisions

| Decision | Why |
|---|---|
| One topic per record type | Downstream jobs read only what they need; likes (the busiest stream) don't slow down post processing |
| Message key = author DID | All events from one account go to the same partition, preserving per-user order |
| Cursor saved to disk every 5 s, only after a Kafka flush | Restarts resume without data loss; a cursor is never saved ahead of what Kafka has |
| Rewind 5 s on reconnect | Guarantees no gap (at-least-once); the few duplicates are removed in the silver layer |
| Idempotent producer, `acks=all`, zstd compression | No duplicates from retries; JSON compresses ~5–10x |
| Exponential backoff on disconnect (max 60 s) | Polite to Bluesky's public servers |
| Raw JSON stored as-is | Bronze layer stays a faithful copy of the source; parsing happens in Spark |

## Configuration

| Variable | Default |
|---|---|
| `JETSTREAM_HOST` | `jetstream2.us-east.bsky.network` |
| `KAFKA_BOOTSTRAP` | `localhost:9092` |
| `CURSOR_FILE` | `data/cursor.txt` |
| `TOPIC_PARTITIONS` | `3` |

## Bronze layer (Kafka → Delta Lake)

`spark/bronze_stream.py` runs in the `spark-bronze` container (official Apache Spark 3.5.8 image, Delta Lake 3.3.2).
It subscribes to every `bsky.*` topic and appends raw events to one Delta table at `/lake/bronze/events`,
partitioned by `event_date` and `event_type`.

| Column | Purpose |
|---|---|
| `did`, `raw_json` | The event exactly as Jetstream sent it |
| `topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp` | Lineage: trace any row back to its Kafka message |
| `event_time` | When the event happened on Bluesky (from `time_us`) |
| `ingested_at` | When Spark wrote it |

Design decisions:

| Decision | Why |
|---|---|
| Checkpointing (`/lake/_checkpoints`) | Exactly-once: Kafka offsets and Delta commits are tracked together, so restarts never lose or duplicate rows |
| 1-minute micro-batches, max 200k rows each | Balances latency against small-file overhead; the cap protects the laptop when catching up on backlog |
| Delta optimized writes + auto-compaction | Streaming makes many small files; Delta merges them automatically |
| `failOnDataLoss=false` | Kafka deletes data after 3 days; the job logs it instead of crashing |
| Raw JSON kept, parsing deferred | Bronze stays replayable; if silver logic changes, it can be rebuilt from bronze |

Run `update_bronze.bat` (Windows) to start Spark and produce `data/bronze_report.txt`; `query_bronze.bat` re-runs the report.
Spark UI: http://localhost:4050

## Ethics & privacy

This project only publishes **aggregate** results (community sizes, topics, trends). It never names,
profiles or singles out individual accounts. Delete events from Jetstream are processed so that
deleted content is removed downstream.

## Roadmap

- [x] Jetstream → Kafka ingestion
- [x] Spark Structured Streaming → Delta bronze layer
- [ ] Silver layer: parsing, dedupe, data quality checks
- [ ] Live windowed metrics + dashboard
- [ ] Daily interaction graph + Leiden communities
- [ ] Community topic labelling
- [ ] Community evolution over time
- [ ] Write-up and demo
