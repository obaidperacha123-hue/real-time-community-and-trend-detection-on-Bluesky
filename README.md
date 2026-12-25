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
# 1. Start Kafka (add `--profile ui up -d kafka-ui` for the web UI)
docker compose up -d kafka

# 2. Python environment
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# 3. Start ingesting (Ctrl+C to stop; it resumes from its saved cursor next time)
python ingestion/producer.py

# 4. In a second terminal: check data is landing
python ingestion/check_topics.py --seconds 30
```

Optional: browse topics in Kafka UI with `docker compose --profile ui up -d kafka-ui`, then open http://localhost:8080.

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
By default it runs **on demand** (`trigger(availableNow=True)`): each run processes everything new in Kafka
since the last run, writes it to Delta and exits. Set `TRIGGER_MODE=continuous` for an always-on stream.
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
| On-demand runs (`availableNow`), max 100k rows per micro-batch | Same exactly-once guarantees as an always-on stream, but Spark only uses memory while it runs. Kafka buffers the data in between |
| Delta optimized writes + auto-compaction | Streaming makes many small files; Delta merges them automatically |
| `failOnDataLoss=false` | Kafka deletes data after 3 days; the job logs it instead of crashing |
| Raw JSON kept, parsing deferred | Bronze stays replayable; if silver logic changes, it can be rebuilt from bronze |

Run `update_bronze.bat` (Windows) to update bronze and produce `data/bronze_report.txt`; `query_bronze.bat` re-runs the report only.
Or directly: `docker compose run --rm spark-bronze`.

## Running on a laptop (8 GB RAM)

The first full run on an 8 GB laptop with under 5 GB of free disk ran into trouble. Replaying a ~23 h
backlog at ~22k events/s filled Kafka's disk, Kafka stopped acknowledging writes, and Spark could not
make progress. Changes made because of that:

| Change | Effect |
|---|---|
| Producer skips backlogs older than 15 min (`MAX_BACKFILL_MIN`) | No flood of replayed events after a restart |
| Cursor saved only after Kafka **confirms** every event up to it; replay from it on failures | A Kafka outage causes duplicates (removed in silver), never silent data loss |
| Kafka heap capped at 512 MB; retention 24 h **and** ~64 MB per partition | Kafka is a short buffer; Delta is the archive |
| Kafka UI optional (`--profile ui`) | ~300 MB RAM saved |
| Spark on demand instead of always-on | ~1.5 GB RAM freed between runs |

Data volume for planning: ~400 events/s ≈ 35 M events/day ≈ 3–5 GB/day across Kafka and Delta.
Keep at least 15–20 GB free.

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
