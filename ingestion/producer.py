"""
Bluesky Jetstream -> Kafka producer.

Reads the live Jetstream WebSocket, routes each event to a Kafka topic by type,
and keeps a cursor on disk so a restart resumes where it left off.

Run:  python ingestion/producer.py
Config via environment variables (see CONFIG below).
"""

import asyncio
import json
import logging
import os
import signal
import time
from pathlib import Path
from urllib.parse import urlencode

import websockets
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

# ---------------------------------------------------------------- CONFIG
JETSTREAM_HOST = os.getenv("JETSTREAM_HOST", "jetstream2.us-east.bsky.network")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
CURSOR_FILE = Path(os.getenv("CURSOR_FILE", "data/cursor.txt"))
TOPIC_PARTITIONS = int(os.getenv("TOPIC_PARTITIONS", "3"))
STATS_EVERY_S = 10          # how often to log throughput
CURSOR_SAVE_EVERY_S = 5     # how often to persist the cursor
REWIND_US = 5_000_000       # on reconnect, rewind 5 s so no events are missed
                            # (this creates a few duplicates: dedupe in the silver layer)

# Record type (Jetstream "collection") -> Kafka topic
COLLECTION_TOPICS = {
    "app.bsky.feed.post": "bsky.posts",
    "app.bsky.feed.like": "bsky.likes",
    "app.bsky.feed.repost": "bsky.reposts",
    "app.bsky.graph.follow": "bsky.follows",
}
# identity / account events, and anything unexpected
OTHER_TOPIC = "bsky.other"
ALL_TOPICS = list(COLLECTION_TOPICS.values()) + [OTHER_TOPIC]

log = logging.getLogger("producer")


# ---------------------------------------------------------------- helpers
def build_url(cursor: int | None) -> str:
    params = [("wantedCollections", c) for c in COLLECTION_TOPICS]
    if cursor:
        params.append(("cursor", str(cursor)))
    return f"wss://{JETSTREAM_HOST}/subscribe?{urlencode(params)}"


def load_cursor() -> int | None:
    try:
        return int(CURSOR_FILE.read_text().strip())
    except (FileNotFoundError, ValueError):
        return None


def save_cursor(cursor: int) -> None:
    CURSOR_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = CURSOR_FILE.with_suffix(".tmp")
    tmp.write_text(str(cursor))
    tmp.replace(CURSOR_FILE)  # atomic, so a crash never leaves a half-written file


def route(event: dict) -> tuple[str, str]:
    """Return (topic, key) for an event. Key = author DID, so all of one
    user's events land in the same partition and stay in order."""
    did = event.get("did", "")
    if event.get("kind") == "commit":
        collection = event.get("commit", {}).get("collection", "")
        return COLLECTION_TOPICS.get(collection, OTHER_TOPIC), did
    return OTHER_TOPIC, did


def ensure_topics(bootstrap: str) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=10).topics)
    new = [NewTopic(t, num_partitions=TOPIC_PARTITIONS, replication_factor=1)
           for t in ALL_TOPICS if t not in existing]
    if not new:
        return
    for topic, fut in admin.create_topics(new).items():
        try:
            fut.result()
            log.info("created topic %s", topic)
        except Exception as e:  # already exists due to a race, etc.
            log.warning("topic %s: %s", topic, e)


# ---------------------------------------------------------------- main loop
class Ingestor:
    def __init__(self) -> None:
        self.producer = Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "compression.type": "zstd",   # JSON compresses very well
            "linger.ms": 50,              # small batching window = higher throughput
            "enable.idempotence": True,   # no duplicates from producer retries
            "acks": "all",
            # Bigger local buffer so short Kafka slowdowns don't stall the reader
            "queue.buffering.max.messages": 500_000,
            "queue.buffering.max.kbytes": 512 * 1024,
        })
        self.cursor = load_cursor()
        self.stop = asyncio.Event()
        self.counts: dict[str, int] = {t: 0 for t in ALL_TOPICS}
        self.delivery_errors = 0
        self.buffer_waits = 0

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.delivery_errors += 1
            log.error("delivery failed: %s", err)

    def handle(self, raw: str | bytes) -> None:
        try:
            event = json.loads(raw)
        except ValueError:
            log.warning("skipping malformed message: %.100r", raw)
            return
        topic, key = route(event)
        value = raw if isinstance(raw, bytes) else raw.encode()
        while True:
            try:
                self.producer.produce(topic, value=value, key=key,
                                      on_delivery=self._on_delivery)
                break
            except BufferError:
                # Local queue is full: Kafka is slower than Jetstream right now
                # (typical when catching up on a backlog). Apply backpressure:
                # wait for deliveries to drain, then retry. Never drop the event.
                self.buffer_waits += 1
                self.producer.poll(0.5)
        self.producer.poll(0)  # serve delivery callbacks without blocking
        self.counts[topic] += 1
        self.cursor = event.get("time_us", self.cursor)

    async def stats_and_checkpoint(self) -> None:
        last_counts = dict(self.counts)
        last_stats = last_save = time.monotonic()
        while not self.stop.is_set():
            await asyncio.sleep(1)
            now = time.monotonic()
            if self.cursor and now - last_save >= CURSOR_SAVE_EVERY_S:
                self.producer.flush(5)      # only save a cursor whose events are in Kafka
                save_cursor(self.cursor)
                last_save = now
            if now - last_stats >= STATS_EVERY_S:
                elapsed = now - last_stats
                rates = {t.split(".")[1]: (self.counts[t] - last_counts[t]) / elapsed
                         for t in ALL_TOPICS}
                total = sum(rates.values())
                lag_s = (time.time() * 1e6 - self.cursor) / 1e6 if self.cursor else 0
                log.info("%.0f ev/s  %s  lag=%.1fs  errors=%d  buffer_waits=%d  queued=%d",
                         total, " ".join(f"{k}={v:.0f}" for k, v in rates.items()),
                         lag_s, self.delivery_errors, self.buffer_waits, len(self.producer))
                if total == 0:
                    log.warning("no events received in the last %ds", int(elapsed))
                last_counts, last_stats = dict(self.counts), now

    async def consume(self) -> None:
        backoff = 1
        while not self.stop.is_set():
            start = self.cursor - REWIND_US if self.cursor else None
            url = build_url(start)
            log.info("connecting to %s (cursor=%s)", JETSTREAM_HOST, start)
            try:
                async with websockets.connect(url, max_size=2**22, ping_interval=20) as ws:
                    backoff = 1
                    async for raw in ws:
                        self.handle(raw)
                        if self.stop.is_set():
                            break
            except (websockets.ConnectionClosed, OSError) as e:
                log.warning("connection lost: %s; retrying in %ss", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)
            except asyncio.CancelledError:
                raise
            except Exception:
                # Anything unexpected: log it loudly and reconnect, instead of the
                # reader task dying silently while the stats loop keeps running.
                log.exception("unexpected error in reader; reconnecting in %ss", backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop.set)
            except NotImplementedError:  # Windows
                pass
        consumer = asyncio.create_task(self.consume())
        stats = asyncio.create_task(self.stats_and_checkpoint())
        await self.stop.wait()
        consumer.cancel()
        stats.cancel()
        log.info("shutting down, flushing producer...")
        self.producer.flush(10)
        if self.cursor:
            save_cursor(self.cursor)
        log.info("done. totals: %s", self.counts)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ensure_topics(KAFKA_BOOTSTRAP)
    try:
        asyncio.run(Ingestor().run())
    except KeyboardInterrupt:  # Windows fallback for Ctrl+C
        pass


if __name__ == "__main__":
    main()
