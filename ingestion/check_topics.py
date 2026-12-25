"""
Sanity check: read a sample from each topic and print counts + one example event.

Run:  python ingestion/check_topics.py            (reads 30 s of messages)
      python ingestion/check_topics.py --seconds 60
"""

import argparse
import json
import os
import time
from collections import Counter

from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPICS = ["bsky.posts", "bsky.likes", "bsky.reposts", "bsky.follows", "bsky.other"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=30)
    args = ap.parse_args()

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": f"check-{int(time.time())}",  # fresh group = read from the start
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(TOPICS)

    counts, ops, examples = Counter(), Counter(), {}
    deadline = time.time() + args.seconds
    while time.time() < deadline:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        topic = msg.topic()
        counts[topic] += 1
        event = json.loads(msg.value())
        op = event.get("commit", {}).get("operation", event.get("kind"))
        ops[(topic, op)] += 1
        examples.setdefault(topic, event)
    consumer.close()

    print(f"\nMessages read in {args.seconds}s:")
    for t in TOPICS:
        print(f"  {t:14s} {counts[t]:>8,}")
    print("\nBy operation (create / delete / identity / account ...):")
    for (t, op), n in sorted(ops.items()):
        print(f"  {t:14s} {op:10s} {n:>8,}")
    for t, ev in examples.items():
        print(f"\nExample from {t}:\n{json.dumps(ev, indent=2)[:800]}")


if __name__ == "__main__":
    main()
