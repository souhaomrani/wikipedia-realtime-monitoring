"""Read a topic and print its messages and rate, to check that ingestion works.

  python check_topic.py              # topic "edits", from the newest messages
  python check_topic.py --from-start # read everything kept by Kafka
  python check_topic.py --topic alerts
"""
from __future__ import annotations

import argparse
import json
import os
import time
import uuid

from confluent_kafka import Consumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--topic", default="edits")
    p.add_argument("--from-start", action="store_true")
    p.add_argument("--quiet", action="store_true", help="only print the rate")
    args = p.parse_args()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"check-{uuid.uuid4()}",  # a fresh group: never steals messages from Spark
        "auto.offset.reset": "earliest" if args.from_start else "latest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([args.topic])
    count, last, last_count = 0, time.time(), 0
    try:
        while True:
            m = consumer.poll(1.0)
            if m is not None and not m.error():
                count += 1
                if not args.quiet:
                    v = json.loads(m.value())
                    if args.topic != "edits":
                        print(f"p{m.partition()} {v}")
                    else:
                        print(f"p{m.partition()} {v.get('event_time')} {v.get('wiki')} "
                              f"{'BOT ' if v.get('is_bot') else ''}{'ANON ' if v.get('is_anonymous') else ''}"
                              f"{v.get('length_delta') or 0:+} {v.get('title')}")
            if time.time() - last >= 10:
                print(f"--- {count} messages, {(count - last_count) / (time.time() - last):.1f} msg/s")
                last, last_count = time.time(), count
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
