"""Inject the failures asked for in the demo, on the "edits" topic.

  python inject_failure.py duplicate          # the same message sent twice (same event_id)
  python inject_failure.py late --minutes 10  # an event whose event_time is 10 minutes in the past

Spark must show what happens: the duplicate is suppressed by event_id,
the late event is dropped if it is older than the watermark.
The kill-and-restart failure needs no script: stop the Spark job and start it again.
"""
from __future__ import annotations

import argparse
import json
import os
import time
import uuid

from confluent_kafka import Producer

from transform import message_key, to_iso

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "edits")


def demo_event(event_time: float) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_time": to_iso(event_time),
        "wiki": "frwiki",
        "server_url": "https://fr.wikipedia.org",
        "title": "Demo injected event",
        "namespace": 0,
        "type": "edit",
        "user": "192.0.2.1",  # documentation IP, never a real user
        "is_bot": False,
        "is_anonymous": True,
        "is_minor": False,
        "length_old": 5000,
        "length_new": 1200,
        "length_delta": -3800,
        "rev_old": None,
        "rev_new": None,
        "comment": "injected for the failure demo",
    }


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="kind", required=True)
    sub.add_parser("duplicate", help="send one event twice")
    late = sub.add_parser("late", help="send one late event")
    late.add_argument("--minutes", type=float, default=10)
    args = p.parse_args()

    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    if args.kind == "duplicate":
        msg = demo_event(time.time())
        copies = 2
    else:
        msg = demo_event(time.time() - args.minutes * 60)
        copies = 1
    payload = json.dumps(msg).encode("utf-8")
    for _ in range(copies):
        producer.produce(TOPIC, key=message_key(msg).encode("utf-8"), value=payload)
    producer.flush(10)
    print(f"sent {copies}x event_id={msg['event_id']} event_time={msg['event_time']}")


if __name__ == "__main__":
    main()
