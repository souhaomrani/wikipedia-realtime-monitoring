"""Send Wikipedia edits to the Kafka topic "edits".

Two modes:
  live    read the public Wikimedia EventStreams feed (needs internet)
  replay  read a recorded .jsonl file (works offline, for tests and the demo backup)

Examples:
  python producer.py live
  python producer.py live --record ../data/sample_edits.jsonl     # also save what is sent
  python producer.py replay ../data/sample_edits.jsonl --speed 5  # 5x faster than real time
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer

from transform import keep, message_key, to_iso, transform

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
# Wikimedia asks every client to identify itself; requests without a User-Agent can be refused.
USER_AGENT = os.getenv(
    "WIKI_USER_AGENT",
    "UPCite-StreamingProject/1.0 (student project, Universite Paris Cite)",
)
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "edits")

running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)


def make_producer() -> Producer:
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,  # no duplicates created by producer retries
        "acks": "all",
        "linger.ms": 50,
        "client.id": "wiki-producer",
    })


class Stats:
    def __init__(self):
        self.sent = self.failed = 0
        self.last = time.time()
        self.last_sent = 0

    def on_delivery(self, err, _msg):
        if err:
            self.failed += 1
            print(f"[producer] delivery failed: {err}", file=sys.stderr)
        else:
            self.sent += 1

    def maybe_print(self):
        now = time.time()
        if now - self.last >= 10:
            rate = (self.sent - self.last_sent) / (now - self.last)
            print(f"[producer] sent={self.sent} failed={self.failed} rate={rate:.1f} msg/s", flush=True)
            self.last, self.last_sent = now, self.sent


def send(producer: Producer, stats: Stats, msg: dict):
    payload = json.dumps(msg, ensure_ascii=False).encode("utf-8")
    while True:
        try:
            producer.produce(TOPIC, key=message_key(msg).encode("utf-8"), value=payload,
                             on_delivery=stats.on_delivery)
            break
        except BufferError:  # local queue full: let Kafka catch up
            producer.poll(0.5)
    producer.poll(0)
    stats.maybe_print()


def sse_events(last_event_id: list):
    """Yield raw events from the SSE feed, reconnecting with Last-Event-ID after a drop."""
    backoff = 1
    while running:
        headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
        if last_event_id[0]:
            headers["Last-Event-ID"] = last_event_id[0]
        try:
            with requests.get(STREAM_URL, headers=headers, stream=True, timeout=(10, 60)) as resp:
                resp.raise_for_status()
                print("[producer] connected to Wikimedia EventStreams", flush=True)
                backoff = 1
                data_lines, event_id = [], None
                for line in resp.iter_lines(decode_unicode=True):
                    if not running:
                        return
                    if line is None:
                        continue
                    if line == "":  # blank line = end of one event
                        if data_lines:
                            try:
                                yield json.loads("\n".join(data_lines))
                                if event_id:
                                    last_event_id[0] = event_id
                            except json.JSONDecodeError:
                                pass
                        data_lines, event_id = [], None
                    elif line.startswith("data:"):
                        data_lines.append(line[5:].lstrip())
                    elif line.startswith("id:"):
                        event_id = line[3:].strip()
        except requests.RequestException as exc:
            print(f"[producer] stream error: {exc}; retry in {backoff}s", file=sys.stderr, flush=True)
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)


def run_live(record_path: str | None):
    producer, stats = make_producer(), Stats()
    record = open(record_path, "a", encoding="utf-8") if record_path else None
    last_id = [None]
    try:
        for raw in sse_events(last_id):
            if not keep(raw):
                continue
            msg = transform(raw)
            send(producer, stats, msg)
            if record:
                record.write(json.dumps(msg, ensure_ascii=False) + "\n")
    finally:
        if record:
            record.close()
        producer.flush(10)
        print(f"[producer] stopped. sent={stats.sent} failed={stats.failed}")


def parse_time(s: str) -> datetime:
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def run_replay(path: str, speed: float, shift_to_now: bool, loop: bool):
    """Replay a recording. speed=1 keeps the original pace, 0 sends as fast as possible.
    shift_to_now moves every event_time so the recording looks like it is happening now."""
    producer, stats = make_producer(), Stats()
    with open(path, encoding="utf-8") as f:
        messages = [json.loads(line) for line in f if line.strip()]
    if not messages:
        sys.exit(f"{path} is empty")
    messages.sort(key=lambda m: m["event_time"])
    first = parse_time(messages[0]["event_time"])
    span = parse_time(messages[-1]["event_time"]) - first
    print(f"[producer] replaying {len(messages)} events ({span}) at speed {speed or 'max'}", flush=True)
    try:
        while running:
            start_wall = time.time()
            for msg in messages:
                if not running:
                    break
                t = parse_time(msg["event_time"])
                if speed > 0:
                    wait = (t - first).total_seconds() / speed - (time.time() - start_wall)
                    if wait > 0:
                        time.sleep(wait)
                out = dict(msg)
                if shift_to_now:
                    # the event "happens" when it is replayed, so windows and the dashboard look live
                    out["event_time"] = to_iso(time.time())
                send(producer, stats, out)
            if not loop:
                break
    finally:
        producer.flush(10)
        print(f"[producer] stopped. sent={stats.sent} failed={stats.failed}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="mode", required=True)
    live = sub.add_parser("live", help="read the Wikimedia feed")
    live.add_argument("--record", help="also append every sent message to this .jsonl file")
    rep = sub.add_parser("replay", help="replay a recorded .jsonl file")
    rep.add_argument("file")
    rep.add_argument("--speed", type=float, default=1.0, help="1 = real time, 5 = 5x faster, 0 = max")
    rep.add_argument("--keep-times", action="store_true", help="keep the recorded event times")
    rep.add_argument("--loop", action="store_true", help="start again at the end of the file")
    args = p.parse_args()
    print(f"[producer] Kafka {BOOTSTRAP}, topic '{TOPIC}'", flush=True)
    if args.mode == "live":
        run_live(args.record)
    else:
        run_replay(args.file, args.speed, not args.keep_times, args.loop)


if __name__ == "__main__":
    main()
