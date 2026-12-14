"""Spark Structured Streaming job (part 2).

Reads Kafka topic "edits", computes windowed stats and detects suspicious edits,
then writes results to MongoDB and Kafka topic "alerts".
"""
import argparse
import json
import os
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from pymongo import ASCENDING, DESCENDING, MongoClient, UpdateOne
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from features import load_model, score_events

BASE_DIR = Path(__file__).resolve().parent
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "wikipedia_monitoring")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", str(BASE_DIR.parent / "checkpoints" / "spark"))
MODEL_PATH = os.getenv("MODEL_PATH", str(BASE_DIR / "models" / "isolation_forest.joblib"))

EDITS_TOPIC = "edits"
ALERTS_TOPIC = "alerts"
WATERMARK_DELAY = "2 minutes"
TRIGGER_INTERVAL = "10 seconds"
LARGE_DEL_BYTES = -2000
SPIKE_THRESHOLD = 5
KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

EDITS_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_time", StringType()),
    StructField("wiki", StringType()),
    StructField("server_url", StringType()),
    StructField("title", StringType()),
    StructField("namespace", IntegerType()),
    StructField("type", StringType()),
    StructField("user", StringType()),
    StructField("is_bot", BooleanType()),
    StructField("is_anonymous", BooleanType()),
    StructField("is_minor", BooleanType()),
    StructField("length_old", IntegerType()),
    StructField("length_new", IntegerType()),
    StructField("length_delta", IntegerType()),
    StructField("rev_old", LongType()),
    StructField("rev_new", LongType()),
    StructField("comment", StringType()),
])


def from_epoch(ts):
    if ts is None:
        return None
    return datetime.fromtimestamp(float(ts), tz=timezone.utc)


def iso_utc(ts):
    dt = from_epoch(ts)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ") if dt else None


def init_mongo(uri, db_name):
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    db = client[db_name]
    db["window_stats"].create_index(
        [("window_start", ASCENDING), ("window_end", ASCENDING), ("wiki", ASCENDING)],
        unique=True,
    )
    db["window_stats"].create_index([("window_start", DESCENDING)])
    db["alerts"].create_index([("alert_id", ASCENDING)], unique=True)
    db["alerts"].create_index([("detected_at", DESCENDING)])
    return client, db


def write_alerts(db, producer, lock, alerts):
    if not alerts:
        return 0, 0

    unique = {}
    for a in alerts:
        aid = a["alert_id"]
        if aid not in unique or int(a.get("edit_count", 1)) > int(unique[aid].get("edit_count", 1)):
            unique[aid] = a
    items = list(unique.values())
    now = datetime.now(timezone.utc)
    insert_ops = []
    peak_ops = []
    kafka_msgs = {}

    for a in items:
        aid = a["alert_id"]
        cnt = int(a.get("edit_count", 1))
        doc = {
            "alert_id": aid,
            "alert_type": a["alert_type"],
            "event_id": a.get("event_id"),
            "event_time": from_epoch(a.get("event_ts")),
            "wiki": a["wiki"],
            "server_url": a.get("server_url"),
            "title": a["title"],
            "namespace": a.get("namespace", 0),
            "type": a.get("type"),
            "is_bot": bool(a.get("is_bot", False)),
            "is_anonymous": bool(a.get("is_anonymous", False)),
            "is_minor": bool(a.get("is_minor", False)),
            "length_old": a.get("length_old"),
            "length_new": a.get("length_new"),
            "length_delta": a.get("length_delta"),
            "rev_old": a.get("rev_old"),
            "rev_new": a.get("rev_new"),
            "comment": a.get("comment"),
            "score": float(a["score"]),
            "edit_count": cnt,
            "window_start": from_epoch(a.get("window_start_ts")),
            "window_end": from_epoch(a.get("window_end_ts")),
            "explanation": None,
            "explanation_status": "pending",
            "published": False,
            "detected_at": now,
        }
        # keep existing explanation from part 3
        insert_ops.append(UpdateOne({"alert_id": aid}, {"$setOnInsert": doc}, upsert=True))

        if a["alert_type"] == "edit_spike":
            # update peak window stats together; keep initial rev_old/rev_new aligned with explanation
            peak_fields = {
                "edit_count": cnt,
                "score": float(a["score"]),
                "event_time": from_epoch(a.get("event_ts")),
                "is_anonymous": bool(a.get("is_anonymous", False)),
                "length_delta": a.get("length_delta"),
                "window_start": from_epoch(a.get("window_start_ts")),
                "window_end": from_epoch(a.get("window_end_ts")),
                "updated_at": now,
            }
            peak_ops.append(UpdateOne({"alert_id": aid, "edit_count": {"$lt": cnt}}, {"$set": peak_fields}))

        msg = {
            "alert_id": aid,
            "alert_type": a["alert_type"],
            "event_id": a.get("event_id"),
            "event_time": iso_utc(a.get("event_ts")),
            "wiki": a["wiki"],
            "server_url": a.get("server_url"),
            "title": a["title"],
            "is_anonymous": bool(a.get("is_anonymous", False)),
            "length_delta": a.get("length_delta"),
            "rev_old": a.get("rev_old"),
            "rev_new": a.get("rev_new"),
            "comment": a.get("comment"),
            "score": float(a["score"]),
            "edit_count": cnt,
            "window_start": iso_utc(a.get("window_start_ts")),
            "window_end": iso_utc(a.get("window_end_ts")),
            "detected_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        kafka_msgs[aid] = (f"{a['wiki']}:{a['title']}", msg)

    db["alerts"].bulk_write(insert_ops, ordered=False)
    if peak_ops:
        db["alerts"].bulk_write(peak_ops, ordered=False)

    # send alerts not yet confirmed in kafka; fail batch on error so checkpoint replays
    ids = list(kafka_msgs.keys())
    pending = [
        d["alert_id"]
        for d in db["alerts"].find({"alert_id": {"$in": ids}, "published": {"$ne": True}}, {"alert_id": 1})
    ]
    delivered = []
    errors = []
    if pending:
        with lock:
            for aid in pending:
                key, msg = kafka_msgs[aid]

                def on_delivery(err, _m, alert_id=aid):
                    if err is not None:
                        errors.append((alert_id, str(err)))
                    else:
                        delivered.append(alert_id)

                producer.produce(
                    ALERTS_TOPIC,
                    key=key.encode("utf-8"),
                    value=json.dumps(msg, ensure_ascii=False).encode("utf-8"),
                    on_delivery=on_delivery,
                )
            remaining = producer.flush(10)

        if delivered:
            db["alerts"].update_many({"alert_id": {"$in": delivered}}, {"$set": {"published": True}})
        if errors or len(delivered) != len(pending):
            raise RuntimeError(
                f"kafka alerts publish incomplete: sent={len(delivered)}/{len(pending)} "
                f"remaining={remaining} errors={errors[:3]}"
            )
    return len(items), len(delivered)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kafka", default=KAFKA_BOOTSTRAP)
    p.add_argument("--mongo", default=MONGO_URI)
    p.add_argument("--checkpoint-dir", default=CHECKPOINT_DIR)
    p.add_argument("--model-path", default=MODEL_PATH)
    p.add_argument("--starting-offsets", default=os.getenv("SPARK_STARTING_OFFSETS", "latest"))
    p.add_argument("--no-kafka-package", action="store_true")
    args = p.parse_args()

    ckpt = Path(args.checkpoint_dir)
    ckpt.mkdir(parents=True, exist_ok=True)

    model = load_model(args.model_path)
    if model:
        print(f"[spark] model loaded: {args.model_path} (threshold={model['threshold']:.4f})", flush=True)
    else:
        print(f"[spark] model not found at {args.model_path}, using rules only", file=sys.stderr, flush=True)

    mongo_client, db = init_mongo(args.mongo, MONGO_DB)
    producer_lock = threading.Lock()
    producer = Producer({
        "bootstrap.servers": args.kafka,
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 8000,
    })

    builder = (
        SparkSession.builder
        .appName("wikipedia-monitoring")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")
    )
    if not args.no_kafka_package:
        builder = builder.config("spark.jars.packages", KAFKA_PKG)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    edits = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka)
        .option("subscribe", EDITS_TOPIC)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), EDITS_SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .filter(F.col("event_id").isNotNull() & F.col("event_time").isNotNull())
    )

    deduped = (
        edits
        .withWatermark("event_time", WATERMARK_DELAY)
        .dropDuplicatesWithinWatermark(["event_id"])
    )

    def process_edits(batch_df, batch_id):
        t0 = time.monotonic()
        # drop user (IP address) and pass epoch seconds to avoid host timezone shift
        rows = (
            batch_df
            .withColumn("event_ts", F.unix_timestamp("event_time"))
            .drop("user", "event_time")
            .collect()
        )
        if not rows:
            return
        events = [r.asDict(recursive=False) for r in rows]
        alerts = []
        candidates = []

        for e in events:
            if e.get("namespace") != 0 or e.get("is_bot"):
                continue
            delta = int(e.get("length_delta") or 0)
            if e.get("is_anonymous") and delta <= LARGE_DEL_BYTES:
                alerts.append({
                    **e,
                    "alert_id": f"edit:{e['event_id']}",
                    "alert_type": "large_anonymous_deletion",
                    "score": round(delta / 10000.0, 4),
                    "edit_count": 1,
                })
            else:
                candidates.append(e)

        if model and candidates:
            preds, scores = score_events(model, candidates)
            hits = [
                (float(s), e)
                for e, pred, s in zip(candidates, preds, scores)
                if int(pred) == -1 and float(s) <= model["threshold"]
            ]
            hits.sort(key=lambda x: x[0])
            for s, e in hits:
                alerts.append({
                    **e,
                    "alert_id": f"edit:{e['event_id']}",
                    "alert_type": "isolation_forest",
                    "score": round(s, 4),
                    "edit_count": 1,
                })

        total, sent = write_alerts(db, producer, producer_lock, alerts)
        max_ts = max((e["event_ts"] for e in events if e.get("event_ts") is not None), default=None)
        lag_s = max(0.0, time.time() - float(max_ts)) if max_ts is not None else 0.0
        ms = (time.monotonic() - t0) * 1000
        print(
            f"[edits] batch={batch_id} rows={len(events)} alerts={total} sent={sent} lag={lag_s:.1f}s ({ms:.0f}ms)",
            flush=True,
        )
        for a in alerts[:10]:
            print(f"  alert {a['alert_type']} {a['wiki']} {a['title']!r} delta={a['length_delta']} score={a['score']}", flush=True)
        if len(alerts) > 10:
            print(f"  ... ({len(alerts) - 10} more alerts)", flush=True)

    def process_stats(batch_df, batch_id):
        t0 = time.monotonic()
        rows = batch_df.collect()
        if not rows:
            return
        now = datetime.now(timezone.utc)
        ops = []
        for r in rows:
            ws, we = from_epoch(r["window_start_ts"]), from_epoch(r["window_end_ts"])
            doc = {
                "window_start": ws,
                "window_end": we,
                "wiki": r["wiki"],
                "edit_count": int(r["edit_count"]),
                "bot_count": int(r["bot_count"]),
                "anon_count": int(r["anon_count"]),
                "new_page_count": int(r["new_page_count"]),
                "net_bytes": int(r["net_bytes"] or 0),
                "total_abs_bytes": int(r["total_abs_bytes"] or 0),
                "max_deletion": int(r["max_deletion"] or 0),
                "updated_at": now,
            }
            ops.append(UpdateOne({"window_start": ws, "window_end": we, "wiki": r["wiki"]}, {"$set": doc}, upsert=True))
        db["window_stats"].bulk_write(ops, ordered=False)
        ms = (time.monotonic() - t0) * 1000
        print(f"[stats] batch={batch_id} windows={len(ops)} ({ms:.0f}ms)", flush=True)

    def process_spikes(batch_df, batch_id):
        t0 = time.monotonic()
        rows = batch_df.collect()
        if not rows:
            return
        alerts = []
        for r in rows:
            we_ts = r["window_end_ts"]
            bucket = int(we_ts) // 300 if we_ts is not None else 0
            cnt = int(r["edit_count"])
            alerts.append({
                "alert_id": f"spike:{r['wiki']}:{r['title']}:{bucket}",
                "alert_type": "edit_spike",
                "event_id": None,
                "event_ts": r["latest_event_ts"],
                "wiki": r["wiki"],
                "server_url": r["server_url"],
                "title": r["title"],
                "namespace": 0,
                "type": "edit",
                "is_bot": False,
                "is_anonymous": bool(r["anon_count"] > 0),
                "length_delta": int(r["net_bytes"] or 0),
                "rev_old": r["latest_rev_old"],
                "rev_new": r["latest_rev_new"],
                "comment": "edit spike (5 min window)",
                "score": round(-cnt / max(SPIKE_THRESHOLD, 1), 4),
                "edit_count": cnt,
                "window_start_ts": r["window_start_ts"],
                "window_end_ts": we_ts,
            })
        total, sent = write_alerts(db, producer, producer_lock, alerts)
        ms = (time.monotonic() - t0) * 1000
        print(f"[spikes] batch={batch_id} hits={total} sent={sent} ({ms:.0f}ms)", flush=True)

    q_edits = (
        deduped.writeStream
        .queryName("edit_detector")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", str(ckpt / "edit_detector"))
        .foreachBatch(process_edits)
        .start()
    )

    stats_df = (
        deduped
        .groupBy(F.window("event_time", "1 minute").alias("w"), F.col("wiki"))
        .agg(
            F.count("*").alias("edit_count"),
            F.sum(F.when(F.col("is_bot"), 1).otherwise(0)).alias("bot_count"),
            F.sum(F.when(F.col("is_anonymous"), 1).otherwise(0)).alias("anon_count"),
            F.sum(F.when(F.col("type") == "new", 1).otherwise(0)).alias("new_page_count"),
            F.sum(F.coalesce(F.col("length_delta"), F.lit(0))).alias("net_bytes"),
            F.sum(F.abs(F.coalesce(F.col("length_delta"), F.lit(0)))).alias("total_abs_bytes"),
            F.least(F.lit(0), F.min(F.coalesce(F.col("length_delta"), F.lit(0)))).alias("max_deletion"),
        )
        .select(
            F.unix_timestamp("w.start").alias("window_start_ts"),
            F.unix_timestamp("w.end").alias("window_end_ts"),
            "wiki", "edit_count", "bot_count", "anon_count",
            "new_page_count", "net_bytes", "total_abs_bytes", "max_deletion",
        )
    )
    q_stats = (
        stats_df.writeStream
        .queryName("window_stats")
        .outputMode("update")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", str(ckpt / "window_stats"))
        .foreachBatch(process_stats)
        .start()
    )

    spikes_df = (
        deduped
        .filter((F.col("namespace") == 0) & (~F.col("is_bot")))
        .groupBy(
            F.window("event_time", "5 minutes", "1 minute").alias("w"),
            F.col("wiki"), F.col("title"), F.col("server_url"),
        )
        .agg(
            F.count("*").alias("edit_count"),
            F.sum(F.when(F.col("is_anonymous"), 1).otherwise(0)).alias("anon_count"),
            F.sum(F.coalesce(F.col("length_delta"), F.lit(0))).alias("net_bytes"),
            F.max("event_time").alias("latest_event_time"),
            F.max_by("rev_old", "event_time").alias("latest_rev_old"),
            F.max_by("rev_new", "event_time").alias("latest_rev_new"),
        )
        .filter(F.col("edit_count") >= SPIKE_THRESHOLD)
        .select(
            F.unix_timestamp("w.start").alias("window_start_ts"),
            F.unix_timestamp("w.end").alias("window_end_ts"),
            "wiki", "title", "server_url", "edit_count", "anon_count",
            "net_bytes",
            F.unix_timestamp("latest_event_time").alias("latest_event_ts"),
            "latest_rev_old", "latest_rev_new",
        )
    )
    q_spikes = (
        spikes_df.writeStream
        .queryName("article_spikes")
        .outputMode("update")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", str(ckpt / "article_spikes"))
        .foreachBatch(process_spikes)
        .start()
    )

    queries = [q_edits, q_stats, q_spikes]
    print(f"[spark] running on {args.kafka}/{EDITS_TOPIC} (watermark={WATERMARK_DELAY}, ckpt={ckpt})", flush=True)

    def handle_signal(*_):
        sys.exit(0)

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    try:
        spark.streams.awaitAnyTermination()
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
        producer.flush(5)
        mongo_client.close()
        spark.stop()


if __name__ == "__main__":
    main()
