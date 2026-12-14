"""Quick check on MongoDB outputs written by Spark.

  python check_output.py
  python check_output.py --event-id <event_id>
"""
import argparse
import os

from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "wikipedia_monitoring")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--event-id", help="count alerts matching one event_id")
    p.add_argument("--limit", type=int, default=5)
    args = p.parse_args()

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[MONGO_DB]

    if args.event_id:
        n = db["alerts"].count_documents({"event_id": args.event_id})
        print(f"event_id={args.event_id} alerts={n}")
        return

    stats_n = db["window_stats"].count_documents({})
    total_edits = sum(d.get("edit_count", 0) for d in db["window_stats"].find({}, {"edit_count": 1}))
    alerts_n = db["alerts"].count_documents({})
    by_type = {d["_id"]: d["n"] for d in db["alerts"].aggregate([{"$group": {"_id": "$alert_type", "n": {"$sum": 1}}}])}
    print(f"window_stats={stats_n}  total_edits={total_edits}  alerts={alerts_n}  by_type={by_type}")

    for doc in db["alerts"].find({}, {"_id": 0}).sort("detected_at", -1).limit(args.limit):
        print(
            f"  {doc.get('alert_type'):24s} {doc.get('wiki'):8s} "
            f"delta={str(doc.get('length_delta')):>7s} score={doc.get('score'):>7}  {doc.get('title')}"
        )


if __name__ == "__main__":
    main()
