# Message format (team contract)

Every part of the pipeline relies on this format. Change it only after the whole team agrees, and update `ingestion/transform.py` at the same time.

## Topics

| Topic | Partitions | Key | Written by | Read by |
| --- | --- | --- | --- | --- |
| `edits` | 3 | `wiki:title` (e.g. `frwiki:Paris`) | producer (part 1) | Spark (part 2) |
| `alerts` | 1 | `wiki:title` | Spark (part 2) | LLM service (part 3) |

The key keeps all edits of one article in the same partition, so they stay in order. Deduplication uses `event_id`, not the key.

Kafka keeps messages for 7 days, so a restarted Spark job can replay from its checkpoint.

## `edits` message

One JSON object per Wikipedia edit or page creation (log actions and other Wikimedia projects are filtered out).

```json
{
  "event_id": "8c3f1b52-6c1e-4d7e-9a7f-2f8c1a0e5b11",
  "event_time": "2026-12-09T11:42:07Z",
  "wiki": "frwiki",
  "server_url": "https://fr.wikipedia.org",
  "title": "Paris",
  "namespace": 0,
  "type": "edit",
  "user": "192.0.2.1",
  "is_bot": false,
  "is_anonymous": true,
  "is_minor": false,
  "length_old": 182340,
  "length_new": 180112,
  "length_delta": -2228,
  "rev_old": 219876540,
  "rev_new": 219876612,
  "comment": "..."
}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `event_id` | string | Unique id from Wikimedia (`meta.id`). Used to drop duplicates. |
| `event_time` | string, ISO 8601 UTC | When the edit was made. **This is the event time for windows and the watermark.** |
| `wiki` | string | Wiki code: `enwiki`, `frwiki`, ... |
| `server_url` | string | Base URL, used by the LLM service to fetch the diff. |
| `title` | string | Article title. |
| `namespace` | int | 0 = article; other values = talk, user, template pages... |
| `type` | string | `edit` or `new` (page creation). |
| `user` | string | User name, IP address, or temporary account (`~2026-...`). |
| `is_bot` | bool | Edit made by a bot account. |
| `is_anonymous` | bool | IP address or temporary account. |
| `is_minor` | bool | Marked as a minor edit. |
| `length_old`, `length_new` | int | Page size in bytes before / after (0 before for a new page). |
| `length_delta` | int | `length_new - length_old`; strongly negative = large deletion. |
| `rev_old`, `rev_new` | int or null | Revision ids; the diff is `rev_old` → `rev_new`. |
| `comment` | string | Edit summary, cut at 500 characters. |

Privacy: `user` can be an IP address (personal data). It is kept only in Kafka (7 days) and is not shown on the dashboard.

## Reading it in Spark (part 2)

```python
from pyspark.sql.types import *
from pyspark.sql.functions import from_json, col, to_timestamp

schema = StructType([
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

edits = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", "localhost:9092")
         .option("subscribe", "edits")
         .option("startingOffsets", "latest")
         .load()
         .select(from_json(col("value").cast("string"), schema).alias("e"))
         .select("e.*")
         .withColumn("event_time", to_timestamp("event_time")))
```

## `alerts` message (to be confirmed by parts 2 and 3)

Proposal: the fields of the window or edit that triggered the alert, plus `alert_id`, `alert_type` (`edit_spike`, `large_anonymous_deletion`, `isolation_forest`), `score`, `window_start`, `window_end`, and `rev_old` / `rev_new` when the alert is about one edit.
