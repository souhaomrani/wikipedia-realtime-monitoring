# Real-time Wikipedia monitoring and anomaly detection

Streaming Data Processing project, Université Paris Cité, M1 2026-2027.
Team: Souha OMRANI, Yanis MOHAMMEDI, LIU Yi, Janis HAMITOUCHE.

Live Wikipedia edits → Kafka → Spark Structured Streaming (windows, Isolation Forest) → MongoDB → live dashboard, with a local LLM that explains alerts.

## Requirements

- Docker Desktop (with Docker Compose)
- Python 3.10+ (to run scripts and the Spark job from your PC)

## Start

```bash
docker compose up -d          # Kafka, topics, Kafka UI, producer (live feed), MongoDB
docker compose logs -f producer
```

- Kafka UI: http://localhost:8085 (topics, messages, consumer lag)
- Kafka from your PC: `localhost:9092`; from a container: `kafka:29092`
- MongoDB: `mongodb://localhost:27017`
- Spark (part 2): `docker compose --profile spark up -d --build spark`
- Local LLM (part 3): `docker compose --profile llm up -d`, then `docker exec -it ollama ollama pull llama3.2:3b`

Stop: `docker compose --profile spark down` (for a full reset, also run `docker compose --profile spark down -v && rm -rf checkpoints/spark`).

## Ingestion (part 1)

```bash
cd ingestion
pip install -r requirements.txt

python producer.py live                                   # live Wikimedia feed → topic edits
python producer.py live --record ../data/sample_edits.jsonl   # same, and save a recording
python producer.py replay ../data/sample_edits.jsonl --speed 5   # offline replay, 5x faster
python check_topic.py                                     # print what arrives on edits
```

Run only one producer at a time: stop the Docker one (`docker compose stop producer`) before running it from your PC.

`replay` rewrites `event_time` to the moment each event is replayed, so windows and the dashboard behave as if it were live. Add `--keep-times` to keep the recorded times.

The message format is in [docs/message_format.md](docs/message_format.md).

## Processing (part 2)

Start Spark with Docker (no local Java/PySpark needed):

```bash
docker compose up -d kafka kafka-init kafka-ui mongodb
docker compose --profile spark up -d --build spark
docker compose logs -f spark
```

Feed recorded edits to test offline (press Ctrl+C after ~20s):

```bash
docker compose run --rm --no-deps producer replay /data/sample_edits.jsonl --speed 5
```

Check MongoDB outputs (`window_stats` and `alerts`) and the Kafka `alerts` topic:

```bash
docker compose --profile spark exec spark python /app/check_output.py
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic alerts --from-beginning --max-messages 5 --timeout-ms 4000
```

The baseline Isolation Forest model is at `spark/models/isolation_forest.joblib` (trained with `spark/train_baseline.py`; replace it with the final model from part 3).

Upgrading from an older local run:
- `dropDuplicatesWithinWatermark(["event_id"])` changes the Spark state schema; keep old checkpoints separate and point `CHECKPOINT_DIR` to a fresh path (replay from `--starting-offsets earliest` if you need to rebuild window stats).
- Kafka now writes to `/var/lib/kafka/data` (`KAFKA_LOG_DIRS`); migrate logs before recreating an older Kafka container if you want to keep prior local data, or run `docker compose --profile spark down -v && rm -rf checkpoints/spark` for a clean start.

## Failure demo

Using Docker (after a few seconds of traffic so the 2-minute watermark has moved forward):

```bash
# duplicate -> alerts=1 AND total_edits in check_output.py increases by only 1
docker compose run --rm -T --no-deps --entrypoint python producer inject_failure.py duplicate

# late event (10 min old) -> alerts=0
docker compose run --rm -T --no-deps --entrypoint python producer inject_failure.py late --minutes 10

# check totals / one event_id in MongoDB
docker compose --profile spark exec spark python /app/check_output.py
docker compose --profile spark exec spark python /app/check_output.py --event-id <EVENT_ID>

# kill and restart -> resumes from checkpoints/spark
docker kill spark
docker compose run --rm -T --no-deps --entrypoint python producer inject_failure.py duplicate
docker start spark
```

Or from your PC:

```bash
python ingestion/inject_failure.py duplicate
python ingestion/inject_failure.py late --minutes 10
```

## Repository layout

| Folder | Part | Owner |
| --- | --- | --- |
| `ingestion/` | Wikimedia producer, Kafka, Docker Compose | Part 1 |
| `spark/` | Spark Structured Streaming job | Part 2 |
| `ml_llm/` | Isolation Forest training, LLM alert service | Part 3 |
| `dashboard/` | MongoDB schema, live dashboard | Part 4 |
| `data/` | recordings (`sample_edits.jsonl`) | all |
| `docs/` | message format, design document | all |
