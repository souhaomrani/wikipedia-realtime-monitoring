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
- Local LLM (part 3): `docker compose --profile llm up -d`, then `docker exec -it ollama ollama pull llama3.2:3b`

Stop: `docker compose down` (add `-v` to also delete Kafka and MongoDB data).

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

## Failure demo

```bash
python ingestion/inject_failure.py duplicate          # same event twice → suppressed by event_id
python ingestion/inject_failure.py late --minutes 10  # late event → dropped by the watermark
```

Kill and restart: stop the Spark job, restart it; it resumes from its checkpoint and Kafka replays what it missed.

## Repository layout

| Folder | Part | Owner |
| --- | --- | --- |
| `ingestion/` | Wikimedia producer, Kafka, Docker Compose | Part 1 |
| `spark/` | Spark Structured Streaming job | Part 2 |
| `ml_llm/` | Isolation Forest training, LLM alert service | Part 3 |
| `dashboard/` | MongoDB schema, live dashboard | Part 4 |
| `data/` | recordings (`sample_edits.jsonl`) | all |
| `docs/` | message format, design document | all |
