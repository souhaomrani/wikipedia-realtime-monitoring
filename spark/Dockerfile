FROM python:3.11-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Cache spark-sql-kafka jars at build time
RUN python -c "from pyspark.sql import SparkSession; \
    s = SparkSession.builder.master('local[1]') \
      .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3') \
      .config('spark.jars.ivy', '/tmp/ivy').getOrCreate(); \
    s.stop()" \
    && JARS_DIR=$(python -c "import pyspark, pathlib; print(pathlib.Path(pyspark.__file__).parent / 'jars')") \
    && cp /tmp/ivy/jars/*.jar "$JARS_DIR/" \
    && rm -rf /tmp/ivy

COPY . /app

ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-u", "/app/streaming_job.py", "--no-kafka-package"]
