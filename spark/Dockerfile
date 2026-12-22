FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# Spark icin Java calisma ortami
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /uygulama
COPY requirements.txt .
RUN pip install -r requirements.txt

# Kafka baglayicisini imaja gom: konteyner her acilista internetten indirmesin.
ARG KAFKA_PAKETI=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
ENV KAFKA_PAKETI=${KAFKA_PAKETI}
RUN python -c "from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', '${KAFKA_PAKETI}').getOrCreate().stop()"

COPY akis_analizi.py .

CMD ["python", "akis_analizi.py"]
