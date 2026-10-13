FROM python:3.12-slim-bookworm

# Spark 4 cần Java 17; procps vì script khởi động của Spark gọi `ps`.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==4.1.3 numpy pytest

ENV PYTHONPATH=/app/src PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
