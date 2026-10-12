# Một image cho cả Airflow lẫn job Spark, để hai phía luôn cùng phiên bản Spark khi lưu/nạp mô hình.
FROM apache/airflow:3.3.2

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir "pyspark[ml]==4.1.3"
