"""Đối chiếu kho Bản tin với đáp án của bộ giả lập trong một khoảng event_time.

Dùng: evaluate_cleaning.py <từ> <tới>   (ISO-8601 UTC, ví dụ 2026-10-15T12:50:00)
Đọc lại topic sensor.raw bằng lược đồ CÓ truth. Đây là job đánh giá, không phải đường xử lý:
chỉ ở đây mới được nhìn đáp án.
"""
import json
import os
import sys
from datetime import datetime, timedelta

from pyspark.sql import functions as F

from pdm import spark_session
from pdm.schema import LAKE_DIR, MESSAGE_SCHEMA

TRUTH_SCHEMA = MESSAGE_SCHEMA + ", truth STRUCT<rul: INT, method: STRING, fault: STRING>"

if __name__ == "__main__":
    start, end = (datetime.fromisoformat(a) for a in sys.argv[1:3])
    spark = spark_session("evaluate-cleaning")
    ms = lambda t: str(int(t.timestamp() * 1000))  # noqa: E731
    in_range = F.col("event_time").between(start, end)

    # Bản tin trễ được ghi vào Kafka muộn hơn event_time: đọc rộng thêm một phút mỗi đầu rồi lọc theo event_time.
    sent = (spark.read.format("kafka").option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
            .option("subscribe", "sensor.raw")
            .option("startingTimestamp", ms(start - timedelta(minutes=1)))
            .option("endingTimestamp", ms(end + timedelta(minutes=1)))
            .load()
            .select(F.from_json(F.col("value").cast("string"), TRUTH_SCHEMA).alias("m")).select("m.*")
            .where(in_range).cache())
    lake = spark.read.parquet(f"{LAKE_DIR}/readings").where(in_range).cache()

    faults = {r.fault or "none": r["count"] for r in sent.groupBy(F.col("truth.fault").alias("fault")).count().collect()}
    report = {
        "range": [start.isoformat(), end.isoformat()],
        "kafka_messages": sent.count(),
        "kafka_by_fault": faults,
        "kafka_distinct_machine_cycle": sent.select("machine_id", "cycle").distinct().count(),
        "lake_rows": lake.count(),
        "lake_distinct_machine_cycle": lake.select("machine_id", "cycle").distinct().count(),
        "lake_rows_not_in_kafka": lake.select("machine_id", "cycle").subtract(sent.select("machine_id", "cycle")).count(),
    }
    print(json.dumps(report, indent=1))
