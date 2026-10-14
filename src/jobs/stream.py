"""Job luồng: đọc Bản tin từ Kafka, chấm điểm từng Máy mỗi 5 giây, ghi dự đoán vào Postgres.

Chạy trên cụm khi đặt SPARK_MASTER. Không dùng UDF Python: executor không chạy mã của dự án.
"""
import json
import os

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from pdm import spark_session
from pdm.features import MIN_READINGS, SLIDE, window_features
from pdm.labels import RUL_CAP
from pdm.schema import MESSAGE_SCHEMA, MODELS_DIR, NORM_DIR

CORES = 2  # chừa 2 trong 4 core của cụm cho job huấn luyện lại
JDBC_URL = "jdbc:postgresql://postgres:5432/pdm"
JDBC_PROPS = {"user": "pdm", "password": os.environ.get("POSTGRES_PASSWORD", "pdm"), "driver": "org.postgresql.Driver"}

loaded = {}  # Mô hình đang dùng, giữ trong driver giữa các lô


def current_models():
    """Đọc con trỏ mỗi lô; chỉ nạp lại hai mô hình khi phiên bản đổi."""
    with open(f"{MODELS_DIR}/current.json") as f:
        version = json.load(f)["version"]
    if loaded.get("version") != version:
        vdir = f"{MODELS_DIR}/{version}"
        loaded.update(version=version, rul=PipelineModel.load(f"{vdir}/rul"), failing=PipelineModel.load(f"{vdir}/failing"))
        print(f"Mô hình đang dùng: {version}", flush=True)
    return loaded


def score(windows, _batch_id):
    m = current_models()
    # Ít nhất một lần: khởi động lại giữa lô có thể ghi trùng lô đó (Mục 6.6 của tài liệu kiến trúc).
    (m["failing"].transform(m["rul"].transform(windows))
     .select("machine_id", "window_end", F.col("age").alias("cycle"),
             # GBT cộng giá trị các lá nên có thể ra ngoài miền nhãn; RUL không âm và nhãn đã chặn ở RUL_CAP.
             F.least(F.greatest("rul_pred", F.lit(0.0)), F.lit(float(RUL_CAP))).alias("rul_pred"),
             vector_to_array("failing_prob")[1].alias("failing_prob"), F.lit(m["version"]).alias("model_version"))
     .write.jdbc(JDBC_URL, "predictions", "append", JDBC_PROPS))


if __name__ == "__main__":
    spark = spark_session("stream", {
        "spark.cores.max": str(CORES),
        "spark.executor.cores": "1",
        "spark.ui.showConsoleProgress": "false",  # thanh tiến độ làm log của container khó đọc
        # Mặc định 200 tạo 200 kho trạng thái cho phép gom cửa sổ; đổi giá trị này phải xóa checkpoint.
        "spark.sql.shuffle.partitions": str(CORES),
    })
    with open(f"{NORM_DIR}/stats.json") as f:
        stats = spark.createDataFrame(json.load(f))

    readings = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", "sensor.raw")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")  # topic tạo lại hoặc hết hạn lưu thì đọc tiếp, không dừng
        .load()
        .select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m"))
        .select("m.*")
        # Bản tin không phân tích được cho ra các cột null; bỏ thay vì làm dừng truy vấn.
        .where(F.col("machine_id").isNotNull() & F.col("cycle").isNotNull() & F.col("event_time").isNotNull())
        .withWatermark("event_time", "10 seconds")
    )
    (window_features(readings, stats).where(F.col("n_readings") >= MIN_READINGS)
     .writeStream.outputMode("append").foreachBatch(score)
     .option("checkpointLocation", os.environ.get("CHECKPOINT_DIR", "/checkpoints/scoring"))
     .trigger(processingTime=SLIDE)
     .start().awaitTermination())
