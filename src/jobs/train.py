"""Huấn luyện một phiên bản mới: mô hình hồi quy RUL và mô hình phân lớp Sắp hỏng."""
import json
import os
from datetime import datetime, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from pdm import spark_session
from pdm.features import FEATURES, MIN_READINGS, SLIDE, WINDOW, window_features
from pdm.labels import FAILING_WITHIN, RUL_CAP, labels
from pdm.schema import MODELS_DIR, NORM_DIR, read_train

PARAMS = {"maxIter": 50, "maxDepth": 5, "stepSize": 0.1, "seed": 42}


def dataset(readings, stats):
    """Cửa sổ đủ Bản tin, gắn nhãn tại Chu kỳ lớn nhất của cửa sổ."""
    features = window_features(readings, stats).where(F.col("n_readings") >= MIN_READINGS)
    return features.join(labels(readings).withColumnRenamed("cycle", "age"), ["machine_id", "age"])


def pipeline(name, estimator):
    # Tên cột riêng cho từng mô hình để job luồng áp nối tiếp cả hai lên cùng một bảng.
    return Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol=f"{name}_features"), estimator])


if __name__ == "__main__":
    spark = spark_session("train")
    with open(f"{NORM_DIR}/groups.json") as f:
        groups = json.load(f)
    with open(f"{NORM_DIR}/stats.json") as f:
        stats = spark.createDataFrame(json.load(f))

    readings = read_train(spark)
    train = dataset(readings.where(F.col("machine_id").isin(groups["train"])), stats).cache()
    val = dataset(readings.where(F.col("machine_id").isin(groups["validation"])), stats).cache()

    rul = pipeline("rul", GBTRegressor(
        featuresCol="rul_features", labelCol="rul", predictionCol="rul_pred", **PARAMS)).fit(train)
    failing = pipeline("failing", GBTClassifier(
        featuresCol="failing_features", labelCol="failing", predictionCol="failing_pred", **PARAMS
    ).setRawPredictionCol("failing_raw").setProbabilityCol("failing_prob")).fit(train)

    version = datetime.now(timezone.utc).strftime("v%Y%m%dT%H%M")
    vdir = f"{MODELS_DIR}/{version}"
    rul.save(f"{vdir}/rul")
    failing.save(f"{vdir}/failing")
    # Đo bằng mô hình nạp lại từ đĩa: nếu lưu hoặc nạp hỏng thì job dừng ở đây.
    scored = PipelineModel.load(f"{vdir}/failing").transform(PipelineModel.load(f"{vdir}/rul").transform(val))

    mean_rul = train.agg(F.avg("rul")).first()[0]
    hit, flagged = F.col("failing") == 1, F.col("failing_pred") == 1
    m = scored.agg(
        F.sqrt(F.avg((F.col("rul_pred") - F.col("rul")) ** 2)).alias("rmse"),
        F.sqrt(F.avg((F.lit(mean_rul) - F.col("rul")) ** 2)).alias("baseline"),
        F.sum((hit & flagged).cast("int")).alias("tp"),
        F.sum((~hit & flagged).cast("int")).alias("fp"),
        F.sum((hit & ~flagged).cast("int")).alias("fn"),
    ).first()
    precision, recall = m.tp / (m.tp + m.fp), m.tp / (m.tp + m.fn)

    metrics = {
        "version": version,
        "measured_on": "nhóm kiểm định",
        "rul_rmse": m.rmse,
        "rul_rmse_constant_baseline": m.baseline,
        "failing_precision": precision,
        "failing_recall": recall,
        "failing_f1": 2 * precision * recall / (precision + recall),
        "train": {"machines": len(groups["train"]), "windows": train.count()},
        "validation": {"machines": len(groups["validation"]), "windows": val.count()},
        "params": PARAMS,
        "labels": {"rul_cap": RUL_CAP, "failing_within": FAILING_WITHIN},
        "windows": {"window": WINDOW, "slide": SLIDE, "min_readings": MIN_READINGS},
        "n_features": len(FEATURES),
        "spark": spark.version,
    }
    with open(f"{vdir}/metrics.json", "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=1, ensure_ascii=False)
    print(json.dumps(metrics, indent=1, ensure_ascii=False))
    assert m.rmse < m.baseline, "mô hình hồi quy không hơn dự đoán hằng số; kiểm tra bước chuẩn hóa"

    # Chỉ tạo con trỏ cho phiên bản đầu tiên; thay Mô hình đang dùng là việc của Cổng kiểm định.
    current = f"{MODELS_DIR}/current.json"
    if not os.path.exists(current):
        with open(f"{current}.tmp", "w") as f:
            json.dump({"version": version}, f)
        os.replace(f"{current}.tmp", current)  # đổi tên để job luồng không đọc phải file dở dang
        print(f"Mô hình đang dùng: {version}")
