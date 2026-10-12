"""Giai đoạn 0: kiểm chứng đường Kafka -> Structured Streaming -> mô hình MLlib trong foreachBatch -> Postgres.

Dùng mô hình giả trên hai cảm biến; chỉ để thử phiên bản và cách ghép nối, không phải mã của hệ thống.
"""
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

MODEL_PATH = "/models/spike"
JDBC_URL = "jdbc:postgresql://postgres:5432/pdm"

spark = SparkSession.builder.appName("spike-foreachbatch").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

train = (
    spark.range(200)
    .select((F.col("id") % 50).cast("double").alias("s1"), F.rand(seed=1).alias("s2"))
    .withColumn("label", 100 - 2 * F.col("s1"))
)
pipeline = Pipeline(stages=[
    VectorAssembler(inputCols=["s1", "s2"], outputCol="features"),
    GBTRegressor(maxIter=5),
])
# Lưu rồi nạp lại, đúng đường mà DAG huấn luyện và job luồng sẽ đi.
pipeline.fit(train).write().overwrite().save(MODEL_PATH)
model = PipelineModel.load(MODEL_PATH)

schema = "machine_id STRING, cycle INT, event_time TIMESTAMP, s1 DOUBLE, s2 DOUBLE"
readings = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "sensor.raw")
    .option("startingOffsets", "earliest")
    .load()
    .select(F.from_json(F.col("value").cast("string"), schema).alias("r"))
    .select("r.*")
)


def score(batch, batch_id):
    (
        model.transform(batch)
        .select("machine_id", "cycle", "event_time", F.col("prediction").alias("rul"))
        .write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", "spike_predictions")
        .option("user", "pdm")
        .option("password", "pdm")
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )


query = (
    readings.writeStream.foreachBatch(score)
    .option("checkpointLocation", "/data/checkpoints/spike")
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()
