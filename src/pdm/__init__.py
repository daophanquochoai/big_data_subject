import os

from pyspark.sql import SparkSession


def spark_session(name, conf=None):
    """Master lấy từ SPARK_MASTER (ví dụ spark://spark-master:7077), mặc định một tiến trình."""
    return (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[*]"))
        .appName(name)
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config(map=conf or {})
        .getOrCreate()
    )
