from pyspark.sql import SparkSession


def spark_session(name):
    return (
        SparkSession.builder.master("local[*]")
        .appName(name)
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
