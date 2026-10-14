"""Làm sạch Bản tin đọc từ Kafka."""
from pyspark.sql import functions as F

from pdm.schema import MESSAGE_SCHEMA


def parse(raw):
    """Cột value của Kafka -> các cột của Bản tin. Lược đồ không có truth nên đáp án bị bỏ ngay ở đây;
    Bản tin không phân tích được cho ra cột rỗng và bị loại, không làm dừng truy vấn."""
    return (raw.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m")).select("m.*")
            .where(F.col("machine_id").isNotNull() & F.col("cycle").isNotNull() & F.col("event_time").isNotNull()))
