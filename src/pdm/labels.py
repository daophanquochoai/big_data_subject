"""Nhãn huấn luyện: RUL và Sắp hỏng. Chỉ dùng cho Máy đã chạy tới lúc hỏng."""
from pyspark.sql import Window
from pyspark.sql import functions as F

RUL_CAP = 125        # Máy còn khỏe thì cảm biến chưa cho thấy gì, không bắt mô hình phân biệt
FAILING_WITHIN = 60  # Sắp hỏng = hỏng trong N Chu kỳ tới


def labels(readings):
    """Mỗi dòng: Máy, Chu kỳ, RUL (đã chặn trên) và nhãn Sắp hỏng (theo RUL thật)."""
    true_rul = F.max("cycle").over(Window.partitionBy("machine_id")) - F.col("cycle")
    return readings.select(
        "machine_id",
        "cycle",
        F.least(true_rul, F.lit(RUL_CAP)).cast("double").alias("rul"),
        (true_rul <= FAILING_WITHIN).cast("double").alias("failing"),
    )
