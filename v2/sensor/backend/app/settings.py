"""Tham số triển khai, đọc từ biến môi trường cùng tên viết hoa (data_dir <- DATA_DIR).

Khác Cấu hình (engine.config): Settings cố định suốt tiến trình, Cấu hình đổi được khi đang chạy.
Mặc định là giá trị trong container của docker-compose."""
import os
from collections.abc import Mapping
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field


class Settings(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    data_dir: Path = Path("/data/raw/cmapss")
    groups_file: Path = Path("/models/norm_stats/groups.json")  # bảng chia nhóm của phần Spark
    state_dir: Path = Path("/state")                            # volume: Kịch bản, số mã Máy ảo kế tiếp

    kafka_bootstrap: str = "kafka:9092"
    kafka_linger_ms: int = Field(20, ge=0)
    kafka_replication_factor: int = Field(1, ge=1)
    readings_topic: str = "sensor.raw"
    readings_partitions: int = Field(3, ge=1)
    failures_topic: str = "machine.failed"
    failures_partitions: int = Field(1, ge=1)
    postgres_dsn: str = "postgresql://pdm:pdm@postgres:5432/pdm"  # nơi ghi số thực tế cho Grafana; rỗng là tắt

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Settings":
        return cls.model_validate({name: env[name.upper()] for name in cls.model_fields if name.upper() in env})

    @property
    def topics(self) -> dict[str, int]:
        """Tên topic -> số partition."""
        return {self.readings_topic: self.readings_partitions, self.failures_topic: self.failures_partitions}
