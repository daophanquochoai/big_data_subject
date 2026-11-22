"""Gửi Bản tin vào Kafka. tests/fakes.py có MemorySink cùng giao diện."""
import logging
import time
from typing import Protocol

import orjson

log = logging.getLogger(__name__)

TOPIC_CREATE_TIMEOUT_S = 15
ERROR_WINDOW_S = 5  # Kafka coi là ổn khi chừng này giây không có lỗi


class Sink(Protocol):
    """Nơi Runner gửi Bản tin và Sự kiện hỏng."""
    acked: int
    errors: int

    @property
    def ok(self) -> bool: ...
    def send(self, topic: str, key: str, value: dict) -> bool: ...
    def poll(self) -> None: ...
    def queue_len(self) -> int: ...


class KafkaSink:
    def __init__(self, bootstrap: str, linger_ms: int):
        from confluent_kafka import Producer

        self.bootstrap = bootstrap
        self.acked = self.errors = 0
        self.last_error_at = float("-inf")
        self.producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": linger_ms, "error_cb": self._on_error})

    def ensure_topics(self, topics: dict[str, int], replication_factor: int) -> None:
        """topics: tên -> số partition. Tạo nếu chưa có, không dựa vào tự tạo của broker vì số partition khác nhau."""
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient({"bootstrap.servers": self.bootstrap})  # giữ tham chiếu tới khi xong, nếu không lệnh bị hủy
        futures = admin.create_topics([NewTopic(name, partitions, replication_factor)
                                       for name, partitions in topics.items()])
        for name, f in futures.items():
            try:
                f.result(timeout=TOPIC_CREATE_TIMEOUT_S)
                log.info("đã tạo topic %s", name)
            except Exception as e:  # đã có topic, hoặc Kafka chưa sẵn: trạng thái Kafka hiện trên giao diện
                log.info("topic %s: %s", name, e)

    def _on_error(self, err):
        self.errors += 1
        self.last_error_at = time.monotonic()
        log.warning("Kafka: %s", err)

    def _delivered(self, err, _msg):
        if err:
            self._on_error(err)
        else:
            self.acked += 1

    def send(self, topic: str, key: str, value: dict) -> bool:
        """False khi hàng đợi gửi đầy; bên gọi bỏ phần còn lại của nhịp thay vì để tiến trình chết."""
        try:
            self.producer.produce(topic, key=key, value=orjson.dumps(value), on_delivery=self._delivered)
        except BufferError:
            return False
        return True

    def poll(self) -> None:
        self.producer.poll(0)  # không chờ xác nhận: broker chậm không làm lệch nhịp

    def queue_len(self) -> int:
        return len(self.producer)

    @property
    def ok(self) -> bool:
        return time.monotonic() - self.last_error_at > ERROR_WINDOW_S
