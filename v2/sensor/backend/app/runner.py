"""Luồng phát: mỗi 100 ms một nhịp của đội máy, gửi Bản tin, cập nhật số liệu mỗi giây."""
import logging
import itertools
import threading
import time
from collections import Counter, deque
from datetime import datetime, timezone

import numpy as np

from app.id_store import IdStore
from app.sinks import Sink
from engine.config import Config
from engine.data import Dataset
from engine.fleet import TICKS_PER_SECOND, Fleet, Machine

log = logging.getLogger(__name__)
TICK = 1 / TICKS_PER_SECOND
WATCH_BUFFER = 1000  # Bản tin giữ cho mỗi người đang xem một Máy ảo
RECENT_FAILURES = 10_000  # Sự kiện hỏng chờ ghi vào Postgres; quá thì bỏ cái cũ nhất (Postgres rớt hơn một giờ)


def iso(t: datetime) -> str:
    return t.isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Runner:
    def __init__(self, dataset: Dataset, sink: Sink, ids: IdStore, readings_topic: str, failures_topic: str):
        self.dataset, self.sink, self.ids = dataset, sink, ids
        self.readings_topic, self.failures_topic = readings_topic, failures_topic
        self.config = Config()
        self.running = False
        self.lock = threading.Lock()         # giữ đội máy và bộ đếm nhất quán giữa luồng phát và API
        self.config_lock = threading.Lock()  # đọc-gộp-thay cấu hình từ API là một bước, không ghi đè lẫn nhau
        self.stats = {}
        self.watched = {}  # mã máy -> các bộ đệm, mỗi người đang xem một bộ đệm (thứ tự, Bản tin)
        self.recent_failures = deque(maxlen=RECENT_FAILURES)  # app/truth.py lấy dần để ghi vào Postgres
        self._seq = itertools.count()
        self.reset()

    def update(self, cfg: Config) -> None:
        """Thay nguyên đối tượng cấu hình; luồng phát đọc nó ở đầu mỗi nhịp. Số máy áp ngay, kể cả khi đang dừng."""
        with self.lock:
            self.config = cfg
            self.fleet.resize(cfg)
            self.ids.save(self.fleet.next_id)

    def start(self) -> None:
        self.running = True

    def stop(self) -> None:
        self.running = False

    def reset(self) -> None:
        with self.lock:
            self.running = False
            cfg = self.config
            self.fleet = Fleet(self.dataset, cfg, np.random.default_rng(cfg.seed), self.ids.load())
            self.ids.save(self.fleet.next_id)
            self.counters = Counter({k: 0 for k in ("sent", "failed", "backpressure_dropped", "overruns")})
            self._last_sample = (time.monotonic(), 0, self.sink.acked, self.sink.errors)
        self._update_stats()

    def step(self, now: datetime) -> None:
        cfg = self.config
        with self.lock:
            if not self.running:
                self.sink.poll()  # vẫn nhận báo xác nhận của các Bản tin còn trong hàng đợi
                return
            messages, failures = self.fleet.tick(cfg, iso(now))
            counters = self.counters  # tạo lại giữa chừng thì phần còn lại của nhịp này không lọt vào bộ đếm mới
            # Ghi trước khi gửi: máy vừa sinh chưa phát Bản tin nào, nên dừng ở đâu cũng không dùng lại mã.
            self.ids.save(self.fleet.next_id)
        for m in messages:
            for buf in tuple(self.watched.get(m["machine_id"], ())):
                buf.append((next(self._seq), m))
        out = [(self.failures_topic, f) for f in failures] + [(self.readings_topic, m) for m in messages]
        for i, (topic, value) in enumerate(out):
            if not self.sink.send(topic, value["machine_id"], value):
                counters["backpressure_dropped"] += len(out) - i
                break
            counters["sent"] += 1  # cả hai topic, để so được với số Kafka xác nhận
        counters["failed"] += len(failures)
        self.recent_failures.extend(failures)
        self.sink.poll()

    def _update_stats(self):
        with self.lock:
            now = time.monotonic()
            then, sent, acked, errors = self._last_sample
            dt = max(now - then, 1e-9)
            self._last_sample = (now, self.counters["sent"], self.sink.acked, self.sink.errors)
            self.stats = self._stats(dt, sent, acked, errors)

    def _stats(self, dt, sent, acked, errors):
        return {
            "running": self.running,
            # Thư viện Kafka chỉ báo lỗi kết nối một lần rồi lặng lẽ thử lại: còn Bản tin chờ mà không được
            # xác nhận cái nào trong cả giây thì cũng coi là Kafka hỏng.
            "kafka_ok": self.sink.ok and (self.sink.acked > acked or self.sink.queue_len() == 0),
            "sent_per_s": round((self.counters["sent"] - sent) / dt),
            "acked_per_s": round((self.sink.acked - acked) / dt),
            "alive": len(self.fleet.machines),
            "failed": self.counters["failed"],
            "faults": dict(self.fleet.fault_counts),
            "kafka_errors_per_s": round((self.sink.errors - errors) / dt),  # về 0 khi Kafka trở lại
            "backpressure_dropped": self.counters["backpressure_dropped"],
            "overruns": self.counters["overruns"],
            "queue": self.sink.queue_len(),
        }

    def watch(self, machine_id: str) -> deque:
        buf = deque(maxlen=WATCH_BUFFER)
        self.watched[machine_id] = (*self.watched.get(machine_id, ()), buf)
        return buf

    def unwatch(self, machine_id: str, buf: deque) -> None:
        rest = tuple(b for b in self.watched.get(machine_id, ()) if b is not buf)
        if rest:
            self.watched[machine_id] = rest
        else:
            self.watched.pop(machine_id, None)

    def machine(self, machine_id: str) -> Machine | None:
        with self.lock:
            return next((m for m in self.fleet.machines if m.id == machine_id), None)

    def machines(self) -> list[dict]:
        with self.lock:
            return [{"id": m.id, "method": m.life.method, "base": m.life.base, "params": m.life.params,
                     "cycle": m.cycle, "life": len(m.life.data), "rul": len(m.life.data) - m.cycle}
                    for m in self.fleet.machines]

    def loop(self, stop_event: threading.Event) -> None:
        """Chạy trong luồng riêng: nhịp căn theo đồng hồ, số liệu cập nhật mỗi giây."""
        next_tick, tick = time.monotonic(), 0
        while not stop_event.is_set():
            try:
                self.step(datetime.now(timezone.utc))
            except Exception:
                log.exception("nhịp %d lỗi", tick)
            tick += 1
            if tick % TICKS_PER_SECOND == 0:
                self._update_stats()
            next_tick += TICK
            late = time.monotonic() - next_tick
            if late > 0:
                if self.running:
                    self.counters["overruns"] += 1
                next_tick = time.monotonic()  # không phát dồn để đuổi kịp
            else:
                time.sleep(-late)
