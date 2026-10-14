"""Luồng phát: mỗi 100 ms một nhịp của đội máy, gửi Bản tin, cập nhật số liệu mỗi giây."""
import logging
import itertools
import threading
import time
from collections import Counter, deque
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from engine.config import Config
from engine.fleet import TICKS_PER_SECOND, Fleet

log = logging.getLogger(__name__)
TICK = 1 / TICKS_PER_SECOND


def iso(t):
    return t.isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Runner:
    def __init__(self, ds, sink, state_dir):
        self.ds, self.sink = ds, sink
        self.state = Path(state_dir)
        self.state.mkdir(parents=True, exist_ok=True)
        self.config = Config()
        self.running = False
        self.lock = threading.Lock()  # giữ đội máy nhất quán giữa luồng phát và API
        self.stats = {}
        self.watched = {}  # mã máy -> deque các (thứ tự, Bản tin) gần nhất, chỉ cho máy đang có người xem
        self._seq = itertools.count()
        self.reset()

    # Mã Máy ảo không lặp lại qua các lần tạo lại hay khởi động lại: số kế tiếp nằm trên volume.
    def _read_next_id(self):
        try:
            return int((self.state / "next_id").read_text())
        except FileNotFoundError:
            return 1

    def _save_next_id(self):
        self.saved_id = self.fleet.next_id
        (self.state / "next_id").write_text(str(self.saved_id))

    def update(self, cfg):
        self.config = cfg  # thay nguyên đối tượng; luồng phát đọc cấu hình ở đầu mỗi nhịp

    def start(self):
        self.running = True

    def stop(self):
        self.running = False

    def reset(self):
        with self.lock:
            self.running = False
            cfg = self.config
            self.fleet = Fleet(self.ds, cfg, np.random.default_rng(cfg.seed), self._read_next_id())
            self._save_next_id()
            self.counters = Counter({k: 0 for k in ("sent", "failed", "backpressure_dropped", "overruns")})
            self._mark = (time.monotonic(), 0, self.sink.acked)
        self._update_stats()

    def step(self, now):
        cfg = self.config
        with self.lock:
            if not self.running:
                return
            messages, failures = self.fleet.tick(cfg, iso(now))
            # Ghi trước khi gửi: máy vừa sinh chưa phát Bản tin nào, nên dừng ở đâu cũng không dùng lại mã.
            if self.fleet.next_id != self.saved_id:
                self._save_next_id()
        for m in messages:
            if (buf := self.watched.get(m["machine_id"])) is not None:
                buf.append((next(self._seq), m))
        out = [("machine.failed", f) for f in failures] + [("sensor.raw", m) for m in messages]
        for i, (topic, value) in enumerate(out):
            if not self.sink.send(topic, value["machine_id"], value):
                self.counters["backpressure_dropped"] += len(out) - i
                break
            if topic == "sensor.raw":
                self.counters["sent"] += 1
        self.counters["failed"] += len(failures)
        self.sink.poll()

    def _update_stats(self):
        now = time.monotonic()
        then, sent, acked = self._mark
        dt = max(now - then, 1e-9)
        self._mark = (now, self.counters["sent"], self.sink.acked)
        self.stats = {
            "running": self.running,
            "kafka_ok": self.sink.ok,
            "sent_per_s": round((self.counters["sent"] - sent) / dt),
            "acked_per_s": round((self.sink.acked - acked) / dt),
            "alive": len(self.fleet.machines),
            "failed": self.counters["failed"],
            "faults": dict(self.fleet.fault_counts),
            "kafka_errors": self.sink.errors,
            "backpressure_dropped": self.counters["backpressure_dropped"],
            "overruns": self.counters["overruns"],
            "queue": self.sink.queue_len(),
        }

    def watch(self, machine_id):
        return self.watched.setdefault(machine_id, deque(maxlen=1000))

    def unwatch(self, machine_id, buf):
        if self.watched.get(machine_id) is buf:
            del self.watched[machine_id]

    def machine(self, machine_id):
        with self.lock:
            return next((m for m in self.fleet.machines if m.id == machine_id), None)

    def machines(self):
        with self.lock:
            return [{"id": m.id, "method": m.life.method, "base": m.life.base, "params": m.life.params,
                     "cycle": m.pos, "life": len(m.life.data), "rul": len(m.life.data) - m.pos}
                    for m in self.fleet.machines]

    def loop(self, stop_event):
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
