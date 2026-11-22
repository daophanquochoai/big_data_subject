"""Đội Máy ảo: giữ đúng N máy, mỗi nhịp 100 ms phát Bản tin theo tốc độ k, thay máy hết vòng đời."""
from collections import Counter
from dataclasses import dataclass

import numpy as np

from engine.config import Config
from engine.data import COLUMNS, Dataset, add_noise
from engine.faults import FaultInjector
from engine.generators import Life, generate

TICKS_PER_SECOND = 10
FULL = 1000  # bộ đếm tính bằng phần nghìn Chu kỳ, số nguyên để k × 0,1 cộng dồn không sai số
MACHINE_ID = "vm-{:06d}"


@dataclass
class Machine:
    id: str
    life: Life
    sigma: np.ndarray    # σ của 16 cảm biến mang thông tin ở từng Chu kỳ
    cycle: int           # số Chu kỳ đã phát
    phase: int = 0       # bộ đếm tới Bản tin kế tiếp, phần nghìn Chu kỳ


class Fleet:
    """Nguồn ngẫu nhiên và thời điểm đến từ bên ngoài, để cùng hạt giống cho cùng chuỗi Bản tin."""

    def __init__(self, dataset: Dataset, cfg: Config, rng: np.random.Generator, first_id: int):
        self.dataset, self.rng, self.next_id = dataset, rng, first_id
        self.machines = []  # theo thứ tự sinh: máy mới nhất ở cuối
        self.faults = FaultInjector(TICKS_PER_SECOND)
        self.resize(cfg)

    def _spawn(self, cfg: Config, random_start: bool) -> Machine:
        methods = sorted(cfg.method_weights)
        w = np.array([cfg.method_weights[m] for m in methods])
        life = generate(methods[self.rng.choice(len(methods), p=w / w.sum())], self.dataset, self.rng, cfg)
        # Đội ban đầu và máy thêm vào bắt đầu giữa vòng đời để không hỏng đồng loạt; máy thay thế bắt đầu từ Chu kỳ 1.
        start = int(self.rng.integers(len(life.data))) if random_start else 0
        # Pha bộ đếm ngẫu nhiên: nếu mọi máy cùng bắt đầu từ 0 thì ở k ≤ 1 cả đội phát dồn vào cùng một nhịp.
        machine = Machine(MACHINE_ID.format(self.next_id), life, self.dataset.sigma_rows(life.data), start,
                          int(self.rng.integers(FULL)))
        self.next_id += 1
        return machine

    def resize(self, cfg: Config) -> None:
        del self.machines[cfg.machines:]  # bớt máy mới nhất, không coi là hỏng
        while len(self.machines) < cfg.machines:
            self.machines.append(self._spawn(cfg, random_start=True))

    @property
    def fault_counts(self) -> Counter:
        return self.faults.counts

    def tick(self, cfg: Config, event_time: str) -> tuple[list[dict], list[dict]]:
        """Một nhịp: trả về (Bản tin sau khi chèn lỗi, sự kiện hỏng)."""
        self.resize(cfg)
        step = round(cfg.speed * FULL / TICKS_PER_SECOND)
        emitting = []
        for m in self.machines:
            m.phase += step
            if m.phase >= FULL:  # k ≤ 10 nên tối đa một Bản tin mỗi máy mỗi nhịp
                m.phase -= FULL
                emitting.append(m)
        if not emitting:
            return self.faults.apply([], cfg, self.rng), []

        rows = np.array([m.life.data[m.cycle] for m in emitting])
        sigma = np.array([m.sigma[m.cycle] for m in emitting])
        add_noise(rows, sigma, cfg.noise, self.rng)

        messages, failures, failed = [], [], []
        for m, row in zip(emitting, rows.tolist()):
            m.cycle += 1
            length = len(m.life.data)
            messages.append({"machine_id": m.id, "cycle": m.cycle, "event_time": event_time, **dict(zip(COLUMNS, row)),
                             "truth": {"rul": length - m.cycle, "method": m.life.method, "fault": None}})
            if m.cycle == length:
                failed.append(m)
                failures.append({"machine_id": m.id, "failed_at": event_time, "last_cycle": length,
                                 "method": m.life.method, "base": m.life.base, "params": m.life.params})
        for m in failed:
            self.machines.remove(m)
            self.machines.append(self._spawn(cfg, random_start=False))
        return self.faults.apply(messages, cfg, self.rng), failures
