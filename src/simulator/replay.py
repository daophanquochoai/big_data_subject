"""Bộ phát lại: giữ N Máy ảo đang sống, mỗi giây mỗi máy phát một Bản tin vào Kafka.

Dùng: replay.py [--machines 500] [--noise 0.1]
Không dùng Spark; chỉ đọc file C-MAPSS gốc và các file do bước khởi tạo ghi.
"""
import argparse
import json
import random
import time
from datetime import datetime, timezone

from pdm.schema import ALL_SENSORS, NORM_DIR, RAW_DIR, SENSORS, SETTINGS, SUBSETS

TOPIC = "sensor.raw"
# Mã Máy ảo không lặp lại qua các lần khởi động (Lệnh bảo trì có khóa chính theo mã). File nằm trên volume
# của Docker: ghi mỗi giây lên thư mục gắn từ Windows có lúc mất hơn 1 giây.
NEXT_ID = "/state/replay_next_id"


def condition(row):
    """Điều kiện vận hành như pdm.features.with_condition (Python làm tròn .5 về số chẵn, Spark làm tròn lên;
    thiết lập của C-MAPSS không nằm đúng ở .5 nên hai bên cho cùng kết quả)."""
    return f"{round(row['setting1'])}_{round(row['setting2'] * 100)}_{round(row['setting3'])}"


class Fleet:
    """Đội Máy ảo. Nguồn ngẫu nhiên và thời điểm đến từ bên ngoài để kiểm thử được."""

    def __init__(self, lifecycles, sigmas, size, noise, rng, first_id=1):
        # lifecycles: mỗi phần tử là danh sách Bản tin nguồn (thiết lập + 21 cảm biến) theo Chu kỳ 1, 2, ...
        # sigmas: Điều kiện vận hành -> cảm biến -> độ lệch chuẩn, từ bảng thống kê chuẩn hóa.
        self.lifecycles, self.sigmas, self.noise, self.rng = lifecycles, sigmas, noise, rng
        self.next_id = first_id
        # Lúc khởi động mỗi Máy ảo bắt đầu ở Chu kỳ ngẫu nhiên để không hết vòng đời đồng loạt.
        self.live = [self._spawn(random_start=True) for _ in range(size)]

    def _spawn(self, random_start):
        life = self.rng.choice(self.lifecycles)
        vm = [f"vm-{self.next_id:06d}", life, self.rng.randrange(len(life)) if random_start else 0]
        self.next_id += 1
        return vm

    def step(self, now):
        """Một Bản tin cho mỗi Máy ảo đang sống; Máy ảo vừa phát Chu kỳ cuối được thay ngay."""
        event_time = now.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        messages = []
        for i, (vm_id, life, pos) in enumerate(self.live):
            row = life[pos]
            sigma = self.sigmas[condition(row)]
            noisy = {s: row[s] + self.rng.gauss(0, self.noise * sigma[s]) for s in SENSORS}
            messages.append({"machine_id": vm_id, "cycle": pos + 1, "event_time": event_time, **row, **noisy})
            self.live[i] = [vm_id, life, pos + 1] if pos + 1 < len(life) else self._spawn(random_start=False)
        return messages


def load_lifecycles(machines, raw_dir=RAW_DIR):
    """Vòng đời của các Máy nêu tên, đọc thẳng từ file C-MAPSS (mã máy như pdm.schema.read_train)."""
    lives = {}
    for subset in SUBSETS:
        with open(f"{raw_dir}/train_{subset}.txt") as f:
            for line in f:
                v = line.split()
                machine = f"{subset}-{int(v[0]):03d}"
                if machine in machines:
                    lives.setdefault(machine, []).append(dict(zip(SETTINGS + ALL_SENSORS, map(float, v[2:]))))
    return list(lives.values())


def main():
    from confluent_kafka import Producer

    p = argparse.ArgumentParser()
    p.add_argument("--machines", type=int, default=500)
    p.add_argument("--noise", type=float, default=0.1, help="độ lệch nhiễu, tính theo độ lệch chuẩn của cảm biến")
    args = p.parse_args()

    with open(f"{NORM_DIR}/groups.json") as f:
        replay = set(json.load(f)["replay"])
    with open(f"{NORM_DIR}/stats.json") as f:
        sigmas = {r["condition"]: {s: r[f"{s}_sigma"] for s in SENSORS} for r in json.load(f)}
    lifecycles = load_lifecycles(replay)
    assert len(lifecycles) == len(replay), f"có {len(lifecycles)} vòng đời, nhóm phát lại có {len(replay)} Máy"
    try:
        with open(NEXT_ID) as f:
            first_id = int(f.read())
    except FileNotFoundError:
        first_id = 1
    fleet = Fleet(lifecycles, sigmas, args.machines, args.noise, random.Random(), first_id)
    print(f"{args.machines} Máy ảo từ {len(lifecycles)} vòng đời của nhóm phát lại", flush=True)

    producer = Producer({"bootstrap.servers": "kafka:9092", "linger.ms": 20})
    delivered = [0]

    def on_delivery(err, _msg):
        if err:
            print(f"gửi lỗi: {err}", flush=True)
        else:
            delivered[0] += 1

    start = window = time.monotonic()
    tick = 0
    while True:
        began = time.monotonic()
        messages = fleet.step(datetime.now(timezone.utc))
        stepped = time.monotonic()
        # Ghi trước khi gửi: Máy ảo vừa sinh chưa phát Bản tin nào, nên dừng ở bất kỳ đâu cũng không dùng lại mã.
        with open(NEXT_ID, "w") as f:
            f.write(str(fleet.next_id))
        written = time.monotonic()
        for m in messages:
            producer.produce(TOPIC, key=m["machine_id"], value=json.dumps(m), on_delivery=on_delivery)
        produced = time.monotonic()
        # Không chờ broker xác nhận: một lần broker chậm không làm lệch nhịp; thông lượng in ra đếm Bản tin đã xác nhận.
        producer.poll(0)
        tick += 1
        took = time.monotonic() - began
        if took > 1:
            print(f"CẢNH BÁO: nhịp {tick} mất {took:.2f} giây, Bộ phát lại không theo kịp "
                  f"(sinh {stepped - began:.2f}, ghi mã {written - stepped:.2f}, gửi {produced - written:.2f}, "
                  f"poll {time.monotonic() - produced:.2f})", flush=True)
        if tick % 10 == 0:
            now = time.monotonic()
            print(f"{delivered[0] / (now - window):.0f} events/giây", flush=True)
            delivered[0], window = 0, now
        # Căn theo đồng hồ: nhịp k bắt đầu ở giây thứ k kể từ lúc chạy.
        time.sleep(max(0.0, start + tick - time.monotonic()))


if __name__ == "__main__":
    main()
