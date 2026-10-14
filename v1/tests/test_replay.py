import random
from datetime import datetime, timezone

from pdm.schema import ALL_SENSORS, SENSORS, SETTINGS
from simulator.replay import Fleet

NOW = datetime(2026, 10, 15, 9, 30, 12, tzinfo=timezone.utc)


def life(n, setting1=0.0):
    """Vòng đời n Chu kỳ ở Điều kiện vận hành "0_0_100" (hoặc "20_70_100"); cảm biến i bằng i + Chu kỳ."""
    settings = {"setting1": setting1, "setting2": 0.7 if setting1 else 0.0, "setting3": 100.0}
    return [{**settings, **{s: float(i + c) for i, s in enumerate(ALL_SENSORS)}} for c in range(1, n + 1)]


SIGMAS = {"0_0_100": dict.fromkeys(SENSORS, 1.0), "20_70_100": dict.fromkeys(SENSORS, 2.0)}


def fleet(size=3, lifecycles=None):
    return Fleet(lifecycles or [life(4), life(6, 20.0)], SIGMAS, size, noise=0.1, rng=random.Random(0))


def test_one_message_per_live_machine_every_tick():
    f = fleet()
    for _ in range(20):
        messages = f.step(NOW)
        assert len(messages) == 3
        assert len({m["machine_id"] for m in messages}) == 3


def test_cycle_grows_by_one_per_tick():
    f = fleet(size=1, lifecycles=[life(50)])
    first, second = f.step(NOW)[0], f.step(NOW)[0]  # hạt giống cố định không rơi vào Chu kỳ cuối

    assert second["machine_id"] == first["machine_id"]
    assert second["cycle"] == first["cycle"] + 1


def test_finished_machine_is_replaced_by_a_new_id_starting_at_cycle_one():
    f = fleet(size=2)
    first = {m["machine_id"] for m in f.step(NOW)}
    last_cycle = {}
    for _ in range(30):
        for m in f.step(NOW):
            if m["machine_id"] in last_cycle:
                assert m["cycle"] == last_cycle[m["machine_id"]] + 1
            elif m["machine_id"] not in first:
                assert m["cycle"] == 1
            last_cycle[m["machine_id"]] = m["cycle"]
    # Mỗi mã chỉ xuất hiện trong một đoạn liên tục, nên Chu kỳ tăng đều ở trên nghĩa là không mã nào bị dùng lại.
    assert len(last_cycle) > 6


def test_settings_are_exact_and_informative_sensors_are_noisy():
    m = fleet(size=1, lifecycles=[life(10)]).step(NOW)[0]
    source = life(10)[m["cycle"] - 1]

    assert {k: m[k] for k in SETTINGS} == {k: source[k] for k in SETTINGS}
    assert all(m[s] != source[s] for s in SENSORS)
    assert all(m[s] == source[s] for s in set(ALL_SENSORS) - set(SENSORS))


def test_message_has_every_schema_field():
    m = fleet().step(NOW)[0]

    assert list(m) == ["machine_id", "cycle", "event_time", *SETTINGS, *ALL_SENSORS]
    assert m["machine_id"].startswith("vm-") and len(m["machine_id"]) == 9
    assert m["event_time"] == "2026-10-15T09:30:12.000Z"
