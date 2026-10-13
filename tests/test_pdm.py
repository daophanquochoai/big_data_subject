import pytest
from pyspark.sql import functions as F

from pdm import spark_session
from pdm.features import normalize, window_features
from pdm.gate import accepts
from pdm.labels import labels
from pdm.schema import SENSORS


@pytest.fixture(scope="session")
def spark():
    return spark_session("tests")


GROUND = (0.0, 0.0, 100.0)      # Điều kiện vận hành "0_0_100"
CRUISE = (20.0, 0.70, 100.0)    # Điều kiện vận hành "20_70_100"


def readings(spark, rows):
    """rows: (machine_id, cycle, (setting1, setting2, setting3), s2). Cảm biến khác bằng 0."""
    others = [s for s in SENSORS if s != "s2"]
    data = [(m, c, float(c), *st, float(s2), *[0.0] * len(others)) for m, c, st, s2 in rows]
    cols = ["machine_id", "cycle", "ts", "setting1", "setting2", "setting3", "s2", *others]
    df = spark.createDataFrame(data, cols)
    return df.withColumn("event_time", F.timestamp_seconds("ts")).drop("ts")


@pytest.fixture(scope="session")
def stats(spark):
    """s2: trung bình 10, độ lệch 2 ở GROUND; trung bình 100, độ lệch 5 ở CRUISE."""
    others = [s for s in SENSORS if s != "s2"]
    cols = ["condition", "s2_mu", "s2_sigma"]
    cols += [f"{s}_{k}" for s in others for k in ("mu", "sigma")]
    rows = [("0_0_100", 10.0, 2.0, *[0.0, 1.0] * len(others)),
            ("20_70_100", 100.0, 5.0, *[0.0, 1.0] * len(others))]
    return spark.createDataFrame(rows, cols)


def test_window_mean_and_std_match_hand_computed_values(spark, stats):
    # s2 = 10 + 2 * Chu kỳ, nên giá trị chuẩn hóa bằng đúng Chu kỳ.
    df = readings(spark, [("m1", c, GROUND, 10 + 2 * c) for c in range(1, 41)])
    by_age = {r.age: r for r in window_features(df, stats).collect()}

    # Cửa sổ kết thúc ở giây 30 chứa Chu kỳ 1..29: trung bình 15, phương sai mẫu 29*30/12.
    assert by_age[29].n_readings == 29
    assert by_age[29].s2_mean == pytest.approx(15.0)
    assert by_age[29].s2_std == pytest.approx(8.514693, abs=1e-5)
    # Cửa sổ đủ 30 Bản tin, Chu kỳ 5..34: trung bình 19.5, phương sai mẫu 30*31/12.
    assert by_age[34].n_readings == 30
    assert by_age[34].s2_mean == pytest.approx(19.5)
    assert by_age[34].s2_std == pytest.approx(8.803408, abs=1e-5)


def test_same_raw_value_normalizes_differently_per_operating_condition(spark, stats):
    df = readings(spark, [("m1", 1, GROUND, 110.0), ("m1", 2, CRUISE, 110.0)])
    s2 = {r.cycle: r.s2 for r in normalize(df, stats).collect()}

    assert s2[1] == pytest.approx(50.0)  # (110 - 10) / 2
    assert s2[2] == pytest.approx(2.0)   # (110 - 100) / 5


def test_settings_just_below_zero_belong_to_the_ground_condition(spark, stats):
    df = readings(spark, [("m1", 1, (-0.0007, -0.0004, 100.0), 110.0)])

    assert [r.s2 for r in normalize(df, stats).collect()] == [pytest.approx(50.0)]


@pytest.fixture(scope="session")
def rul_by_cycle(spark):
    """Một Máy sống 200 Chu kỳ."""
    df = readings(spark, [("m1", c, GROUND, 0.0) for c in range(1, 201)])
    return {r.cycle: r for r in labels(df).collect()}


def test_last_reading_has_zero_rul(rul_by_cycle):
    assert rul_by_cycle[200].rul == 0


def test_rul_is_capped_at_125(rul_by_cycle):
    assert rul_by_cycle[1].rul == 125    # RUL thật 199
    assert rul_by_cycle[75].rul == 125   # RUL thật 125
    assert rul_by_cycle[76].rul == 124


def test_failing_label_flips_at_60_cycles_left(rul_by_cycle):
    assert rul_by_cycle[140].failing == 1  # RUL thật 60
    assert rul_by_cycle[139].failing == 0  # RUL thật 61


def test_sixteen_informative_sensors():
    assert len(SENSORS) == 16
    assert not {"s1", "s5", "s16", "s18", "s19"} & set(SENSORS)


CURRENT = {"rul_rmse": 18.0, "failing_f1": 0.86}


def test_gate_accepts_lower_rmse_with_f1_not_lower():
    assert accepts({"rul_rmse": 17.9, "failing_f1": 0.86}, CURRENT)


def test_gate_rejects_candidate_that_is_only_equal():
    assert not accepts(dict(CURRENT), CURRENT)


def test_gate_rejects_lower_rmse_when_f1_drops():
    assert not accepts({"rul_rmse": 15.0, "failing_f1": 0.85}, CURRENT)
