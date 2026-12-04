"""Số thực tế của đội Máy ảo vào Postgres mỗi giây, để Grafana so với số phần Spark ghi nhận.

sensor_fleet: ảnh chụp các Máy đang phát (thay nguyên mỗi lần ghi; rỗng khi bộ giả lập dừng).
sensor_failures: Sự kiện hỏng bộ giả lập đã phát, ghi thẳng, không qua Kafka/Spark.
"""
import logging
import threading
from collections import deque
from datetime import datetime, timezone

log = logging.getLogger(__name__)

INTERVAL_S = 1
DDL = """
CREATE TABLE IF NOT EXISTS sensor_fleet (
    machine_id text PRIMARY KEY, cycle integer NOT NULL, rul integer NOT NULL, method text NOT NULL,
    seen_at timestamptz NOT NULL);
CREATE TABLE IF NOT EXISTS sensor_failures (
    machine_id text PRIMARY KEY, failed_at timestamptz NOT NULL, last_cycle integer NOT NULL, method text);
"""


def write(conn, machines: list[dict], failures: deque) -> None:
    """Một lần ghi trong một giao dịch. Lỗi thì trả Sự kiện hỏng đã lấy về hàng đợi để lần sau ghi lại."""
    taken = [failures.popleft() for _ in range(len(failures))]
    now = datetime.now(timezone.utc)
    try:
        with conn.transaction(), conn.cursor() as cur:
            if taken:
                cur.executemany("INSERT INTO sensor_failures VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
                                [(f["machine_id"], f["failed_at"], f["last_cycle"], f["method"]) for f in taken])
            cur.execute("DELETE FROM sensor_fleet")
            with cur.copy("COPY sensor_fleet (machine_id, cycle, rul, method, seen_at) FROM STDIN") as copy:
                for m in machines:
                    copy.write_row((m["id"], m["cycle"], m["rul"], m["method"], now))
    except Exception:
        failures.extendleft(reversed(taken))
        raise


def publish(runner, dsn: str, stop: threading.Event) -> None:
    """Chạy trong luồng riêng. Postgres chưa sẵn hoặc rớt thì thử lại ở lần sau, không làm dừng bộ giả lập."""
    import psycopg

    conn = None
    while not stop.wait(INTERVAL_S):
        try:
            if conn is None or conn.closed:
                conn = psycopg.connect(dsn, autocommit=True, connect_timeout=5)
                conn.execute(DDL)
            write(conn, runner.machines() if runner.running else [], runner.recent_failures)
        except Exception as e:
            log.warning("ghi số thực tế vào Postgres: %s", e)
            if conn is not None:
                conn.close()
            conn = None
