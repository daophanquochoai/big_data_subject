from collections import deque
from contextlib import contextmanager

import pytest

from app.truth import write

FAILURE = {"machine_id": "vm-1", "failed_at": "2026-12-04T00:00:00+00:00", "last_cycle": 200, "method": "gauss"}
MACHINE = {"id": "vm-2", "cycle": 10, "rul": 190, "method": "warp"}


class FakeConn:
    """Ghi lại câu lệnh; broken=True thì COPY lỗi như Postgres rớt giữa chừng."""

    def __init__(self, broken=False):
        self.broken, self.executed, self.rows = broken, [], []

    @contextmanager
    def transaction(self):
        yield

    @contextmanager
    def cursor(self):
        yield self

    def execute(self, sql):
        self.executed.append(sql)

    def executemany(self, sql, rows):
        self.executed.append((sql, rows))

    @contextmanager
    def copy(self, _sql):
        if self.broken:
            raise ConnectionError("rớt")
        yield self

    def write_row(self, row):
        self.rows.append(row)


def test_write_replaces_fleet_and_records_failures():
    conn, failures = FakeConn(), deque([FAILURE])
    write(conn, [MACHINE], failures)
    assert conn.executed[0][1] == [("vm-1", FAILURE["failed_at"], 200, "gauss")]
    assert conn.executed[1] == "DELETE FROM sensor_fleet"
    assert [r[:4] for r in conn.rows] == [("vm-2", 10, 190, "warp")]
    assert not failures


def test_failed_write_keeps_failures_in_order_for_the_next_try():
    later = {**FAILURE, "machine_id": "vm-3"}
    failures = deque([FAILURE, later])
    with pytest.raises(ConnectionError):
        write(FakeConn(broken=True), [MACHINE], failures)
    assert list(failures) == [FAILURE, later]
