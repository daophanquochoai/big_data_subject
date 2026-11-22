from pathlib import Path

import pytest
from pydantic import ValidationError

from app.settings import Settings


def test_env_overrides_only_the_given_fields_and_is_typed():
    s = Settings.from_env({"KAFKA_BOOTSTRAP": "localhost:9094", "READINGS_PARTITIONS": "6", "STATE_DIR": "/tmp/s",
                           "UNRELATED": "x"})
    assert s.kafka_bootstrap == "localhost:9094" and s.state_dir == Path("/tmp/s")
    assert s.topics == {"sensor.raw": 6, "machine.failed": 1}


def test_bad_env_fails_at_startup():
    with pytest.raises(ValidationError):
        Settings.from_env({"READINGS_PARTITIONS": "0"})
