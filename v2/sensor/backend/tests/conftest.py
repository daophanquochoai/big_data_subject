from pathlib import Path
import os

import pytest

from app.id_store import IdStore
from app.runner import Runner
from app.settings import Settings
from engine.data import load_dataset

ROOT = Path(__file__).resolve().parents[3]
DATA_DIR = Path(os.environ.get('CMAPSS_DATA_DIR', str(ROOT / 'data/raw/cmapss')))
if not DATA_DIR.is_absolute():
    DATA_DIR = ROOT / DATA_DIR


@pytest.fixture(scope="session")
def ds():
    return load_dataset(DATA_DIR)


def new_runner(ds, sink, state_dir):
    """Runner nối như build() nhưng với sink giả và thư mục trạng thái tạm."""
    settings = Settings(state_dir=state_dir)
    return Runner(ds, sink, IdStore(settings.state_dir / "next_id"), settings.readings_topic, settings.failures_topic)
