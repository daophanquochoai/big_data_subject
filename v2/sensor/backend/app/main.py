"""Ứng dụng FastAPI. Chạy: uvicorn --factory app.main:build"""
import json
import logging
import threading
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from app import truth
from app.api import rest, ws
from app.id_store import IdStore
from app.sinks import KafkaSink
from app.runner import Runner
from app.scenarios import ScenarioStore
from app.settings import Settings
from engine.data import load_dataset
from engine.generators import parametric_model

STATIC = Path(__file__).resolve().parents[1] / "static"  # bản build của FE, chép vào lúc build image


def create_app(runner: Runner, scenarios: ScenarioStore, run_loop: bool = False, truth_dsn: str = "") -> FastAPI:
    @asynccontextmanager
    async def lifespan(_app):
        stop = threading.Event()
        if run_loop:
            threading.Thread(target=runner.loop, args=(stop,), name="runner", daemon=True).start()
        if truth_dsn:
            threading.Thread(target=truth.publish, args=(runner, truth_dsn, stop), name="truth", daemon=True).start()
        yield
        stop.set()

    app = FastAPI(title="Bộ giả lập cảm biến", lifespan=lifespan)
    app.include_router(rest.router(runner, scenarios))
    app.include_router(ws.router(runner))
    if STATIC.is_dir():
        app.mount("/", StaticFiles(directory=STATIC, html=True), name="ui")
    return app


def build() -> FastAPI:
    logging.basicConfig(level=logging.INFO)
    settings = Settings.from_env()
    # Có bảng chia nhóm của phần Spark thì chỉ phát lại Nhóm phát lại, để mô hình không "thấy trước" dữ liệu luồng.
    groups = settings.groups_file
    machines = set(json.loads(groups.read_text())["replay"]) if groups.exists() else None
    logging.info("nguồn: %s", "mọi Máy train" if machines is None else f"{len(machines)} Máy của nhóm phát lại")
    dataset = load_dataset(settings.data_dir, machines)
    parametric_model(dataset)  # khớp một lần lúc khởi động, không để máy parametric đầu tiên làm chậm một nhịp
    sink = KafkaSink(settings.kafka_bootstrap, settings.kafka_linger_ms)
    sink.ensure_topics(settings.topics, settings.kafka_replication_factor)
    runner = Runner(dataset, sink, IdStore(settings.state_dir / "next_id"), settings.readings_topic, settings.failures_topic)
    return create_app(runner, ScenarioStore(settings.state_dir / "scenarios"), run_loop=True,
                      truth_dsn=settings.postgres_dsn)
