"""REST điều khiển bộ giả lập."""
from collections.abc import Iterator
from contextlib import contextmanager

from fastapi import APIRouter, HTTPException, Response

from app.api.schemas import PreviewRequest, merge, validated
from app.preview import preview
from app.runner import Runner
from app.scenarios import InvalidName, ScenarioStore
from engine.data import COLUMNS

PAGE_SIZE = 50
SORTABLE = {"id", "method", "cycle", "life", "rul"}


@contextmanager
def scenario_errors() -> Iterator[None]:
    try:
        yield
    except InvalidName:
        raise HTTPException(422, [{"loc": ["name"], "msg": "tên chỉ gồm chữ, số, - và _, tối đa 64 ký tự"}])
    except FileNotFoundError:
        raise HTTPException(404, "không có kịch bản này")


def router(runner: Runner, scenarios: ScenarioStore) -> APIRouter:
    api = APIRouter()

    @api.get("/api/config")
    def get_config():
        return runner.config.model_dump()

    @api.patch("/api/config")
    def patch_config(body: dict):
        with runner.config_lock:
            cfg = validated(merge(runner.config.model_dump(), body))
            runner.update(cfg)
        return cfg.model_dump()

    @api.get("/api/status")
    def status():
        return {"running": runner.running, "kafka_ok": runner.sink.ok}

    @api.post("/api/start")
    def start():
        runner.start()
        return status()

    @api.post("/api/stop")
    def stop():
        runner.stop()
        return status()

    @api.post("/api/reset")
    def reset():
        runner.reset()
        return status()

    @api.get("/api/machines")
    def machines(method: str | None = None, sort: str = "id", desc: bool = False, page: int = 1):
        if sort not in SORTABLE:
            raise HTTPException(422, [{"loc": ["sort"], "msg": f"chỉ sắp được theo {sorted(SORTABLE)}"}])
        items = [m for m in runner.machines() if method is None or m["method"] == method]
        items.sort(key=lambda m: m[sort], reverse=desc)
        start = (max(page, 1) - 1) * PAGE_SIZE
        return {"total": len(items), "page_size": PAGE_SIZE, "items": items[start:start + PAGE_SIZE]}

    @api.get("/api/machines/{machine_id}")
    def machine(machine_id: str):
        m = runner.machine(machine_id)
        if m is None:
            raise HTTPException(404, "Máy ảo không còn sống")
        return {"id": m.id, "method": m.life.method, "base": m.life.base, "params": m.life.params,
                "cycle": m.cycle, "columns": COLUMNS, "lifecycle": m.life.data.tolist()}

    @api.post("/api/preview")
    def post_preview(req: PreviewRequest):
        update = {"subsets": (req.subset,)}
        if req.warp_range is not None:
            update["warp_range"] = req.warp_range
        cfg = validated(merge(runner.config.model_dump(), update))
        return preview(runner.dataset, cfg, req.method, req.seed, cfg.noise if req.noise is None else req.noise)

    @api.get("/api/scenarios")
    def list_scenarios():
        return scenarios.names()

    @api.get("/api/scenarios/{name}")
    def get_scenario(name: str):
        with scenario_errors():
            return scenarios.load(name)

    @api.put("/api/scenarios/{name}")
    def save_scenario(name: str):
        """Lưu Cấu hình hiện hành."""
        cfg = runner.config.model_dump(mode="json")
        with scenario_errors():
            scenarios.save(name, cfg)
        return cfg

    @api.delete("/api/scenarios/{name}", status_code=204)
    def delete_scenario(name: str):
        with scenario_errors():
            scenarios.delete(name)
        return Response(status_code=204)

    @api.post("/api/scenarios/{name}/load")
    def load_scenario(name: str):
        """Thay Cấu hình rồi Tạo lại Đội máy, để cùng Kịch bản cho cùng chuỗi Bản tin."""
        with runner.config_lock:
            with scenario_errors():
                data = scenarios.load(name)
            cfg = validated(data)
            runner.update(cfg)
            runner.reset()
        return cfg.model_dump()

    return api
