"""REST và WebSocket điều khiển bộ giả lập."""
import asyncio

import numpy as np
from fastapi import APIRouter, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from engine.config import Config, Method, Subset
from engine.data import COLUMNS, INFORMATIVE
from engine.generators import generate

PAGE_SIZE = 50
SORTABLE = {"id", "method", "cycle", "life", "rul"}


def merge(current, patch):
    """PATCH: trường lồng (faults, method_weights) gộp một tầng, trường khác thay nguyên."""
    out = dict(current)
    for k, v in patch.items():
        out[k] = {**out[k], **v} if isinstance(out.get(k), dict) and isinstance(v, dict) else v
    return out


class PreviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    method: Method
    subset: Subset
    seed: int = Field(0, ge=0)
    noise: float | None = Field(None, ge=0, le=1)  # mặc định: mức nhiễu đang dùng
    warp_range: tuple[float, float] | None = None   # mặc định: khoảng đang dùng


def errors(e):
    return [{"loc": [str(p) for p in err["loc"]], "msg": err["msg"]} for err in e.errors()]


def router(runner):
    api = APIRouter()

    @api.get("/api/config")
    def get_config():
        return runner.config.model_dump()

    @api.patch("/api/config")
    def patch_config(body: dict):
        try:
            cfg = Config.model_validate(merge(runner.config.model_dump(), body))
        except ValidationError as e:
            raise HTTPException(422, errors(e))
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
                "cycle": m.pos, "columns": COLUMNS, "lifecycle": m.life.data.tolist()}

    @api.post("/api/preview")
    def preview(req: PreviewRequest):
        """Sinh thử một máy bằng nguồn ngẫu nhiên riêng; không đụng đội máy đang chạy."""
        update = {"subsets": (req.subset,), "method_weights": {req.method: 1.0}}
        if req.warp_range is not None:
            update["warp_range"] = req.warp_range
        try:
            cfg = Config.model_validate(merge(runner.config.model_dump(), update))
        except ValidationError as e:
            raise HTTPException(422, errors(e))
        rng = np.random.default_rng(req.seed)
        life = generate(req.method, runner.ds, rng, cfg)
        data = life.data.copy()
        noise = cfg.noise if req.noise is None else req.noise
        data[:, INFORMATIVE] += rng.standard_normal((len(data), len(INFORMATIVE))) * runner.ds.sigma_rows(data) * noise
        return {"method": life.method, "base": life.base, "params": life.params, "columns": COLUMNS,
                "generated": data.tolist(), "sources": {b: runner.ds.sources[b].tolist() for b in life.base}}

    @api.websocket("/ws/stats")
    async def ws_stats(ws: WebSocket):
        await ws.accept()
        try:
            while True:
                await ws.send_json(runner.stats)
                await asyncio.sleep(1)
        except (WebSocketDisconnect, RuntimeError):
            pass

    return api
