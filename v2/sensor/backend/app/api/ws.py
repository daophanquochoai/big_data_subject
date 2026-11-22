"""WebSocket: Bản tin sống của một Máy ảo và số liệu mỗi giây."""
import asyncio

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.runner import Runner

MACHINE_POLL_S = 0.2  # bao lâu WebSocket của một Máy ảo xem bộ đệm một lần
STATS_PUSH_S = 1


def router(runner: Runner) -> APIRouter:
    api = APIRouter()

    @api.websocket("/ws/machines/{machine_id}")
    async def ws_machine(ws: WebSocket, machine_id: str):
        """Đẩy từng Bản tin của một máy ngay khi phát, kể cả Bản tin bị chèn lỗi."""
        await ws.accept()
        buf, last = runner.watch(machine_id), -1
        try:
            while True:
                fresh = [(seq, m) for seq, m in list(buf) if seq > last]  # chụp một lần, không đọc lại buf
                for seq, m in fresh:
                    await ws.send_json(m)
                    last = seq
                if not fresh and runner.machine(machine_id) is None:
                    break
                await asyncio.sleep(MACHINE_POLL_S)
            await ws.send_json({"machine_id": machine_id, "gone": True})  # máy đã hỏng hoặc bị bớt
            await ws.close()
        except (WebSocketDisconnect, RuntimeError):
            pass
        finally:
            runner.unwatch(machine_id, buf)

    @api.websocket("/ws/stats")
    async def ws_stats(ws: WebSocket):
        await ws.accept()
        try:
            while True:
                await ws.send_json(runner.stats)
                await asyncio.sleep(STATS_PUSH_S)
        except (WebSocketDisconnect, RuntimeError):
            pass

    return api
