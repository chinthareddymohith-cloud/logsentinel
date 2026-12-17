import os
import json
import asyncio
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
import redis.asyncio as redis

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
STREAM_NAME = os.getenv("STREAM_NAME", "logs:stream")
ALERT_CHANNEL = os.getenv("ALERT_CHANNEL", "alerts:channel")
ALERT_HISTORY_KEY = os.getenv("ALERT_HISTORY_KEY", "alerts:history")

app = FastAPI(title="LogSentinel Dashboard")
app.mount("/static", StaticFiles(directory="static"), name="static")


def get_redis():
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


@app.get("/")
async def index():
    return FileResponse("static/index.html")


@app.get("/api/history")
async def get_history():
    r = get_redis()
    try:
        raw_alerts = await r.lrange(ALERT_HISTORY_KEY, 0, 24)
        total_logs = await r.xlen(STREAM_NAME)
        return {
            "total_logs": total_logs,
            "alerts": [json.loads(a) for a in raw_alerts],
        }
    finally:
        await r.close()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    r = get_redis()
    pubsub = r.pubsub()
    await pubsub.subscribe(ALERT_CHANNEL)

    async def send_alerts():
        async for message in pubsub.listen():
            if message["type"] == "message":
                await websocket.send_text(
                    json.dumps({"type": "alert", "data": json.loads(message["data"])})
                )

    async def send_stats():
        last_len = await r.xlen(STREAM_NAME)
        while True:
            await asyncio.sleep(1.0)
            current_len = await r.xlen(STREAM_NAME)
            rate = max(0, current_len - last_len)
            last_len = current_len
            await websocket.send_text(
                json.dumps(
                    {
                        "type": "stats",
                        "data": {"total_logs": current_len, "logs_per_sec": rate},
                    }
                )
            )

    alert_task = asyncio.create_task(send_alerts())
    stats_task = asyncio.create_task(send_stats())

    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        alert_task.cancel()
        stats_task.cancel()
        await pubsub.unsubscribe(ALERT_CHANNEL)
        await r.close()