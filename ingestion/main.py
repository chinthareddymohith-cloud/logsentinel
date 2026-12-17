import os
import json
from datetime import datetime, timezone
from typing import List, Literal, Optional
from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
STREAM_NAME = os.getenv("STREAM_NAME", "logs:stream")
MAX_STREAM_LEN = 50000  # Caps memory usage in Redis

redis_client: Optional[redis.Redis] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client
    redis_client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
    )
    await redis_client.ping()
    yield
    await redis_client.close()


app = FastAPI(
    title="LogSentinel Ingestion API",
    description="High-throughput structured log ingestion backed by Redis Streams.",
    version="1.0.0",
    lifespan=lifespan,
)


class LogEvent(BaseModel):
    timestamp: Optional[datetime] = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    service_name: str = Field(..., min_length=1, max_length=64)
    level: Literal["DEBUG", "INFO", "WARN", "ERROR", "CRITICAL"]
    message: str = Field(..., min_length=1, max_length=2000)
    latency_ms: float = Field(..., ge=0.0)
    status_code: int = Field(..., ge=100, le=599)
    correlation_id: Optional[str] = None
    metadata: Optional[dict] = None


class BatchLogRequest(BaseModel):
    logs: List[LogEvent] = Field(..., min_length=1, max_length=500)


def serialize_log(log: LogEvent) -> dict:
    return {
        "timestamp": log.timestamp.isoformat(),
        "service_name": log.service_name,
        "level": log.level,
        "message": log.message,
        "latency_ms": str(round(log.latency_ms, 2)),
        "status_code": str(log.status_code),
        "correlation_id": log.correlation_id or "",
        "metadata": json.dumps(log.metadata or {}),
    }


@app.get("/health")
async def health_check():
    try:
        await redis_client.ping()
        return {"status": "healthy", "redis": "connected", "stream": STREAM_NAME}
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Redis unavailable: {exc}",
        )


@app.post("/ingest", status_code=status.HTTP_202_ACCEPTED)
async def ingest_log(log: LogEvent):
    entry = serialize_log(log)
    msg_id = await redis_client.xadd(
        STREAM_NAME, entry, maxlen=MAX_STREAM_LEN, approximate=True
    )
    return {"status": "accepted", "stream_id": msg_id}


@app.post("/ingest/batch", status_code=status.HTTP_202_ACCEPTED)
async def ingest_batch(payload: BatchLogRequest):
    pipe = redis_client.pipeline(transaction=False)
    for log in payload.logs:
        pipe.xadd(
            STREAM_NAME,
            serialize_log(log),
            maxlen=MAX_STREAM_LEN,
            approximate=True,
        )
    ids = await pipe.execute()
    return {"status": "accepted", "count": len(ids)}


@app.get("/stats")
async def get_stats():
    length = await redis_client.xlen(STREAM_NAME)
    latest = await redis_client.xrevrange(STREAM_NAME, count=5)
    return {
        "stream_name": STREAM_NAME,
        "total_events_in_stream": length,
        "latest_events": [{"id": item_id, "data": data} for item_id, data in latest],
    }