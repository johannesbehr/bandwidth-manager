import asyncio
import os
import secrets
import time
from collections import deque
from contextlib import asynccontextmanager

import httpx
from fastapi import Depends, FastAPI, HTTPException, status
from fastapi.responses import FileResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, Field

ADMIN_USER = os.getenv("ADMIN_USER", "admin")
ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "")
MAX_MBIT = float(os.getenv("MAX_MBIT", "16"))
WORKERS = max(1, min(int(os.getenv("WORKERS", "4")), 16))
DEFAULT_SOURCES = [
    "https://speed.cloudflare.com/__down?bytes=100000000",
    "https://proof.ovh.net/files/100Mb.dat",
    "https://speedtest.tele2.net/10MB.zip",
]
SOURCES = [url.strip() for url in os.getenv("SOURCE_URLS", "").split(",") if url.strip()] or DEFAULT_SOURCES
security = HTTPBasic()
app = FastAPI(title="Bandwidth Manager")
state = {"active": False, "target_mbit": 0.0, "workers": WORKERS, "deadline": None, "total_bytes": 0, "rate_mbit": 0.0}
manager_task = None
stop_event = asyncio.Event()
rate_samples = deque(maxlen=200)
token_lock = asyncio.Lock()
next_send_at = time.monotonic()


def authenticate(credentials: HTTPBasicCredentials = Depends(security)):
    user_ok = secrets.compare_digest(credentials.username, ADMIN_USER)
    pass_ok = secrets.compare_digest(credentials.password, ADMIN_PASSWORD)
    if not (user_ok and pass_ok):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid credentials", headers={"WWW-Authenticate": "Basic"})
    return credentials.username


class StartRequest(BaseModel):
    target_mbit: float = Field(ge=0, le=MAX_MBIT)
    duration_minutes: int = Field(ge=1, le=1440)
    workers: int = Field(default=WORKERS, ge=1, le=16)


@app.on_event("startup")
async def validate_config():
    if not ADMIN_PASSWORD:
        raise RuntimeError("ADMIN_PASSWORD must be set")


@app.get("/", dependencies=[Depends(authenticate)])
async def dashboard():
    return FileResponse("static/index.html")


@app.get("/api/status", dependencies=[Depends(authenticate)])
async def get_status():
    remaining = max(0, state["deadline"] - time.time()) if state["deadline"] else None
    now = time.monotonic()
    recent = sum(size for timestamp, size in rate_samples if timestamp >= now - 2)
    state["rate_mbit"] = recent * 8 / 2 / 1_000_000
    return {"active": state["active"], "target_mbit": state["target_mbit"], "workers": state["workers"], "rate_mbit": state["rate_mbit"], "total_mb": state["total_bytes"] / 1_000_000, "remaining_seconds": remaining}


@app.post("/api/start", dependencies=[Depends(authenticate)])
async def start_run(request: StartRequest):
    global manager_task, next_send_at
    state["target_mbit"] = request.target_mbit
    state["workers"] = request.workers
    next_send_at = time.monotonic()
    state["deadline"] = time.time() + request.duration_minutes * 60
    state["active"] = request.target_mbit > 0
    if manager_task and not manager_task.done():
        stop_event.set()
        await manager_task
    stop_event.clear()
    if state["active"]:
        manager_task = asyncio.create_task(download_manager())
    else:
        state["rate_mbit"] = 0.0
    return {"ok": True, "active": state["active"]}


@app.post("/api/stop", dependencies=[Depends(authenticate)])
async def stop_run():
    state["active"] = False
    state["deadline"] = None
    stop_event.set()
    if manager_task and not manager_task.done():
        await manager_task
    state["rate_mbit"] = 0.0
    return {"ok": True}


async def consume_rate_limit(size):
    global next_send_at
    rate_bytes_per_second = state["target_mbit"] * 1_000_000 / 8
    if rate_bytes_per_second <= 0:
        await asyncio.sleep(1)
        return

    async with token_lock:
        now = time.monotonic()
        scheduled_at = max(now, next_send_at)
        next_send_at = scheduled_at + size / rate_bytes_per_second
        delay = scheduled_at - now

    if delay > 0:
        await asyncio.sleep(delay)


async def download_manager():
    async with httpx.AsyncClient(timeout=30, follow_redirects=True) as client:
        tasks = [asyncio.create_task(download_worker(client, index)) for index in range(state["workers"])]
        try:
            while state["active"] and not stop_event.is_set():
                if state["deadline"] and time.time() >= state["deadline"]:
                    state["active"] = False
                    break
                await asyncio.sleep(0.25)
        finally:
            stop_event.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            stop_event.clear()
            state["rate_mbit"] = 0.0
            if state["deadline"] and time.time() >= state["deadline"]:
                state["deadline"] = None


async def download_worker(client, worker_id):
    source_index = worker_id
    while state["active"] and not stop_event.is_set():
        url = SOURCES[source_index % len(SOURCES)]
        source_index += state["workers"]
        try:
            async with client.stream("GET", url, headers={"User-Agent": "BandwidthManager/1.0"}) as response:
                response.raise_for_status()
                async for chunk in response.aiter_bytes(65536):
                    if stop_event.is_set() or not state["active"]:
                        break
                    if not chunk:
                        continue
                    await consume_rate_limit(len(chunk))
                    state["total_bytes"] += len(chunk)
                    rate_samples.append((time.monotonic(), len(chunk)))
        except httpx.HTTPError:
            if stop_event.is_set():
                break
            await asyncio.sleep(1)
