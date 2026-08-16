"""FastAPI 主入口。API + SSE + BackgroundTasks + 靜態文件。"""
import asyncio
import re
import json
from contextlib import asynccontextmanager
from typing import Optional, List

from fastapi import FastAPI, Request, BackgroundTasks, HTTPException
from fastapi.responses import StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware

from config import PORT, HOST, QUEUE_MAX_SIZE
from database import init_db, JobDB, SubscriptionDB
from worker import process_job, register_sse_queue, unregister_sse_queue
from rate_limiter import check_rate_limit, circuit_check, unpause_circuit
from scheduler import start_scheduler, shutdown_scheduler


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    start_scheduler()
    yield
    shutdown_scheduler()


app = FastAPI(title="YT Batch Review", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount("/static", StaticFiles(directory="static"), name="static")


def _extract_video_id(url: str) -> Optional[str]:
    patterns = [
        r"(?:v=|/)([0-9A-Za-z_-]{11})",
        r"youtu\.be/([0-9A-Za-z_-]{11})",
        r"youtube\.com/shorts/([0-9A-Za-z_-]{11})",
    ]
    for p in patterns:
        m = re.search(p, url)
        if m:
            return m.group(1)
    return None


def _get_client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    return forwarded.split(",")[0].strip() if forwarded else request.client.host


@app.get("/")
async def index():
    return FileResponse("static/index.html")


@app.post("/api/jobs/batch")
async def submit_batch(request: Request, data: dict, background: BackgroundTasks):
    ip = _get_client_ip(request)
    ok, reason = check_rate_limit(ip)
    if not ok:
        raise HTTPException(status_code=429, detail=reason)
    ok, reason = circuit_check()
    if not ok:
        raise HTTPException(status_code=503, detail=reason)
    if JobDB.queue_size() >= QUEUE_MAX_SIZE:
        raise HTTPException(status_code=503, detail=f"Queue full (max {QUEUE_MAX_SIZE})")

    urls = data.get("urls", [])
    if not urls:
        raise HTTPException(status_code=400, detail="No URLs provided")

    added = 0
    skipped = 0
    for url in urls:
        url = url.strip()
        if not url:
            continue
        vid = _extract_video_id(url)
        if not vid:
            continue
        job_id = JobDB.insert(vid, url)
        if job_id:
            added += 1
            background.add_task(process_job, job_id)
        else:
            skipped += 1

    return {"added": added, "skipped": skipped, "total": len(urls)}


@app.post("/api/jobs/channel")
async def submit_channel(request: Request, data: dict, background: BackgroundTasks):
    ip = _get_client_ip(request)
    ok, reason = check_rate_limit(ip)
    if not ok:
        raise HTTPException(status_code=429, detail=reason)
    ok, reason = circuit_check()
    if not ok:
        raise HTTPException(status_code=503, detail=reason)

    channel_url = data.get("channel_url", "").strip()
    max_items = min(int(data.get("max", 10)), 50)
    if not channel_url:
        raise HTTPException(status_code=400, detail="No channel URL")

    cmd = [
        "yt-dlp", "--flat-playlist", "--playlist-end", str(max_items),
        "--dump-single-json", "--no-warnings", channel_url,
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    if proc.returncode != 0:
        raise HTTPException(status_code=400, detail=f"yt-dlp failed: {stderr.decode()[:200]}")

    try:
        playlist = json.loads(stdout.decode())
        entries = playlist.get("entries", [])
    except Exception:
        raise HTTPException(status_code=400, detail="Failed to parse playlist")

    added = 0
    skipped = 0
    for entry in entries:
        vid = entry.get("id")
        url = entry.get("url") or f"https://youtube.com/watch?v={vid}"
        title = entry.get("title", "")
        if not vid:
            continue
        job_id = JobDB.insert(vid, url, title)
        if job_id:
            added += 1
            background.add_task(process_job, job_id)
        else:
            skipped += 1

    return {"added": added, "skipped": skipped, "channel": playlist.get("title", "")}


@app.get("/api/jobs")
async def list_jobs(status: Optional[str] = None, search: str = "", limit: int = 50, offset: int = 0):
    jobs = JobDB.list_jobs(status=status, search=search, limit=limit, offset=offset)
    counts = JobDB.count_by_status()
    return {"jobs": jobs, "counts": counts, "queue_size": JobDB.queue_size()}


@app.delete("/api/jobs/{job_id}")
async def delete_job(job_id: int):
    if JobDB.delete(job_id):
        return {"ok": True}
    raise HTTPException(status_code=404, detail="Job not found")


@app.post("/api/jobs/{job_id}/retry")
async def retry_job(job_id: int, background: BackgroundTasks):
    job = JobDB.get_by_id(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    JobDB.update_status(job_id, "queued", stage="", error_msg="")
    background.add_task(process_job, job_id)
    return {"ok": True}


@app.post("/api/jobs/{job_id}/cancel")
async def cancel_job(job_id: int):
    job = JobDB.get_by_id(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job["status"] == "queued":
        JobDB.update_status(job_id, "cancelled")
        return {"ok": True}
    return {"ok": False, "reason": "Can only cancel queued jobs"}


@app.get("/api/stats")
async def stats():
    return {
        "counts": JobDB.count_by_status(),
        "queue_size": JobDB.queue_size(),
        "recent_errors": JobDB.recent_errors(5),
    }


@app.post("/api/unpause")
async def unpause():
    unpause_circuit()
    return {"ok": True}


@app.get("/api/subscriptions")
async def list_subs():
    return {"subscriptions": SubscriptionDB.list_all()}


@app.post("/api/subscriptions")
async def add_sub(data: dict):
    sub_id = SubscriptionDB.add(
        data.get("channel_url", ""),
        data.get("channel_name", ""),
        int(data.get("interval", 6)),
        int(data.get("max_per_check", 3)),
    )
    return {"id": sub_id}


@app.delete("/api/subscriptions/{sub_id}")
async def del_sub(sub_id: int):
    if SubscriptionDB.delete(sub_id):
        return {"ok": True}
    raise HTTPException(status_code=404, detail="Subscription not found")


@app.get("/api/stream")
async def event_stream(request: Request):
    async def generator():
        q: asyncio.Queue = asyncio.Queue()
        register_sse_queue(q)
        try:
            yield f"event: connected\ndata: {json.dumps({'queue_size': JobDB.queue_size()})}\n\n"
            while True:
                try:
                    payload = await asyncio.wait_for(q.get(), timeout=30.0)
                    yield f"data: {payload}\n\n"
                except asyncio.TimeoutError:
                    yield f"data: {json.dumps({'type': 'heartbeat'})}\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            unregister_sse_queue(q)

    return StreamingResponse(generator(), media_type="text/event-stream")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host=HOST, port=PORT)