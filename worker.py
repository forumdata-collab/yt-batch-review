"""BackgroundTasks worker。逐條處理，更新 stage，調用 yt_review.py pipeline。"""
import asyncio
import json
import os
from typing import List
from database import JobDB
from r2_uploader import upload_file
from telegram import notify_done, notify_error
from rate_limiter import record_failure, record_success


async def _run_pipeline(video_id: str, url: str, job_id: int) -> dict:
    """方案 A：import yt_review.process_video()（同步，用 run_in_executor 唔阻 event loop）。"""
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import yt_review

    workdir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tmp", video_id)
    os.makedirs(workdir, exist_ok=True)

    loop = asyncio.get_event_loop()
    result = await loop.run_in_executor(None, yt_review.process_video, url, workdir)
    return result


async def _upload_images(result: dict, video_id: str) -> tuple:
    thumb_url = ""
    frame_urls: List[str] = []

    thumb_local = result.get("thumbnail_local")
    if thumb_local and os.path.exists(thumb_local):
        key = f"yt/{video_id}/thumb.jpg"
        thumb_url = upload_file(thumb_local, key)

    frames = result.get("frames", [])
    for i, frame_path in enumerate(frames):
        if os.path.exists(frame_path):
            key = f"yt/{video_id}/frame_{i:03d}.jpg"
            frame_urls.append(upload_file(frame_path, key))

    return thumb_url, frame_urls


async def process_job(job_id: int):
    job = JobDB.get_by_id(job_id)
    if not job or job["status"] != "queued":
        return

    video_id = job["video_id"]
    url = job["url"]

    try:
        JobDB.update_status(job_id, "processing", stage="yt-dlp")
        await _broadcast(job_id, "processing", "yt-dlp")

        result = await _run_pipeline(video_id, url, job_id)

        JobDB.update_status(job_id, "processing", stage="whisper")
        await _broadcast(job_id, "processing", "whisper")
        await asyncio.sleep(0.1)

        JobDB.update_status(job_id, "processing", stage="grok")
        await _broadcast(job_id, "processing", "grok")
        await asyncio.sleep(0.1)

        JobDB.update_status(job_id, "processing", stage="frames")
        await _broadcast(job_id, "processing", "frames")

        JobDB.update_status(job_id, "processing", stage="r2")
        await _broadcast(job_id, "processing", "r2")
        thumb_url, frame_urls = await _upload_images(result, video_id)

        JobDB.update_result(
            job_id,
            title=result.get("title", ""),
            channel=result.get("channel", ""),
            summary=result.get("summary", ""),
            summary_md=result.get("summary_md", ""),
            r2_thumb=thumb_url,
            r2_images=frame_urls,
        )
        JobDB.update_status(job_id, "done", stage="")
        await _broadcast(job_id, "done", "")

        record_success()
        notify_done(result.get("title", ""), url, result.get("summary", ""), thumb_url)

    except Exception as e:
        error_str = str(e)
        JobDB.update_status(job_id, "error", stage="", error_msg=error_str)
        await _broadcast(job_id, "error", error_str)
        record_failure()
        notify_error(job.get("title") or url, url, error_str)


# ── SSE 廣播（由 main.py 注入）──
_sse_queues: list = []


def register_sse_queue(q):
    _sse_queues.append(q)


def unregister_sse_queue(q):
    if q in _sse_queues:
        _sse_queues.remove(q)


async def _broadcast(job_id: int, status: str, stage: str):
    payload = json.dumps({"job_id": job_id, "status": status, "stage": stage})
    dead = []
    for q in _sse_queues:
        try:
            await q.put(payload)
        except Exception:
            dead.append(q)
    for q in dead:
        unregister_sse_queue(q)