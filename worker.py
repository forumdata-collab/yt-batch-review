"""BackgroundTasks worker。v2: Sentry + 片長限制 + 額度扣除 + error log。

保留 v1 修復：import yt_review.process_video()（唔用 subprocess，避免 PATH/flag 問題）。
"""
import asyncio
import json
import os
import traceback
from datetime import datetime
from typing import List
from database import JobDB, QuotaDB, ErrorLogDB
from r2_uploader import upload_file
from telegram import notify_done, notify_error
from rate_limiter import record_failure, record_success
from config import SENTRY_DSN, MAX_VIDEO_DURATION_MIN

# Sentry 初始化（如果配置咗）
if SENTRY_DSN:
    import sentry_sdk
    sentry_sdk.init(dsn=SENTRY_DSN, traces_sample_rate=0.1)

# yt-dlp 實際喺 hermes venv（systemd 自建 venv 冇），補返 PATH
_YTDLP_PATH = "/home/ubuntu/.hermes/hermes-agent/venv/bin"


async def _check_video_duration(url: str) -> float:
    """用 yt-dlp 檢查片長，超過限制就 skip（慳 grok quota）。"""
    env = dict(os.environ, PATH=f"{_YTDLP_PATH}:" + os.environ.get("PATH", ""))
    proc = await asyncio.create_subprocess_exec(
        "yt-dlp", "--print", "%(duration)s", "--no-warnings", url,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, env=env,
    )
    stdout, stderr = await proc.communicate()
    if proc.returncode != 0:
        return 0
    try:
        return float(stdout.decode().strip())
    except ValueError:
        return 0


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
    user_id = job["user_id"]
    is_public = job.get("is_public", 0) or 0

    try:
        # 片長檢查（喺下載前，慳 grok quota）
        JobDB.update_status(job_id, "processing", stage="duration-check")
        await _broadcast(job_id, "processing", "duration-check")
        duration_sec = await _check_video_duration(url)
        if duration_sec > MAX_VIDEO_DURATION_MIN * 60:
            raise RuntimeError(
                f"Video too long: {duration_sec/60:.1f}min > {MAX_VIDEO_DURATION_MIN}min limit"
            )
        # ETA 估算：有字幕 ~2min，冇字幕按 whisper 速度 (~0.5x 實時) 加 grok
        # 冇字幕: duration/60 * 2.5min + 2min 固定; 有字幕: 3min 固定
        from datetime import timedelta
        est_min = 3 + (duration_sec / 60) * 2.5
        eta = datetime.utcnow() + timedelta(minutes=est_min)
        JobDB.set_eta(job_id, eta.isoformat())
        await _broadcast(job_id, "processing", "duration-check")

        JobDB.update_status(job_id, "processing", stage="yt-dlp")
        await _broadcast(job_id, "processing", "yt-dlp")

        result = await _run_pipeline(video_id, url, job_id)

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
            is_public=is_public,
        )
        JobDB.update_status(job_id, "done", stage="")
        await _broadcast(job_id, "done", "")

        # 扣除額度（只喺成功時）
        QuotaDB.increment(user_id)

        record_success()
        notify_done(result.get("title", ""), url, result.get("summary", ""), thumb_url)

    except Exception as e:
        error_str = str(e)
        tb = traceback.format_exc()
        JobDB.update_status(job_id, "error", stage="", error_msg=error_str)
        await _broadcast(job_id, "error", error_str)

        # 寫入 error log（自製，唔使 Sentry 都有記錄）
        ErrorLogDB.add(job_id, user_id, video_id, error_str, tb[-2000:])

        # Sentry 上報（如果配置咗）
        if SENTRY_DSN:
            import sentry_sdk
            sentry_sdk.capture_exception(e)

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