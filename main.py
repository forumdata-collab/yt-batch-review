"""FastAPI 主入口。v2: Cookie 認證 + Admin + 公海 + 額度 + 報錯。

保留 v1 修復：URL 解析 pattern、R2 env reuse、retry 清 error_msg。
"""
import asyncio
import re
import json
import html
import secrets
from contextlib import asynccontextmanager
from typing import Optional, List

from fastapi import FastAPI, Request, BackgroundTasks, HTTPException, Cookie
from fastapi.responses import StreamingResponse, FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware

from config import PORT, HOST, QUEUE_MAX_SIZE, ADMIN_SECRET, MONTHLY_QUOTA, SENTRY_DSN, EXPLORE_DELETE_PASSWORD
from database import init_db, JobDB, SubscriptionDB, QuotaDB, ErrorLogDB
from worker import process_job, register_sse_queue, unregister_sse_queue, flat_playlist
from rate_limiter import check_rate_limit, check_quota, circuit_check, unpause_circuit
from scheduler import start_scheduler, shutdown_scheduler


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    _recover_stuck_jobs()
    start_scheduler()
    yield
    shutdown_scheduler()


def _recover_stuck_jobs():
    """Restart 後撿返 stuck processing/queued job，重新 dispatch。"""
    stuck = JobDB.list_jobs(user_id=None, status="processing", limit=50)
    for job in stuck:
        # 未完成嘅 processing job 復位成 queued，由頭跑
        JobDB.update_status(job["id"], "queued", stage="", error_msg="")
    queued = JobDB.list_jobs(user_id=None, status="queued", limit=50)
    for job in queued:
        import asyncio
        asyncio.get_event_loop().create_task(process_job(job["id"]))
    if stuck or queued:
        print(f"[recover] {len(stuck)} stuck + {len(queued)} queued jobs re-dispatched")


app = FastAPI(title="YT Batch Review v2", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount("/static", StaticFiles(directory="static"), name="static")


# ── 輔助函數 ──
def _extract_video_id(url: str) -> Optional[str]:
    """統一解析 YouTube + Bilibili（短鏈/長鏈/BV 號）。"""
    # YouTube
    for p in [
        r"(?:v=|/)([0-9A-Za-z_-]{11})",
        r"youtu\.be/([0-9A-Za-z_-]{11})",
        r"youtube\.com/shorts/([0-9A-Za-z_-]{11})",
    ]:
        m = re.search(p, url)
        if m: return m.group(1)
    # Bilibili（BV 號或短鏈）
    m = re.search(r"bilibili\.com/video/(BV[0-9A-Za-z]+)", url)
    if m: return m.group(1)
    m = re.search(r"b23\.tv/([0-9A-Za-z]+)", url)
    if m: return m.group(1)  # 短鏈 ID（後續 yt-dlp 會跟隨）
    return None


_MAX_PLAYLIST = 50  # ponytail: hard cap, raise if you trust the user


async def _expand_playlist(url: str) -> list[str]:
    """yt-dlp --flat-playlist, return up to {_MAX_PLAYLIST} video URLs."""
    entries, _ = await flat_playlist(url, _MAX_PLAYLIST)
    return [e["url"] for e in entries]


def _get_client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    return forwarded.split(",")[0].strip() if forwarded else request.client.host


def _get_or_create_user_id(request: Request, user_id: Optional[str] = None) -> str:
    """讀取 cookie 或生成新 user_id。"""
    if request and user_id and user_id.startswith("usr_"):
        return user_id
    # FastAPI Cookie 參數已處理; 呢度只兜底
    return user_id if user_id and user_id.startswith("usr_") else "usr_" + secrets.token_hex(8)


def _is_admin(admin_key: Optional[str]) -> bool:
    return bool(ADMIN_SECRET and admin_key == ADMIN_SECRET)


def _set_user_cookie(response, uid: str):
    response.set_cookie(key="user_id", value=uid, httponly=True, max_age=31536000, samesite="lax")


# ── 頁面 ──
@app.get("/")
async def index():
    return FileResponse("static/index.html")


# ── API：用戶資料 ──
@app.get("/api/me")
async def get_me(user_id: Optional[str] = Cookie(None)):
    uid = _get_or_create_user_id(None, user_id)
    used = QuotaDB.get_monthly_count(uid)
    counts = JobDB.count_by_status(uid)
    response = JSONResponse({
        "user_id": uid,
        "monthly_used": used,
        "monthly_quota": MONTHLY_QUOTA,
        "total_jobs": sum(counts.values()),
        "counts": counts,
    })
    _set_user_cookie(response, uid)
    return response


# ── API：批量提交 ──
@app.post("/api/jobs/batch")
async def submit_batch(
    request: Request,
    data: dict,
    background: BackgroundTasks,
    user_id: Optional[str] = Cookie(None),
):
    ip = _get_client_ip(request)
    uid = _get_or_create_user_id(request, user_id)

    ok, reason = check_rate_limit(ip)
    if not ok:
        raise HTTPException(status_code=429, detail=reason)
    ok, reason = circuit_check()
    if not ok:
        raise HTTPException(status_code=503, detail=reason)
    ok, reason = check_quota(uid)
    if not ok:
        raise HTTPException(status_code=429, detail=reason)
    if JobDB.queue_size() >= QUEUE_MAX_SIZE:
        raise HTTPException(status_code=503, detail=f"Queue full (max {QUEUE_MAX_SIZE})")

    urls = data.get("urls", [])
    is_public = 1 if data.get("is_public") else 0
    if not urls:
        raise HTTPException(status_code=400, detail="No URLs provided")

    added = 0
    skipped = 0
    resolved_urls: list[str] = []
    for url in urls:
        url = url.strip()
        if not url:
            continue
        vid = _extract_video_id(url)
        if vid:
            resolved_urls.append(url)
        elif "list=" in url or "/playlist" in url:
            expanded = await _expand_playlist(url)
            if expanded:
                resolved_urls.extend(expanded)
            else:
                skipped += 1
        else:
            skipped += 1

    for url in resolved_urls:
        vid = _extract_video_id(url)
        if not vid:
            skipped += 1
            continue
        job_id = JobDB.insert(vid, url, uid, is_public=is_public)
        if job_id:
            added += 1
            background.add_task(process_job, job_id)
        else:
            skipped += 1

    response = JSONResponse({"added": added, "skipped": skipped, "total": len(urls)})
    _set_user_cookie(response, uid)
    return response


# ── API：頻道提交 ──
@app.post("/api/jobs/channel")
async def submit_channel(
    request: Request,
    data: dict,
    background: BackgroundTasks,
    user_id: Optional[str] = Cookie(None),
):
    ip = _get_client_ip(request)
    uid = _get_or_create_user_id(request, user_id)

    ok, reason = check_rate_limit(ip)
    if not ok:
        raise HTTPException(status_code=429, detail=reason)
    ok, reason = circuit_check()
    if not ok:
        raise HTTPException(status_code=503, detail=reason)
    ok, reason = check_quota(uid)
    if not ok:
        raise HTTPException(status_code=429, detail=reason)

    channel_url = data.get("channel_url", "").strip()
    max_items = min(int(data.get("max", 10)), 50)
    is_public = 1 if data.get("is_public") else 0
    if not channel_url:
        raise HTTPException(status_code=400, detail="No channel URL")

    entries, playlist_title = await flat_playlist(channel_url, max_items)

    added = 0
    skipped = 0
    for e in entries:
        job_id = JobDB.insert(e["video_id"], e["url"], uid, e["title"], is_public=is_public)
        if job_id:
            added += 1
            background.add_task(process_job, job_id)
        else:
            skipped += 1

    response = JSONResponse({"added": added, "skipped": skipped, "channel": playlist_title or "playlist"})
    _set_user_cookie(response, uid)
    return response


# ── API：列表（用戶自己 / admin 全部）──
@app.get("/api/jobs")
async def list_jobs(
    request: Request,
    status: Optional[str] = None,
    search: str = "",
    limit: int = 50,
    offset: int = 0,
    user_id: Optional[str] = Cookie(None),
    admin_key: Optional[str] = None,
):
    uid = _get_or_create_user_id(request, user_id)
    is_admin = _is_admin(admin_key)

    if is_admin:
        jobs = JobDB.list_jobs(user_id=None, status=status, search=search, limit=limit, offset=offset)
        counts = JobDB.count_by_status()
    else:
        jobs = JobDB.list_jobs(user_id=uid, status=status, search=search, include_public=False, limit=limit, offset=offset)
        counts = JobDB.count_by_status(uid)

    response = JSONResponse({"jobs": jobs, "counts": counts, "queue_size": JobDB.queue_size(), "is_admin": is_admin})
    _set_user_cookie(response, uid)
    return response


# ── API：公海（所有人可見的 done 內容）──
@app.get("/api/explore")
async def explore(search: str = "", limit: int = 50, offset: int = 0):
    jobs = JobDB.list_public(search=search, limit=limit, offset=offset)
    return {"jobs": jobs}


# ── API：公海刪除（需要密碼，config 可設）──
@app.delete("/api/explore/{job_id}")
async def explore_delete(job_id: int, password: str = ""):
    if not EXPLORE_DELETE_PASSWORD or password != EXPLORE_DELETE_PASSWORD:
        raise HTTPException(status_code=403, detail="Delete disabled or wrong password")
    job = JobDB.get_by_id(job_id)
    if not job or not job.get("is_public"):
        raise HTTPException(status_code=404, detail="Public job not found")
    if JobDB.delete(job_id):
        return {"ok": True}
    raise HTTPException(status_code=404, detail="Job not found")


# ── 完整 HTML 詳細頁（可分享）──
@app.get("/job/{job_id}")
async def job_page(job_id: int):
    job = JobDB.get_by_id(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    # 私人 job 只有本人或 admin 睇到
    # 呢度簡化: 全部公開俾 link 分享（公海內容先會有人傳 link）

    try:
        imgs = json.loads(job["r2_images"] or "[]")
    except Exception:
        imgs = []
    md = job.get("summary_md") or job.get("summary") or ""
    html_body = html.escape(md).replace("\n", "<br>")

    frames_html = ""
    if imgs:
        frame_cards = "".join(
            f'<figure style="margin:10px 0;"><img src="{h}" loading="lazy" '
            f'style="width:100%;border-radius:10px;border:1px solid #2a2a2a;"></figure>'
            for h in (html.escape(u) for u in imgs)
        )
        frames_html = f"<h3>截圖</h3>{frame_cards}"

    thumb_html = ""
    if job.get("r2_thumb_url"):
        thumb_html = f'<img src="{html.escape(job["r2_thumb_url"])}" style="width:100%;max-height:360px;object-fit:cover;border-radius:10px;border:1px solid #2a2a2a;margin-bottom:16px;">'

    page = f"""<!DOCTYPE html>
<html lang="zh-HK"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{html.escape(job.get('title') or job.get('video_id') or '')} — 影片摘要</title>
<style>
body{{font-family:-apple-system,'PingFang HK','Microsoft JhengHei',sans-serif;background:#0d0d0d;color:#e8e8e8;margin:0;line-height:1.7}}
.container{{max-width:760px;margin:0 auto;padding:28px 20px 60px}}
h1{{font-size:1.45rem;line-height:1.4;margin:0 0 8px}}
h3{{font-size:1.05rem;margin:22px 0 8px;color:#4ade80}}
a{{color:#4ade80}}
.meta{{color:#999;font-size:.85rem;margin-bottom:20px}}
.meta a{{color:#999;text-decoration:none;border-bottom:1px dotted #555}}
.summary{{font-size:.95rem}}
.summary h1,.summary h2,.summary h3{{color:#e8e8e8}}
.footer{{margin-top:36px;padding-top:16px;border-top:1px solid #222;color:#666;font-size:.8rem}}
#toTop{{position:fixed;right:18px;bottom:24px;background:#2a2a2a;color:#e8e8e8;border:1px solid #444;border-radius:8px;padding:8px 12px;font-size:12px;cursor:pointer;opacity:.85;z-index:50}}
#toTop:hover{{opacity:1;border-color:#4ade80}}
</style></head><body><div class="container">
{thumb_html}
<h1>{html.escape(job.get('title') or job.get('video_id') or '')}</h1>
<div class="meta">{html.escape(job.get('channel') or 'unknown')} &bull; <a href="{html.escape(job.get('url') or '#')}" target="_blank">原片 ↗</a></div>
<div class="summary">{html_body}</div>
{frames_html}
<div class="footer">YT Batch Review &bull; 摘要由 AI 生成 &bull; <a href="/yt-review/">返回目錄</a></div>
</div>
<button id="toTop" onclick="window.scrollTo({{top:0,behavior:'smooth'}})">↑ 返回頂部</button>
</body></html>"""
    return Response(content=page, media_type="text/html")


# ── API：刪除 ──
@app.delete("/api/jobs/{job_id}")
async def delete_job(
    job_id: int,
    user_id: Optional[str] = Cookie(None),
    admin_key: Optional[str] = None,
):
    uid = _get_or_create_user_id(None, user_id)
    is_admin = _is_admin(admin_key)

    ok = JobDB.delete(job_id, None if is_admin else uid)
    if ok:
        return {"ok": True}
    raise HTTPException(status_code=404, detail="Job not found")


# ── API：重試 ──
@app.post("/api/jobs/{job_id}/retry")
async def retry_job(
    job_id: int,
    background: BackgroundTasks,
    user_id: Optional[str] = Cookie(None),
    admin_key: Optional[str] = None,
):
    uid = _get_or_create_user_id(None, user_id)
    is_admin = _is_admin(admin_key)

    job = JobDB.get_by_id(job_id, None if is_admin else uid)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    # queued / processing / error 都可以重整（stuck processing 強制重跑）
    JobDB.update_status(job_id, "queued", stage="", error_msg="")
    background.add_task(process_job, job_id)
    return {"ok": True}


# ── API：取消 ──
@app.post("/api/jobs/{job_id}/cancel")
async def cancel_job(
    job_id: int,
    user_id: Optional[str] = Cookie(None),
):
    uid = _get_or_create_user_id(None, user_id)
    job = JobDB.get_by_id(job_id, uid)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job["status"] == "queued":
        JobDB.update_status(job_id, "cancelled")
        return {"ok": True}
    return {"ok": False, "reason": "Can only cancel queued jobs"}


# ── API：統計 ──
@app.get("/api/stats")
async def stats(admin_key: Optional[str] = None):
    is_admin = _is_admin(admin_key)
    return {
        "counts": JobDB.count_by_status(),
        "queue_size": JobDB.queue_size(),
        "recent_errors": ErrorLogDB.list_recent(5) if is_admin else [],
        "is_admin": is_admin,
    }


# ── API：Admin 錯誤日誌 ──
@app.get("/api/admin/errors")
async def admin_errors(admin_key: Optional[str] = None, limit: int = 50):
    if not _is_admin(admin_key):
        raise HTTPException(status_code=403, detail="Admin access required")
    return {"errors": ErrorLogDB.list_recent(limit)}


# ── API：Admin 所有 job ──
@app.get("/api/admin/jobs")
async def admin_jobs(
    admin_key: Optional[str] = None,
    status: Optional[str] = None,
    search: str = "",
    limit: int = 100,
    offset: int = 0,
):
    if not _is_admin(admin_key):
        raise HTTPException(status_code=403, detail="Admin access required")
    jobs = JobDB.list_jobs(user_id=None, status=status, search=search, limit=limit, offset=offset)
    return {"jobs": jobs, "counts": JobDB.count_by_status()}


# ── API：熔斷手動解除 ──
@app.post("/api/unpause")
async def unpause(admin_key: Optional[str] = None):
    if not _is_admin(admin_key):
        raise HTTPException(status_code=403, detail="Admin access required")
    unpause_circuit()
    return {"ok": True}


# ── API：訂閱管理（admin only）──
@app.get("/api/subscriptions")
async def list_subs(admin_key: Optional[str] = None):
    if not _is_admin(admin_key):
        raise HTTPException(status_code=403, detail="Admin access required")
    return {"subscriptions": SubscriptionDB.list_all()}


@app.post("/api/subscriptions")
async def add_sub(data: dict, admin_key: Optional[str] = None):
    if not _is_admin(admin_key):
        raise HTTPException(status_code=403, detail="Admin access required")
    sub_id = SubscriptionDB.add(
        data.get("channel_url", ""),
        data.get("channel_name", ""),
        int(data.get("interval", 6)),
        int(data.get("max_per_check", 3)),
    )
    return {"id": sub_id}


@app.delete("/api/subscriptions/{sub_id}")
async def del_sub(sub_id: int, admin_key: Optional[str] = None):
    if not _is_admin(admin_key):
        raise HTTPException(status_code=403, detail="Admin access required")
    if SubscriptionDB.delete(sub_id):
        return {"ok": True}
    raise HTTPException(status_code=404, detail="Subscription not found")


# ── SSE：實時狀態流 ──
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