"""APScheduler 頻道監控排程。"""
import asyncio
import json
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from database import SubscriptionDB, JobDB
from config import SCHEDULER_ENABLED, SCHEDULER_INTERVAL_HOURS

_scheduler: AsyncIOScheduler = None


def get_scheduler() -> AsyncIOScheduler:
    global _scheduler
    if _scheduler is None:
        _scheduler = AsyncIOScheduler()
    return _scheduler


async def _fetch_channel_videos(channel_url: str, max_items: int = 5) -> list:
    cmd = [
        "yt-dlp", "--flat-playlist", "--playlist-end", str(max_items),
        "--dump-single-json", "--no-warnings", channel_url,
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    if proc.returncode != 0:
        return []
    try:
        data = json.loads(stdout.decode())
        entries = data.get("entries", [])
        return [
            {
                "video_id": e.get("id"),
                "url": e.get("url") or f"https://youtube.com/watch?v={e.get('id')}",
                "title": e.get("title", ""),
            }
            for e in entries if e.get("id")
        ]
    except Exception:
        return []


async def check_all_subscriptions():
    subs = SubscriptionDB.list_all()
    for sub in subs:
        videos = await _fetch_channel_videos(sub["channel_url"], sub["max_per_check"])
        added = 0
        for v in videos:
            if JobDB.get_by_video_id(v["video_id"], "usr_admin"):
                continue
            JobDB.insert(v["video_id"], v["url"], "usr_admin", v["title"], sub.get("channel_name", ""))
            added += 1
            if added >= sub["max_per_check"]:
                break
        if videos:
            SubscriptionDB.update_last_check(sub["id"], videos[0]["video_id"])


def start_scheduler():
    if not SCHEDULER_ENABLED:
        return
    sched = get_scheduler()
    sched.add_job(
        check_all_subscriptions,
        trigger=IntervalTrigger(hours=SCHEDULER_INTERVAL_HOURS),
        id="channel_check",
        replace_existing=True,
    )
    sched.start()


def shutdown_scheduler():
    if _scheduler:
        _scheduler.shutdown()