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
    from worker import flat_playlist
    entries, _ = await flat_playlist(channel_url, max_items)
    return entries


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