"""SQLite 數據層。全部用同步 sqlite3，因為 FastAPI BackgroundTasks 喺線程池跑。"""
import sqlite3
import json
from datetime import datetime
from typing import Optional, List, Dict, Any
from contextlib import contextmanager
from config import DB_PATH

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    video_id TEXT UNIQUE NOT NULL,
    url TEXT NOT NULL,
    title TEXT,
    channel TEXT,
    status TEXT DEFAULT 'queued'
        CHECK(status IN ('queued','processing','done','error','cancelled')),
    stage TEXT DEFAULT '',
    summary TEXT,
    summary_md TEXT,
    r2_thumb_url TEXT,
    r2_images TEXT,
    error_msg TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP,
    completed_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS subscriptions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_url TEXT NOT NULL,
    channel_name TEXT,
    check_interval_hours INTEGER DEFAULT 6,
    max_per_check INTEGER DEFAULT 3,
    last_checked_at TIMESTAMP,
    last_video_id TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_video_id ON jobs(video_id);
CREATE INDEX IF NOT EXISTS idx_jobs_created ON jobs(created_at DESC);
"""


def init_db():
    with get_conn() as conn:
        conn.executescript(SCHEMA)


@contextmanager
def get_conn():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


class JobDB:
    @staticmethod
    def insert(video_id: str, url: str, title: str = "", channel: str = "") -> Optional[int]:
        try:
            with get_conn() as conn:
                cur = conn.execute(
                    "INSERT INTO jobs (video_id, url, title, channel) VALUES (?,?,?,?)",
                    (video_id, url, title, channel),
                )
                conn.commit()
                return cur.lastrowid
        except sqlite3.IntegrityError:
            return None

    @staticmethod
    def get_by_id(job_id: int) -> Optional[Dict[str, Any]]:
        with get_conn() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            return dict(row) if row else None

    @staticmethod
    def get_by_video_id(video_id: str) -> Optional[Dict[str, Any]]:
        with get_conn() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE video_id=?", (video_id,)).fetchone()
            return dict(row) if row else None

    @staticmethod
    def update_status(job_id: int, status: str, stage: str = "", error_msg: str = ""):
        with get_conn() as conn:
            now = datetime.utcnow().isoformat()
            if status == "processing":
                conn.execute(
                    "UPDATE jobs SET status=?, stage=?, started_at=?, updated_at=? WHERE id=?",
                    (status, stage, now, now, job_id),
                )
            elif status in ("done", "error", "cancelled"):
                conn.execute(
                    "UPDATE jobs SET status=?, stage=?, error_msg=?, completed_at=?, updated_at=? WHERE id=?",
                    (status, stage, error_msg, now, now, job_id),
                )
            else:
                conn.execute(
                    "UPDATE jobs SET status=?, stage=?, error_msg=?, updated_at=? WHERE id=?",
                    (status, stage, error_msg, now, job_id),
                )
            conn.commit()

    @staticmethod
    def update_result(job_id: int, title: str, channel: str, summary: str, summary_md: str,
                      r2_thumb: str, r2_images: List[str]):
        with get_conn() as conn:
            conn.execute(
                """UPDATE jobs SET title=?, channel=?, summary=?, summary_md=?,
                   r2_thumb_url=?, r2_images=?, updated_at=? WHERE id=?""",
                (title, channel, summary, summary_md, r2_thumb, json.dumps(r2_images),
                 datetime.utcnow().isoformat(), job_id),
            )
            conn.commit()

    @staticmethod
    def list_jobs(status: Optional[str] = None, search: str = "", limit: int = 50, offset: int = 0) -> List[Dict]:
        with get_conn() as conn:
            params = []
            where = ["1=1"]
            if status:
                where.append("status=?")
                params.append(status)
            if search:
                where.append("(title LIKE ? OR summary LIKE ? OR channel LIKE ?)")
                like = f"%{search}%"
                params.extend([like, like, like])
            sql = f"SELECT * FROM jobs WHERE {' AND '.join(where)} ORDER BY created_at DESC LIMIT ? OFFSET ?"
            params.extend([limit, offset])
            rows = conn.execute(sql, params).fetchall()
            return [dict(r) for r in rows]

    @staticmethod
    def count_by_status() -> Dict[str, int]:
        with get_conn() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) as c FROM jobs GROUP BY status"
            ).fetchall()
            return {r["status"]: r["c"] for r in rows}

    @staticmethod
    def queue_size() -> int:
        with get_conn() as conn:
            row = conn.execute(
                "SELECT COUNT(*) as c FROM jobs WHERE status IN ('queued','processing')"
            ).fetchone()
            return row["c"] if row else 0

    @staticmethod
    def get_next_queued() -> Optional[Dict]:
        with get_conn() as conn:
            row = conn.execute(
                "SELECT * FROM jobs WHERE status='queued' ORDER BY created_at ASC LIMIT 1"
            ).fetchone()
            return dict(row) if row else None

    @staticmethod
    def delete(job_id: int) -> bool:
        with get_conn() as conn:
            cur = conn.execute("DELETE FROM jobs WHERE id=?", (job_id,))
            conn.commit()
            return cur.rowcount > 0

    @staticmethod
    def recent_errors(limit: int = 10) -> List[Dict]:
        with get_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE status='error' ORDER BY updated_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]


class SubscriptionDB:
    @staticmethod
    def add(channel_url: str, channel_name: str = "", interval: int = 6, max_per: int = 3) -> int:
        with get_conn() as conn:
            cur = conn.execute(
                "INSERT INTO subscriptions (channel_url, channel_name, check_interval_hours, max_per_check) VALUES (?,?,?,?)",
                (channel_url, channel_name, interval, max_per),
            )
            conn.commit()
            return cur.lastrowid

    @staticmethod
    def list_all() -> List[Dict]:
        with get_conn() as conn:
            rows = conn.execute("SELECT * FROM subscriptions ORDER BY created_at DESC").fetchall()
            return [dict(r) for r in rows]

    @staticmethod
    def update_last_check(sub_id: int, video_id: str):
        with get_conn() as conn:
            conn.execute(
                "UPDATE subscriptions SET last_checked_at=?, last_video_id=? WHERE id=?",
                (datetime.utcnow().isoformat(), video_id, sub_id),
            )
            conn.commit()

    @staticmethod
    def delete(sub_id: int) -> bool:
        with get_conn() as conn:
            cur = conn.execute("DELETE FROM subscriptions WHERE id=?", (sub_id,))
            conn.commit()
            return cur.rowcount > 0