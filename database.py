"""SQLite 數據層。v2: user_id/is_public/公海/額度/error_logs + 舊 DB migration。"""
import sqlite3
import json
from datetime import datetime
from typing import Optional, List, Dict, Any
from contextlib import contextmanager
from config import DB_PATH

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    video_id TEXT NOT NULL,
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
    user_id TEXT NOT NULL DEFAULT 'usr_legacy',
    is_public INTEGER DEFAULT 0,
    eta TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    UNIQUE(video_id, user_id)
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

CREATE TABLE IF NOT EXISTS user_quotas (
    user_id TEXT PRIMARY KEY,
    month TEXT,
    count INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS error_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER,
    user_id TEXT,
    video_id TEXT,
    error_msg TEXT,
    traceback TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_user ON jobs(user_id);
CREATE INDEX IF NOT EXISTS idx_jobs_public ON jobs(is_public);
CREATE INDEX IF NOT EXISTS idx_jobs_created ON jobs(created_at DESC);
"""

MIGRATIONS = [
    # 舊 DB (v1) 冇呢啲 column — ALTER TABLE ADD COLUMN (SQLite 冇 IF NOT EXISTS, 用 try/except)
    ("ALTER TABLE jobs ADD COLUMN user_id TEXT NOT NULL DEFAULT 'usr_legacy'", "column user_id"),
    ("ALTER TABLE jobs ADD COLUMN is_public INTEGER DEFAULT 0", "column is_public"),
    ("ALTER TABLE jobs ADD COLUMN eta TIMESTAMP", "column eta"),
]


def init_db():
    with get_conn() as conn:
        # 1. 舊 DB migration：先加 column 先建 index（SQLite 冇 IF NOT EXISTS column）
        for sql, _ in MIGRATIONS:
            try:
                conn.execute(sql)
                conn.commit()
            except sqlite3.OperationalError:
                pass  # column 已存在
        # 2. 新表 + index（時刻 user_id 已存在先建 idx_jobs_user）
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
    def insert(video_id: str, url: str, user_id: str = "usr_legacy", title: str = "",
               channel: str = "", is_public: int = 0) -> Optional[int]:
        try:
            with get_conn() as conn:
                cur = conn.execute(
                    "INSERT INTO jobs (video_id, url, title, channel, user_id, is_public) VALUES (?,?,?,?,?,?)",
                    (video_id, url, title, channel, user_id, is_public),
                )
                conn.commit()
                return cur.lastrowid
        except sqlite3.IntegrityError:
            return None

    @staticmethod
    def get_by_id(job_id: int, user_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
        with get_conn() as conn:
            if user_id:
                row = conn.execute(
                    "SELECT * FROM jobs WHERE id=? AND user_id=?", (job_id, user_id)
                ).fetchone()
            else:
                row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            return dict(row) if row else None

    @staticmethod
    def get_by_video_id(video_id: str, user_id: str = "usr_legacy") -> Optional[Dict[str, Any]]:
        with get_conn() as conn:
            row = conn.execute(
                "SELECT * FROM jobs WHERE video_id=? AND user_id=?", (video_id, user_id)
            ).fetchone()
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
    def set_eta(job_id: int, eta: str):
        with get_conn() as conn:
            conn.execute("UPDATE jobs SET eta=?, updated_at=? WHERE id=?",
                         (eta, datetime.utcnow().isoformat(), job_id))
            conn.commit()

    @staticmethod
    def update_result(job_id: int, title: str, channel: str, summary: str, summary_md: str,
                      r2_thumb: str, r2_images: List[str], is_public: int = 0):
        with get_conn() as conn:
            conn.execute(
                """UPDATE jobs SET title=?, channel=?, summary=?, summary_md=?,
                   r2_thumb_url=?, r2_images=?, is_public=?, updated_at=? WHERE id=?""",
                (title, channel, summary, summary_md, r2_thumb, json.dumps(r2_images),
                 is_public, datetime.utcnow().isoformat(), job_id),
            )
            conn.commit()

    @staticmethod
    def list_jobs(user_id: Optional[str] = None, status: Optional[str] = None,
                  search: str = "", include_public: bool = False,
                  limit: int = 50, offset: int = 0) -> List[Dict]:
        with get_conn() as conn:
            params = []
            where = ["1=1"]
            if user_id and not include_public:
                where.append("user_id=?")
                params.append(user_id)
            elif user_id and include_public:
                where.append("(user_id=? OR is_public=1)")
                params.append(user_id)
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
    def list_public(search: str = "", limit: int = 50, offset: int = 0) -> List[Dict]:
        with get_conn() as conn:
            params = []
            where = ["is_public=1", "status='done'"]
            if search:
                where.append("(title LIKE ? OR summary LIKE ? OR channel LIKE ?)")
                like = f"%{search}%"
                params.extend([like, like, like])
            sql = f"SELECT * FROM jobs WHERE {' AND '.join(where)} ORDER BY created_at DESC LIMIT ? OFFSET ?"
            params.extend([limit, offset])
            rows = conn.execute(sql, params).fetchall()
            return [dict(r) for r in rows]

    @staticmethod
    def count_by_status(user_id: Optional[str] = None) -> Dict[str, int]:
        with get_conn() as conn:
            if user_id:
                rows = conn.execute(
                    "SELECT status, COUNT(*) as c FROM jobs WHERE user_id=? GROUP BY status",
                    (user_id,),
                ).fetchall()
            else:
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
    def delete(job_id: int, user_id: Optional[str] = None) -> bool:
        with get_conn() as conn:
            if user_id:
                cur = conn.execute("DELETE FROM jobs WHERE id=? AND user_id=?", (job_id, user_id))
            else:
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


class QuotaDB:
    @staticmethod
    def get_monthly_count(user_id: str) -> int:
        current_month = datetime.utcnow().strftime("%Y-%m")
        with get_conn() as conn:
            row = conn.execute(
                "SELECT count, month FROM user_quotas WHERE user_id=?", (user_id,)
            ).fetchone()
            if not row or row["month"] != current_month:
                return 0
            return row["count"]

    @staticmethod
    def increment(user_id: str) -> int:
        current_month = datetime.utcnow().strftime("%Y-%m")
        with get_conn() as conn:
            row = conn.execute(
                "SELECT count, month FROM user_quotas WHERE user_id=?", (user_id,)
            ).fetchone()
            if not row or row["month"] != current_month:
                conn.execute(
                    "INSERT OR REPLACE INTO user_quotas (user_id, month, count) VALUES (?,?,1)",
                    (user_id, current_month),
                )
                count = 1
            else:
                conn.execute(
                    "UPDATE user_quotas SET count = count + 1 WHERE user_id=?",
                    (user_id,),
                )
                count = row["count"] + 1
            conn.commit()
            return count


class ErrorLogDB:
    @staticmethod
    def add(job_id: int, user_id: str, video_id: str, error_msg: str, traceback: str = ""):
        with get_conn() as conn:
            conn.execute(
                "INSERT INTO error_logs (job_id, user_id, video_id, error_msg, traceback) VALUES (?,?,?,?,?)",
                (job_id, user_id, video_id, error_msg, traceback),
            )
            conn.commit()

    @staticmethod
    def list_recent(limit: int = 50) -> List[Dict]:
        with get_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM error_logs ORDER BY created_at DESC LIMIT ?", (limit,)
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