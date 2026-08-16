"""集中管理環境變數，唔使散落到各個文件。"""
import os

# ── 服務 ──
HOST = os.getenv("YTB_HOST", "0.0.0.0")
PORT = int(os.getenv("YTB_PORT", "8023"))
DB_PATH = os.getenv("YTB_DB", "./jobs.db")

# ── Admin ──
ADMIN_SECRET = os.getenv("YTB_ADMIN_SECRET", "")

# ── R2 (reuse 現有 .env: R2_ACCOUNT_ID/R2_ACCESS_KEY_ID/R2_SECRET_ACCESS_KEY) ──
import os as _os
R2_ACCOUNT_ID = _os.getenv("R2_ACCOUNT_ID", "")
R2_ENDPOINT = _os.getenv("R2_ENDPOINT",
    f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com" if R2_ACCOUNT_ID else "")
R2_ACCESS_KEY = _os.getenv("R2_ACCESS_KEY", _os.getenv("R2_ACCESS_KEY_ID", ""))
R2_SECRET_KEY = _os.getenv("R2_SECRET_KEY", _os.getenv("R2_SECRET_ACCESS_KEY", ""))
R2_BUCKET = _os.getenv("R2_BUCKET", "ai-images")
R2_PUBLIC_DOMAIN = _os.getenv("R2_PUBLIC_DOMAIN", "https://r2img.hermesagent.de5.net")

# ── Telegram（可選）──
TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "")
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "")
TG_NOTIFY_ON_DONE = os.getenv("TG_NOTIFY_ON_DONE", "false").lower() == "true"

# ── 防爆 ──
RATE_LIMIT_PER_MIN = int(os.getenv("YTB_RATE_MIN", "10"))
RATE_LIMIT_PER_HOUR = int(os.getenv("YTB_RATE_HOUR", "50"))
QUEUE_MAX_SIZE = int(os.getenv("YTB_QUEUE_MAX", "100"))
CIRCUIT_FAIL_THRESHOLD = int(os.getenv("YTB_CIRCUIT_THRESHOLD", "3"))
CIRCUIT_COOLDOWN_SEC = int(os.getenv("YTB_CIRCUIT_COOLDOWN", "1800"))

# ── 額度 ──
MONTHLY_QUOTA = int(os.getenv("YTB_MONTHLY_QUOTA", "30"))
MAX_VIDEO_DURATION_MIN = int(os.getenv("YTB_MAX_DURATION", "30"))

# ── 報錯 ──
SENTRY_DSN = os.getenv("SENTRY_DSN", "")

# ── 公海刪除密碼（唔設 = 停用刪除功能）──
EXPLORE_DELETE_PASSWORD = os.getenv("YTB_EXPLORE_PASSWORD", "")

# ── 排程 ──
SCHEDULER_ENABLED = os.getenv("YTB_SCHEDULER", "true").lower() == "true"
SCHEDULER_INTERVAL_HOURS = int(os.getenv("YTB_SCHED_INTERVAL", "6"))