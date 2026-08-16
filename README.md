# YT Batch Review

批量 YouTube 影片深度摘要網頁工具 — 隊列式處理，支援批量 URL / 頻道訂閱，圖片轉存 Cloudflare R2。

## 架構

```
瀏覽器 → nginx (:2096/yt-review) → FastAPI (:8023)
                                      │
                ┌──────────┬──────────┴──────────┐
                ▼          ▼                     ▼
             SQLite    R2 (圖片)          yt_review.py pipeline
             (jobs.db) (public URL)   (yt-dlp → 字幕/Gemini → grok → 抽幀)
```

- **唔並行**：BackgroundTasks 逐條處理，保護 grok pool 限額
- **唔 polling**：SSE 實時推送狀態
- **防爆**：三層防護（IP rate limit / queue 上限 / circuit breaker）

## Pipeline

`yt_review.py process_video()`：
1. yt-dlp 攞 metadata + 字幕（有字幕直接跳過轉錄）
2. 冇字幕 → Gemini ASR 轉錄（本地 whisper 已移除：太食 CPU）
3. grok-pool (:8001) 深度中文摘要（markdown，段落式）
4. 抽 5 幀 → 上傳 R2 (`r2img.<domain>` public URL)

## 部署

```bash
cd ~/yt_batch_review
python3 -m venv venv && venv/bin/pip install -r requirements.txt
# env: R2_ACCOUNT_ID / R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY / TELEGRAM_BOT_TOKEN ...
venv/bin/python main.py   # :8023
```

nginx（2096，SSE-friendly）：
```nginx
location /yt-review/ {
    proxy_pass http://127.0.0.1:8023/;
    proxy_http_version 1.1;
    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_read_timeout 86400;
    proxy_buffering off;
}
```

systemd：`/etc/systemd/system/yt-batch-review.service`（見 deploy/ 或 spec）。

## API

| 方法 | 端點 | 說明 |
|------|------|------|
| POST | `/api/jobs/batch` | 批量提交 URLs |
| POST | `/api/jobs/channel` | 頻道 → 自動拉 N 條 |
| GET | `/api/jobs` | 列表（status/search/limit/offset） |
| POST | `/api/jobs/{id}/retry` | 重試 |
| DELETE | `/api/jobs/{id}` | 刪除 |
| GET | `/api/stats` | 統計 |
| GET | `/api/stream` | SSE 實時狀態 |
| GET/POST/DELETE | `/api/subscriptions` | 頻道訂閱（APScheduler 每 6h 掃） |

## 環境變數

見 `config.py` — R2 用 Cloudflare 命名（`R2_ACCOUNT_ID`/`R2_ACCESS_KEY_ID`/`R2_SECRET_ACCESS_KEY`），TG 用 `TELEGRAM_BOT_TOKEN`/`TELEGRAM_HOME_CHANNEL`。

| 變數 | 預設 | 說明 |
|------|------|------|
| `YTB_RATE_MIN` / `YTB_RATE_HOUR` | 10 / 50 | IP rate limit |
| `YTB_QUEUE_MAX` | 100 | 隊列上限 |
| `YTB_CIRCUIT_THRESHOLD` / `YTB_CIRCUIT_COOLDOWN` | 3 / 1800 | 熔斷（連續 N 個失敗暫停 submit 半小時） |
| `YTB_MONTHLY_QUOTA` | 30 | 每用戶每月額度 |
| `YTB_MAX_DURATION` | 30 | 片長上限（分鐘） |
| `YTB_EXPLORE_PASSWORD` | （空=停用） | 公海刪除密碼，唔設則刪除功能停用 |
| `YTB_SCHEDULER` / `YTB_SCHED_INTERVAL` | true / 6 | 頻道訂閱排程 |
