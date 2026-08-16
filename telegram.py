"""可選 Telegram 通知。Done 時靜音推送，唔騷擾。"""
import requests
from config import TG_BOT_TOKEN, TG_CHAT_ID, TG_NOTIFY_ON_DONE


def _api(method: str, payload: dict):
    if not TG_BOT_TOKEN:
        return None
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/{method}"
    try:
        r = requests.post(url, json=payload, timeout=10)
        return r.json()
    except Exception:
        return None


def notify_done(title: str, url: str, summary: str, thumb_r2: str = ""):
    if not TG_NOTIFY_ON_DONE or not TG_CHAT_ID:
        return
    text = f"<b>{title}</b>\n\n{summary[:200]}...\n\n<a href='{url}'>Watch</a>"
    if thumb_r2:
        _api("sendPhoto", {
            "chat_id": TG_CHAT_ID,
            "photo": thumb_r2,
            "caption": text,
            "parse_mode": "HTML",
            "disable_notification": True,
        })
    else:
        _api("sendMessage", {
            "chat_id": TG_CHAT_ID,
            "text": text,
            "parse_mode": "HTML",
            "disable_notification": True,
        })


def notify_error(title: str, url: str, error: str):
    if not TG_CHAT_ID:
        return
    text = f"<b>Failed:</b> {title}\n<code>{error[:300]}</code>\n\n<a href='{url}'>URL</a>"
    _api("sendMessage", {
        "chat_id": TG_CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_notification": True,
    })