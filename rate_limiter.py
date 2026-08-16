"""自製簡易 rate limiter + 每月額度檢查。"""
import time
from collections import defaultdict, deque
from typing import Optional, Tuple
from config import RATE_LIMIT_PER_MIN, RATE_LIMIT_PER_HOUR, QUEUE_MAX_SIZE, MONTHLY_QUOTA
from database import QuotaDB

_minute_buckets: dict = defaultdict(lambda: deque())
_hour_buckets: dict = defaultdict(lambda: deque())


def _clean_old(buckets: dict, window: int):
    now = time.time()
    for ip, dq in list(buckets.items()):
        while dq and dq[0] < now - window:
            dq.popleft()
        if not dq:
            del buckets[ip]


def check_rate_limit(ip: str) -> Tuple[bool, str]:
    now = time.time()
    _clean_old(_minute_buckets, 60)
    _minute_buckets[ip].append(now)
    if len(_minute_buckets[ip]) > RATE_LIMIT_PER_MIN:
        return False, f"Rate limit: max {RATE_LIMIT_PER_MIN} requests/min"
    _clean_old(_hour_buckets, 3600)
    _hour_buckets[ip].append(now)
    if len(_hour_buckets[ip]) > RATE_LIMIT_PER_HOUR:
        return False, f"Rate limit: max {RATE_LIMIT_PER_HOUR} requests/hour"
    return True, ""


def check_quota(user_id: str) -> Tuple[bool, str]:
    """檢查用戶本月額度 (30條/月, 每月1號重置)。"""
    used = QuotaDB.get_monthly_count(user_id)
    if used >= MONTHLY_QUOTA:
        return False, f"Monthly quota exceeded ({used}/{MONTHLY_QUOTA}). Resets on 1st of next month."
    return True, ""


_circuit_failures = 0
_circuit_tripped_at: Optional[float] = None


def circuit_check() -> Tuple[bool, str]:
    global _circuit_failures, _circuit_tripped_at
    from config import CIRCUIT_FAIL_THRESHOLD, CIRCUIT_COOLDOWN_SEC
    if _circuit_tripped_at:
        elapsed = time.time() - _circuit_tripped_at
        if elapsed < CIRCUIT_COOLDOWN_SEC:
            remain = int(CIRCUIT_COOLDOWN_SEC - elapsed)
            return False, f"Circuit breaker active. Retry in {remain}s"
        else:
            _circuit_tripped_at = None
            _circuit_failures = 0
    return True, ""


def record_failure():
    global _circuit_failures, _circuit_tripped_at
    from config import CIRCUIT_FAIL_THRESHOLD
    _circuit_failures += 1
    if _circuit_failures >= CIRCUIT_FAIL_THRESHOLD:
        _circuit_tripped_at = time.time()


def record_success():
    global _circuit_failures
    _circuit_failures = max(0, _circuit_failures - 1)


def unpause_circuit():
    global _circuit_failures, _circuit_tripped_at
    _circuit_failures = 0
    _circuit_tripped_at = None