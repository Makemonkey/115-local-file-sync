from __future__ import annotations

import math
import threading
import time
import uuid
from typing import Any

from .db import Database

META_KEY = "access_budget"
OUTCOMES = ("success", "rate_limited", "other_error")
BAD_OUTCOME = "rate_limited"

WINDOW_1H = 3600.0
WINDOW_24H = 86400.0
MAX_EVENTS = 5000
MAX_OPERATION_LENGTH = 64
LOCAL_OPERATIONS = frozenset({"/v1/scan", "/v1/local-browse"})

BAD_HTTP_STATUS = frozenset({403, 405, 418, 429})
BAD_API_CODES = frozenset({"406", "770004"})
AUTH_API_CODES = frozenset({"40140109", "40140110", "40140116"})
BAD_MESSAGE_KEYWORDS = ("访问上限", "频繁", "频率", "限流", "too many", "frequent")
SUCCESS_API_CODES = frozenset({"", "0", "1", "true"})

MAX_PENALTY_LEVEL = 10
EXPLORATION_PACE = 0.05
EXPLORATION_SAMPLES = 3
OUTCOME_SCORES = {"success": 0, "other_error": 1, "rate_limited": 2}
SCORE_OUTCOMES = {score: name for name, score in OUTCOME_SCORES.items()}

TREND_MIN_SAMPLES = 10
TREND_DELTA = 0.05

DEFAULT_HOURLY_BUDGET = 120
DEFAULT_DAILY_BUDGET = 1200
DEFAULT_WARNING_PERCENT = 80.0
DEFAULT_COOLDOWN_MINUTES = 10.0
DEFAULT_MAX_COOLDOWN_MINUTES = 120.0

DISCLAIMER = "以上仅为根据本地记录的请求次数给出的节奏建议，用来帮助安排同步速度，不预测封禁，也不保证账号安全。"


class BudgetExceeded(RuntimeError):
    def __init__(self, wait_seconds: float):
        self.wait_seconds = max(1.0, float(wait_seconds))
        super().__init__(f"统一请求预算已用尽，约 {math.ceil(self.wait_seconds)} 秒后释放额度")


def _normalize_code(api_code: str | int | None) -> str:
    if api_code is None:
        return ""
    return str(api_code).strip().lower()


def _looks_like_html(content_type: str, message: str) -> bool:
    ctype = str(content_type or "").lower()
    if "text/html" in ctype or "application/xhtml" in ctype:
        return True
    text = str(message or "").lstrip().lower()
    return "<!doctype html" in text or "<html" in text


def classify(status_code: int | None, api_code: str | None, message: str, content_type: str = "") -> str:
    """保守识别单次逻辑请求结果，只把明确的频控/拦截信号判为坏样本。"""
    status = status_code if isinstance(status_code, int) and not isinstance(status_code, bool) else None
    if status is not None and status >= 500:
        return "other_error"
    if status in BAD_HTTP_STATUS:
        return "rate_limited"
    if status == 401:
        return "other_error"
    code = _normalize_code(api_code)
    if code in AUTH_API_CODES:
        return "other_error"
    if code in BAD_API_CODES:
        return "rate_limited"
    text = str(message or "").lower()
    if any(keyword in text for keyword in BAD_MESSAGE_KEYWORDS):
        return "rate_limited"
    if _looks_like_html(content_type, message):
        return "rate_limited"
    if status is not None and 200 <= status < 300 and code in SUCCESS_API_CODES:
        return "success"
    return "other_error"


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _finite_number(value: Any, default: float) -> float:
    if isinstance(value, bool):
        return default
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    return number if math.isfinite(number) else default


def _positive_int(value: Any, default: int) -> int:
    number = _finite_number(value, float(default))
    return int(number) if number > 0 else default


def _health(config: Any) -> dict[str, Any]:
    return _as_dict(_as_dict(config).get("health"))


def _cooldown_limits(health: dict[str, Any] | None = None) -> tuple[float, float]:
    health = _as_dict(health)
    base_minutes = _finite_number(health.get("cooldown_minutes"), DEFAULT_COOLDOWN_MINUTES)
    if base_minutes <= 0:
        base_minutes = DEFAULT_COOLDOWN_MINUTES
    max_minutes = _finite_number(health.get("max_cooldown_minutes"), DEFAULT_MAX_COOLDOWN_MINUTES)
    if max_minutes <= 0:
        max_minutes = DEFAULT_MAX_COOLDOWN_MINUTES
    max_minutes = max(max_minutes, base_minutes)
    return max(1.0, base_minutes * 60.0), max(1.0, max_minutes * 60.0)


def cooldown_seconds(level: int, health: dict[str, Any] | None = None) -> int:
    base, maximum = _cooldown_limits(health)
    safe_level = min(MAX_PENALTY_LEVEL, max(1, int(level)))
    return int(min(maximum, max(1.0, base) * (2 ** (safe_level - 1))))


def _median_outcome(samples: list[str]) -> str:
    scores = sorted(OUTCOME_SCORES.get(sample, 1) for sample in samples)
    middle = scores[len(scores) // 2]
    return SCORE_OUTCOMES.get(middle, "other_error")


def _format_rate(rate: float) -> str:
    return f"{rate * 100:.1f}%"


def _summarize(events: list[dict[str, Any]], budget: int) -> dict[str, Any]:
    total = len(events)
    success = sum(1 for event in events if event["outcome"] == "success")
    bad = sum(1 for event in events if event["outcome"] == BAD_OUTCOME)
    other = total - success - bad
    bad_rate = bad / total if total else 0.0
    used_percent = round(total / budget * 100.0, 1) if budget > 0 else 0.0
    return {
        "total": total,
        "success": success,
        "bad": bad,
        "other": other,
        "bad_rate": round(bad_rate, 4),
        "budget": budget,
        "used_percent": used_percent,
    }


class AccessBudget:
    def __init__(self, db: Database):
        self.db = db
        self._lock = threading.RLock()
        self._reservation_condition = threading.Condition(self._lock)
        self.state = self._load_state()

    def _load_state(self) -> dict[str, Any]:
        raw = self.db.get_meta(META_KEY, {})
        raw = raw if isinstance(raw, dict) else {}
        events: list[dict[str, Any]] = []
        raw_events = raw.get("events")
        if isinstance(raw_events, list):
            for item in raw_events:
                if not isinstance(item, dict):
                    continue
                outcome = item.get("outcome")
                timestamp = _finite_number(item.get("t"), -1.0)
                operation = str(item.get("operation") or "")[:MAX_OPERATION_LENGTH]
                if outcome not in OUTCOMES or timestamp < 0 or operation in LOCAL_OPERATIONS:
                    continue
                events.append({
                    "t": float(timestamp),
                    "outcome": outcome,
                    "operation": operation,
                    "reserved": bool(item.get("reserved", False)),
                    "reservation_id": str(item.get("reservation_id") or ""),
                })
        events = events[-MAX_EVENTS:]
        penalty = raw.get("penalty_level", 0)
        if isinstance(penalty, bool):
            penalty_level = 0
        else:
            try:
                penalty_level = min(MAX_PENALTY_LEVEL, max(0, int(penalty)))
            except (TypeError, ValueError):
                penalty_level = 0
        raw_samples = raw.get("exploration_samples")
        samples = [
            sample for sample in raw_samples
            if sample in {"success", "other_error"}
        ][-EXPLORATION_SAMPLES:] if isinstance(raw_samples, list) else []
        return {
            "events": events,
            "penalty_level": penalty_level,
            "cooldown_until": max(0.0, _finite_number(raw.get("cooldown_until"), 0.0)),
            "last_penalty_at": max(0.0, _finite_number(raw.get("last_penalty_at"), 0.0)),
            "exploration_samples": samples,
        }

    def _save(self) -> None:
        self.db.set_meta(META_KEY, self.state)

    def _health_from_db(self) -> dict[str, Any]:
        try:
            config = self.db.get_config()
        except Exception:
            return {}
        return _health(config)

    def _is_exploring(self, now: float) -> bool:
        if int(self.state.get("penalty_level", 0)) <= 0:
            return False
        if float(self.state.get("cooldown_until", 0.0)) > now:
            return False
        cutoff = now - WINDOW_1H
        if float(self.state.get("last_penalty_at", 0.0)) > cutoff:
            return False
        return not any(
            event["outcome"] == BAD_OUTCOME and event["t"] >= cutoff
            for event in self.state["events"]
        )

    def record(
        self,
        outcome: str | None = None,
        operation: str = "",
        *,
        status_code: int | None = None,
        api_code: str | None = None,
        message: str = "",
        content_type: str = "",
        config: dict[str, Any] | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        if outcome is None:
            outcome = classify(status_code, api_code, message, content_type)
        if outcome not in OUTCOMES:
            raise ValueError("outcome 必须是 success、rate_limited 或 other_error")
        timestamp = time.time() if now is None else float(now)
        op = str(operation or "")[:MAX_OPERATION_LENGTH]
        health = _health(config) if config is not None else self._health_from_db()
        with self._lock:
            exploring = self._is_exploring(timestamp)
            events = [
                *[event for event in self.state["events"] if event.get("reserved")],
                *[event for event in self.state["events"] if not event.get("reserved")],
                {"t": timestamp, "outcome": outcome, "operation": op, "reserved": False},
            ]
            cutoff = timestamp - WINDOW_24H
            events = [event for event in events if event["t"] >= cutoff]
            if len(events) > MAX_EVENTS:
                events = events[-MAX_EVENTS:]
            self.state["events"] = events[-MAX_EVENTS:]
            if outcome == BAD_OUTCOME:
                level = min(MAX_PENALTY_LEVEL, int(self.state.get("penalty_level", 0)) + 1)
                seconds = cooldown_seconds(level, health)
                self.state["penalty_level"] = level
                self.state["last_penalty_at"] = timestamp
                self.state["cooldown_until"] = max(
                    float(self.state.get("cooldown_until", 0.0)), timestamp + seconds
                )
                self.state["exploration_samples"] = []
            elif exploring and outcome in {"success", "other_error"}:
                samples = [*self.state.get("exploration_samples", []), outcome]
                if len(samples) >= EXPLORATION_SAMPLES:
                    if _median_outcome(samples[:EXPLORATION_SAMPLES]) == "success":
                        level = max(0, int(self.state.get("penalty_level", 0)) - 1)
                        self.state["penalty_level"] = level
                        if level == 0:
                            self.state["cooldown_until"] = 0.0
                    samples = []
                self.state["exploration_samples"] = samples
            self._save()
            return {
                "time": timestamp,
                "outcome": outcome,
                "operation": op,
                "exploring": exploring,
                "penalty_level": self.state["penalty_level"],
                "cooldown_until": self.state["cooldown_until"],
            }

    def reserve_request(
        self,
        operation: str = "",
        *,
        now: float | None = None,
    ) -> str:
        """原子占用一个滚动小时/日请求额度并返回预留 ID；超限时抛出 BudgetExceeded。"""
        timestamp = time.time() if now is None else float(now)
        config = self.db.get_config()
        health = _health(config)
        hourly_budget = _positive_int(health.get("request_budget_per_hour"), DEFAULT_HOURLY_BUDGET)
        daily_budget = _positive_int(health.get("request_budget_per_day"), DEFAULT_DAILY_BUDGET)
        with self._lock:
            self.state["events"] = [
                event for event in self.state["events"]
                if event.get("reserved") or event["t"] >= timestamp - WINDOW_24H
            ][-MAX_EVENTS:]
            recent_hour = [event for event in self.state["events"] if timestamp - WINDOW_1H <= event["t"] <= timestamp]
            recent_day = [event for event in self.state["events"] if timestamp - WINDOW_24H <= event["t"] <= timestamp]
            waits = []
            if len(recent_hour) >= hourly_budget:
                waits.append(max(0.0, min(event["t"] for event in recent_hour) + WINDOW_1H - timestamp))
            if len(recent_day) >= daily_budget:
                waits.append(max(0.0, min(event["t"] for event in recent_day) + WINDOW_24H - timestamp))
            wait = max(waits, default=0.0)
            if wait > 0:
                self._save()
                raise BudgetExceeded(wait)
            reservation_id = uuid.uuid4().hex
            self.state["events"].append({
                "t": timestamp,
                "outcome": "other_error",
                "operation": str(operation or "")[:MAX_OPERATION_LENGTH],
                "reserved": True,
                "reservation_id": reservation_id,
            })
            self._save()
            return reservation_id

    def settle_reservation(
        self,
        reservation_id: str,
        *,
        status_code: int | None = None,
        api_code: str | None = None,
        message: str = "",
        content_type: str = "",
        outcome: str | None = None,
    ) -> dict[str, Any] | None:
        if outcome is None:
            outcome = classify(status_code, api_code, message, content_type)
        if outcome not in OUTCOMES:
            raise ValueError("outcome 必须是 success、rate_limited 或 other_error")
        timestamp = time.time()
        with self._lock:
            event = next((item for item in self.state["events"] if item.get("reservation_id") == reservation_id), None)
            if event is None:
                return None
            event["t"] = timestamp
            event["outcome"] = outcome
            event["reserved"] = False
            event.pop("reservation_id", None)
            self.state["events"] = [
                item for item in self.state["events"]
                if item.get("reserved") or item["t"] >= timestamp - WINDOW_24H
            ]
            if outcome == BAD_OUTCOME:
                health = self._health_from_db()
                level = min(MAX_PENALTY_LEVEL, int(self.state.get("penalty_level", 0)) + 1)
                self.state["penalty_level"] = level
                self.state["last_penalty_at"] = timestamp
                self.state["cooldown_until"] = max(
                    float(self.state.get("cooldown_until", 0.0)),
                    timestamp + cooldown_seconds(level, health),
                )
                self.state["exploration_samples"] = []
            self._save()
            self._reservation_condition.notify_all()
            return {"time": timestamp, "outcome": outcome, "operation": event["operation"]}

    def wait_seconds(self, *, now: float | None = None) -> float:
        timestamp = time.time() if now is None else float(now)
        config = self.db.get_config()
        health = _health(config)
        hourly_budget = _positive_int(health.get("request_budget_per_hour"), DEFAULT_HOURLY_BUDGET)
        daily_budget = _positive_int(health.get("request_budget_per_day"), DEFAULT_DAILY_BUDGET)
        with self._lock:
            self.state["events"] = [
                event for event in self.state["events"]
                if event.get("reserved") or event["t"] >= timestamp - WINDOW_24H
            ][-MAX_EVENTS:]
            recent_hour = [event for event in self.state["events"] if timestamp - WINDOW_1H <= event["t"] <= timestamp]
            recent_day = [event for event in self.state["events"] if timestamp - WINDOW_24H <= event["t"] <= timestamp]
            waits = []
            if len(recent_hour) >= hourly_budget:
                waits.append(max(0.0, min(event["t"] for event in recent_hour) + WINDOW_1H - timestamp))
            if len(recent_day) >= daily_budget:
                waits.append(max(0.0, min(event["t"] for event in recent_day) + WINDOW_24H - timestamp))
            self._save()
            return max(waits, default=0.0)

    def snapshot(self, config: dict[str, Any], *, now: float | None = None) -> dict[str, Any]:
        timestamp = time.time() if now is None else float(now)
        health = _health(config)
        hourly_budget = _positive_int(health.get("request_budget_per_hour"), DEFAULT_HOURLY_BUDGET)
        daily_budget = _positive_int(health.get("request_budget_per_day"), DEFAULT_DAILY_BUDGET)
        warning_percent = _finite_number(health.get("budget_warning_percent"), DEFAULT_WARNING_PERCENT)
        warning_percent = min(100.0, max(1.0, warning_percent))
        with self._lock:
            events = [dict(event) for event in self.state["events"]]
            penalty_level = int(self.state.get("penalty_level", 0))
            cooldown_until = float(self.state.get("cooldown_until", 0.0))
            samples = list(self.state.get("exploration_samples", []))
            exploring = self._is_exploring(timestamp)

        cutoff_1h = timestamp - WINDOW_1H
        cutoff_prev = timestamp - 2 * WINDOW_1H
        cutoff_24h = timestamp - WINDOW_24H
        reserved_events = [event for event in events if event.get("reserved")]
        counted_events = [event for event in events if not event.get("reserved")]
        recent_events = [event for event in counted_events if cutoff_1h <= event["t"] <= timestamp]
        previous_events = [event for event in counted_events if cutoff_prev <= event["t"] < cutoff_1h]
        day_events = [event for event in counted_events if cutoff_24h <= event["t"] <= timestamp]
        reserved_hour = sum(1 for event in reserved_events if cutoff_1h <= event["t"] <= timestamp)
        reserved_day = sum(1 for event in reserved_events if cutoff_24h <= event["t"] <= timestamp)

        window_1h = _summarize(recent_events, hourly_budget)
        window_24h = _summarize(day_events, daily_budget)
        recent_rate = window_1h["bad"] / window_1h["total"] if window_1h["total"] else 0.0
        day_rate = window_24h["bad"] / window_24h["total"] if window_24h["total"] else 0.0
        previous_total = len(previous_events)
        previous_bad = sum(1 for event in previous_events if event["outcome"] == BAD_OUTCOME)
        previous_rate = previous_bad / previous_total if previous_total else 0.0
        delta_value = recent_rate - previous_rate

        if window_1h["total"] < TREND_MIN_SAMPLES or previous_total < TREND_MIN_SAMPLES:
            trend = "insufficient"
        elif delta_value >= TREND_DELTA:
            trend = "rising"
        elif delta_value <= -TREND_DELTA:
            trend = "falling"
        else:
            trend = "stable"

        cooldown_remaining = max(0, int(math.ceil(cooldown_until - timestamp))) if cooldown_until > timestamp else 0
        base_seconds, max_seconds = _cooldown_limits(health)
        next_penalty_seconds = cooldown_seconds(min(MAX_PENALTY_LEVEL, penalty_level + 1), health)

        hourly_used = window_1h["total"]
        daily_used = window_24h["total"]
        hourly_pct = round((hourly_used + reserved_hour) / hourly_budget * 100.0, 1) if hourly_budget > 0 else 0.0
        daily_pct = round((daily_used + reserved_day) / daily_budget * 100.0, 1) if daily_budget > 0 else 0.0
        hourly_exhausted = hourly_used + reserved_hour >= hourly_budget
        daily_exhausted = daily_used + reserved_day >= daily_budget

        recent_bad = window_1h["bad"]
        recent_other = window_1h["other"]
        if (
            hourly_exhausted
            or daily_exhausted
            or penalty_level >= 3
            or (cooldown_remaining > 0 and (penalty_level >= 2 or recent_bad >= 2))
            or (recent_bad >= 3 and recent_rate >= 0.10)
            or (window_1h["total"] >= 10 and recent_rate >= 0.20)
        ):
            level = "high"
        elif (
            penalty_level >= 1
            or cooldown_remaining > 0
            or (recent_bad >= 2 and recent_rate >= 0.05)
            or (window_1h["total"] >= 10 and recent_rate >= 0.10)
            or trend == "rising"
            or hourly_pct >= warning_percent
            or daily_pct >= warning_percent
        ):
            level = "elevated"
        elif (
            recent_bad >= 1
            or trend == "falling"
            or (window_1h["total"] >= 10 and recent_other / window_1h["total"] >= 0.20)
        ):
            level = "watch"
        else:
            level = "normal"

        base_interval = max(WINDOW_1H / hourly_budget, WINDOW_24H / daily_budget)
        factor = {"normal": 1.0, "watch": 1.25, "elevated": 2.0, "high": 4.0}[level]
        if trend == "rising":
            factor = max(factor, 1.5)
        if exploring:
            factor = max(factor, 1.0 / EXPLORATION_PACE)
        interval = math.ceil(base_interval * factor)
        if hourly_exhausted or daily_exhausted:
            interval = max(interval, budget_wait)
        budget_wait = 0
        hourly_counted = [*recent_events, *(event for event in reserved_events if cutoff_1h <= event["t"] <= timestamp)]
        daily_counted = [*day_events, *(event for event in reserved_events if cutoff_24h <= event["t"] <= timestamp)]
        if hourly_exhausted and hourly_counted:
            oldest = min(event["t"] for event in hourly_counted)
            budget_wait = max(budget_wait, math.ceil(oldest + WINDOW_1H - timestamp))
        if daily_exhausted and daily_counted:
            oldest = min(event["t"] for event in daily_counted)
            budget_wait = max(budget_wait, math.ceil(oldest + WINDOW_24H - timestamp))
        if budget_wait > 0:
            interval = max(interval, budget_wait)
        if cooldown_remaining > 0:
            interval = max(interval, cooldown_remaining)
        suggested_interval = max(1, int(interval))

        projection = {
            "is_projection": True,
            "basis": "按最近 1 小时的平均请求速度估算",
            "projected_total": window_1h["total"],
            "projected_bad": window_1h["bad"],
            "projected_other": window_1h["other"],
            "projected_bad_rate": window_1h["bad_rate"],
            "hourly_budget": hourly_budget,
            "exceeds_hourly_budget": window_1h["total"] > hourly_budget,
            "note": "仅为估算，供安排同步节奏参考，不代表预测或账号安全保证",
        }
        cooldown = {
            "active": cooldown_remaining > 0,
            "remaining_seconds": cooldown_remaining,
            "suggested_seconds": cooldown_remaining,
            "until": cooldown_until,
            "penalty_level": penalty_level,
            "base_seconds": int(base_seconds),
            "max_seconds": int(max_seconds),
            "next_penalty_seconds": next_penalty_seconds,
            "formula": "min(max_cooldown, max(1, base) * 2^(level-1))",
        }
        exploration = {
            "active": exploring,
            "pace_percent": int(EXPLORATION_PACE * 100),
            "samples_collected": len(samples),
            "samples_required": EXPLORATION_SAMPLES,
            "samples": samples,
            "median_rule": "3 次结果中至少有 2 次正常时，冷却等级降低 1 级",
        }

        explanation: list[str] = []
        explanation.append(
            f"最近 1 小时共发出 {window_1h['total']} 次请求（正常 {window_1h['success']}、"
            f"异常 {window_1h['bad']}、其他 {window_1h['other']}），异常占比 {_format_rate(recent_rate)}；"
            f"最近 24 小时共 {window_24h['total']} 次（正常 {window_24h['success']}、"
            f"异常 {window_24h['bad']}、其他 {window_24h['other']}），异常占比 {_format_rate(day_rate)}。"
        )
        if trend == "insufficient":
            explanation.append(
                f"趋势：数据还比较少（最近 1 小时 {window_1h['total']} 次、前一小时 {previous_total} 次，"
                f"每段至少 {TREND_MIN_SAMPLES} 次才比较），暂时不下结论。"
            )
        else:
            trend_label = {"rising": "有上升趋势", "falling": "在下降", "stable": "基本稳定"}[trend]
            explanation.append(
                f"趋势：最近 1 小时异常占比 {_format_rate(recent_rate)}，前一小时 "
                f"{_format_rate(previous_rate)}（变化 {delta_value * 100:+.1f} 个百分点），整体{trend_label}。"
            )
        if penalty_level > 0:
            explanation.append(
                f"当前冷却等级 {penalty_level}/{MAX_PENALTY_LEVEL}，还需等待 {cooldown_remaining} 秒；"
                "冷却时间会逐次加倍，不会自动缩短，越早放慢请求越容易恢复。"
            )
        else:
            explanation.append("当前没有限流冷却，保持正常节奏即可。")
        if exploring:
            explanation.append(
                f"正在缓慢试探请求：冷却已结束且最近 1 小时没有异常，当前速度约为正常的 5%"
                f"（已收集 {len(samples)}/{EXPLORATION_SAMPLES} 个结果样本）；"
                "连续 3 次结果中至少有 2 次正常时，冷却等级会降低 1 级。"
            )
        elif penalty_level > 0 and cooldown_remaining > 0:
            explanation.append("冷却还没结束，暂不恢复正常速度。")
        elif penalty_level > 0:
            explanation.append("最近 1 小时仍有异常请求，暂不恢复正常速度；等这段时间过去后会以 5% 速度缓慢试探。")
        explanation.append(
            f"请求次数（按滚动时间统计）：本小时 {hourly_used}/{hourly_budget}（{hourly_pct:.1f}%），"
            f"今天 {daily_used}/{daily_budget}（{daily_pct:.1f}%），提醒线 {warning_percent:g}%。"
        )
        if hourly_exhausted:
            explanation.append("本小时请求次数已到上限，建议等最早的请求超过 1 小时后再继续。")
        if daily_exhausted:
            explanation.append("今天的请求次数已到上限，建议等最早的请求超过 24 小时后再继续。")
        if not hourly_exhausted and not daily_exhausted and (
            hourly_pct >= warning_percent or daily_pct >= warning_percent
        ):
            explanation.append("请求次数已超过提醒线，建议放慢速度。")
        explanation.append(
            f"按当前速度估算，下一小时大约还会发出 {window_1h['total']} 次请求，"
            f"其中约 {window_1h['bad']} 次异常；这只是估算，用来安排节奏，不代表预测或账号安全保证。"
        )
        level_labels = {"normal": "正常", "watch": "留意", "elevated": "偏快", "high": "需要放慢"}
        reasons = [f"当前状态：{level_labels.get(level, level)}"]
        if trend == "rising":
            reasons.append("异常请求在增加")
        if exploring:
            reasons.append("正在缓慢试探")
        if cooldown_remaining > 0:
            reasons.append(f"冷却还剩 {cooldown_remaining} 秒")
        if budget_wait > 0:
            reasons.append(f"约 {budget_wait} 秒后释放额度")
        explanation.append(
            f"建议每 {suggested_interval} 秒发起一次请求（基础间隔 {base_interval:.1f} 秒，"
            f"按当前情况放慢 {factor:g} 倍；原因：{'、'.join(reasons)}）。"
        )
        if len(events) >= MAX_EVENTS:
            explanation.append(f"事件列表已达上限 {MAX_EVENTS} 条，更早样本已丢弃，统计仅基于保留样本。")
        explanation.append(DISCLAIMER)

        return {
            "generated_at": timestamp,
            "window_1h": window_1h,
            "window_24h": window_24h,
            "bad_rate": {"1h": window_1h["bad_rate"], "24h": window_24h["bad_rate"]},
            "trend": trend,
            "trend_detail": {
                "recent_1h_total": window_1h["total"],
                "recent_1h_bad": recent_bad,
                "recent_1h_bad_rate": round(recent_rate, 4),
                "previous_1h_total": previous_total,
                "previous_1h_bad": previous_bad,
                "previous_1h_bad_rate": round(previous_rate, 4),
                "delta": round(delta_value, 4),
                "min_samples": TREND_MIN_SAMPLES,
                "threshold": TREND_DELTA,
            },
            "level": level,
            "next_hour_projection": projection,
            "hourly_budget": hourly_budget,
            "daily_budget": daily_budget,
            "hourly_used": hourly_used,
            "daily_used": daily_used,
            "hourly_reserved": reserved_hour,
            "daily_reserved": reserved_day,
            "hourly_used_percent": hourly_pct,
            "daily_used_percent": daily_pct,
            "budget_warning_percent": warning_percent,
            "suggested_interval_seconds": suggested_interval,
            "cooldown": cooldown,
            "penalty_level": penalty_level,
            "exploration": exploration,
            "event_count": len(events),
            "event_limit": MAX_EVENTS,
            "explanation": explanation,
            "disclaimer": DISCLAIMER,
        }
