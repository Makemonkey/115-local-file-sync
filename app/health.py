from __future__ import annotations

import asyncio
import time
from typing import Any

from . import notify
from .cloud115 import AuthRequired, Cloud115, CloudError, RateLimited
from .db import Database

STATE_LABELS = {
    "starting": "正在启动",
    "disabled": "检测已关闭",
    "unconfigured": "尚未配置",
    "need_authorize": "需要授权",
    "online": "账号正常",
    "network_down": "网络不通",
    "server_error": "115 服务异常",
    "storage_down": "storage 服务不可达",
    "throttled": "限流冷却中",
    "auth_expired": "授权已失效",
}


class AccountMonitor:
    def __init__(self, db: Database, cloud: Cloud115, budget: Any | None = None):
        self.db, self.cloud = db, cloud
        self.budget = budget or getattr(cloud.storage, "budget", None)
        if self.budget is None:
            from .access_budget import AccessBudget
            self.budget = AccessBudget(db)
        saved = db.get_meta("account_health", {})
        self.state = {
            "status": "starting",
            "detail": "等待首次检测",
            "network_ok": True,
            "network_latency_ms": None,
            "network_failures": 0,
            "last_network_check": 0,
            "last_account_check": 0,
            "last_success": 0,
            "cooldown_until": 0,
            "penalty_level": 0,
            "account": None,
            **saved,
        }
        self._next_network = 0.0
        self._next_account = 0.0
        self._task: asyncio.Task | None = None
        self._probe_lock = asyncio.Lock()
        self._notified_cooldown_until = 0.0
        self._notify_tasks: set[asyncio.Task] = set()

    async def start(self) -> None:
        if not self._task or self._task.done():
            self._task = asyncio.create_task(self._loop())

    async def close(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    def _save(self) -> None:
        self.db.set_meta("account_health", self.state)

    def _notify(self, event: str, title: str, message: str) -> None:
        try:
            task = asyncio.create_task(notify.send(self.db, event, title, message))
        except RuntimeError:
            return
        self._notify_tasks.add(task)
        task.add_done_callback(self._notify_tasks.discard)

    def _status(self, status: str, detail: str) -> None:
        previous = self.state.get("status")
        self.state["status"] = status
        self.state["detail"] = detail
        self._save()
        if status == "auth_expired" and previous != "auth_expired":
            self._notify("auth_expired", "115 本地文件同步器 授权失效，请重新扫码", detail)
        if status == "throttled":
            cooldown_until = float(self.state.get("cooldown_until") or 0)
            if cooldown_until and cooldown_until != self._notified_cooldown_until:
                self._notified_cooldown_until = cooldown_until
                self._notify("cooldown", "Sync115 进入限流冷却", detail)

    def budget_snapshot(self) -> dict[str, Any]:
        return self.budget.snapshot(self.db.get_config())

    def _sync_budget(self) -> dict[str, Any]:
        snapshot = self.budget_snapshot()
        self.state["cooldown_until"] = float(snapshot["cooldown"]["until"])
        self.state["penalty_level"] = int(snapshot["penalty_level"])
        return snapshot

    def cooldown_remaining(self) -> int:
        return int(self.budget_snapshot()["cooldown"]["remaining_seconds"])

    def suggested_interval(self) -> int:
        return int(self.budget_snapshot()["suggested_interval_seconds"])

    def penalize(self, reason: str = "触发 115 频控", *, classified: bool = False) -> None:
        if classified:
            self._sync_budget()
            self._status("throttled", "115 请求触发频控冷却")
            self.db.log("WARNING", self.state["detail"])
            return
        self.budget.record(outcome="rate_limited", operation="monitor.penalize", message=reason)
        self._sync_budget()
        snapshot = self.budget_snapshot()
        self._status("throttled", f"{reason}；冷却剩余 {snapshot['cooldown']['remaining_seconds']} 秒")
        self.db.log("WARNING", self.state["detail"])

    async def wait_ready(self) -> None:
        snapshot = self._sync_budget()
        if snapshot["cooldown"]["active"]:
            raise CloudError(f"账号处于限流冷却，剩余 {snapshot['cooldown']['remaining_seconds']} 秒")
        if snapshot["hourly_used"] >= snapshot["hourly_budget"] or snapshot["daily_used"] >= snapshot["daily_budget"]:
            raise CloudError("逻辑请求预算已用尽，请等待预算窗口释放")
        if self.state.get("status") == "network_down":
            raise CloudError("无法连接 115，已暂停新的上传请求")

    async def _network_check(self) -> None:
        config = self.db.get_config()["health"]
        try:
            async with asyncio.timeout(8):
                started = time.monotonic()
                reader, writer = await asyncio.open_connection("proapi.115.com", 443)
                latency = int((time.monotonic() - started) * 1000)
                writer.close()
                await writer.wait_closed()
            self.state.update(network_ok=True, network_latency_ms=latency, network_failures=0)
        except (OSError, TimeoutError) as exc:
            failures = int(self.state.get("network_failures", 0)) + 1
            self.state.update(network_ok=False, network_latency_ms=None, network_failures=failures)
            if failures >= config["network_fail_threshold"]:
                self._status("network_down", f"连不上 proapi.115.com：{exc or '连接超时'}")
        self.state["last_network_check"] = time.time()
        self._save()
        if not self.state["network_ok"] and self.state["status"] != "throttled":
            self._status("network_down", "115 网络连接尚未恢复")
        elif self.state["network_ok"] and self.state["status"] == "network_down":
            self._status("online" if self.state.get("last_success") else "starting", "网络已恢复，等待账号检测")

    async def probe_account(self) -> dict[str, Any]:
        async with self._probe_lock:
            self._sync_budget()
            if self.cooldown_remaining():
                self._status("throttled", f"限流冷却中，剩余 {self.cooldown_remaining()} 秒")
                return self.snapshot()
            auth = self.db.get_auth()
            if auth and auth.get("refresh_token") and auth.get("access_token"):
                try:
                    await self.cloud.storage.restore_authorization()
                except CloudError:
                    self._status("storage_down", "storage 暂时不可达，旧版本地凭据已保留")
                    return self.snapshot()
            self.state["last_account_check"] = time.time()
            self._save()
            try:
                info = await self.cloud.storage.account()
                status = str(info.get("status") or "").lower()
                connected = bool(info.get("connected"))
                configured = bool(info.get("configured"))
                detail = str(info.get("detail") or "")
                if not configured:
                    self.state["account"] = None
                    self._next_account = time.time() + 60
                    self._status("need_authorize", "storage 中的 115 账号尚未配置授权")
                elif not connected:
                    self.state["account"] = None
                    self._next_account = time.time() + 60
                    if status in {"error", "unavailable"}:
                        self._status("server_error", detail or "storage 中的 115 账号暂时不可用")
                    else:
                        self._status("auth_expired" if status in {"auth_expired", "need_authorize"} or "授权" in detail or "登录" in detail or "失效" in detail else "server_error", "storage 中的 115 账号未授权或不可用")
                else:
                    account = info.get("account") if isinstance(info.get("account"), dict) else {}
                    self.state["account"] = {
                        "user_name": str(account.get("user_name") or ""),
                        "level_name": str(account.get("level_name") or ""),
                    }
                    self.state["last_success"] = time.time()
                    self._next_account = time.time() + self.db.get_config()["health"]["account_check_minutes"] * 60
                    self._status("online", "115 账号连接正常，可以正常同步")
            except AuthRequired:
                self._next_account = time.time() + 60
                self._status("auth_expired", "storage 中的 115 授权已失效，请重新授权")
            except RateLimited as exc:
                self.penalize(str(exc), classified=True)
            except (CloudError, OSError, TimeoutError):
                self._next_account = time.time() + 60
                self._status("storage_down", "storage 暂时不可达，无法确认账号状态")
            self._sync_budget()
            return self.snapshot()

    async def _tick(self) -> None:
        config = self.db.get_config()["health"]
        self._sync_budget()
        now = time.time()
        remaining = self.cooldown_remaining()
        if remaining:
            if self.state["status"] != "throttled":
                self._status("throttled", f"限流冷却中，剩余 {remaining} 秒")
            self._next_account = max(self._next_account, float(self.state["cooldown_until"]))
        elif self.state["status"] == "throttled":
            self._status("online" if self.state.get("last_success") else "starting", "冷却已结束，恢复账号检测")

        if now >= self._next_network:
            await self._network_check()
            interval = config["network_check_seconds"] if self.state["network_ok"] else min(config["network_check_seconds"], 10)
            self._next_network = now + max(5, interval)

        if not config["enabled"]:
            if self.state["status"] not in {"throttled", "auth_expired", "need_authorize", "storage_down"}:
                self._status("disabled", "周期检测已在配置中关闭；限流冷却仍会生效")
            return
        if not self.state["network_ok"] or remaining:
            return
        if now >= self._next_account:
            await self.probe_account()

    async def _loop(self) -> None:
        while True:
            try:
                await self._tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._status("server_error", f"健康检查异常：{exc}")
            await asyncio.sleep(1)

    def snapshot(self) -> dict[str, Any]:
        self._sync_budget()
        remaining = self.cooldown_remaining()
        keys = (
            "status", "detail", "network_ok", "network_latency_ms", "network_failures",
            "last_network_check", "last_account_check", "last_success", "cooldown_until",
            "penalty_level", "account",
        )
        account = self.state.get("account")
        account = {key: str(account.get(key) or "") for key in ("user_name", "level_name")} if isinstance(account, dict) else None
        return {
            **{key: self.state.get(key) for key in keys},
            "account": account,
            "status_label": STATE_LABELS.get(self.state["status"], self.state["status"]),
            "cooldown_remaining": remaining,
            "cooldown_suggested_seconds": int(self.budget_snapshot()["cooldown"]["suggested_seconds"]),
            "enabled": self.db.get_config()["health"]["enabled"],
        }
