from __future__ import annotations

import time
from typing import Any

import httpx

from . import __version__
from .db import Database

EVENT_FLAGS = {
    "success": "on_success",
    "failure": "on_failure",
    "auth_expired": "on_auth_expired",
    "cooldown": "on_cooldown",
}

_client: httpx.AsyncClient | None = None


async def _get_client() -> httpx.AsyncClient:
    global _client
    if _client is None or _client.is_closed:
        _client = httpx.AsyncClient(follow_redirects=False, trust_env=True, headers={"User-Agent": f"Sync115/{__version__}"})
    return _client


async def close() -> None:
    global _client
    client, _client = _client, None
    if client is not None and not client.is_closed:
        await client.aclose()


async def send(db: Database, event: str, title: str, message: str) -> bool:
    config = db.get_config()
    notify_config: dict[str, Any] = config["notify"]
    flag = EVENT_FLAGS.get(event)
    if not flag or not notify_config.get("enabled") or not notify_config.get(flag):
        return False
    url = str(notify_config.get("webhook_url") or "").strip()
    if not url:
        return False
    payload = {
        "source": "sync115",
        "event": event,
        "title": title,
        "message": message[:1000],
        "timestamp": int(time.time()),
    }
    timeout = max(5, min(15, int(config["limits"]["request_timeout_seconds"])))
    try:
        client = await _get_client()
        response = await client.post(url, json=payload, timeout=timeout)
    except httpx.HTTPError as exc:
        db.log("WARNING", f"通知发送失败：事件 {event}，{type(exc).__name__}")
        return False
    if response.status_code >= 300:
        db.log("WARNING", f"通知发送失败：事件 {event}，HTTP {response.status_code}")
        return False
    db.log("INFO", f"通知已发送：事件 {event}")
    return True
