from __future__ import annotations

import asyncio
import base64
import hashlib
import io
import random
import time
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlencode

import httpx
import qrcode

from . import __version__
from .db import Database

PASSPORT_BASE = "https://passportapi.115.com"
QRCODE_BASE = "https://qrcodeapi.115.com"
USER_AGENT = f"Sync115/{__version__}"


class CloudError(RuntimeError):
    pass


class AuthRequired(CloudError):
    pass


class RateLimited(CloudError):
    pass


@dataclass
class DeviceFlow:
    client_id: str
    uid: str
    verifier: str
    qrcode: str
    auth_url: str
    qr_data_url: str
    expires_at: float
    status_time: int = 0
    status_sign: str = ""
    status: str = "pending"
    error: str = ""
    task: asyncio.Task | None = field(default=None, repr=False)


class Cloud115:
    def __init__(self, db: Database, storage: Any | None = None):
        self.db = db
        self.storage = storage
        self._api_lock = asyncio.Lock()
        self._last_request = 0.0
        self._client: httpx.AsyncClient | None = None
        self._callback_lock = asyncio.Lock()
        self._device_lock = asyncio.Lock()
        self.device: DeviceFlow | None = None

    async def client(self, timeout: float = 30) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            async with self._api_lock:
                if self._client is None or self._client.is_closed:
                    self._client = httpx.AsyncClient(
                        timeout=timeout,
                        follow_redirects=False,
                        headers={"User-Agent": USER_AGENT},
                        trust_env=True,
                    )
        return self._client

    async def close(self) -> None:
        await self.cancel_device()
        client, self._client = self._client, None
        if client is not None and not client.is_closed:
            await client.aclose()

    async def _throttle(self, interval: float) -> None:
        async with self._api_lock:
            delay = self._last_request + interval - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            self._last_request = time.monotonic()

    @staticmethod
    def _payload_failed(payload: dict[str, Any]) -> bool:
        code = payload.get("code", 0)
        state = payload.get("state", 1)
        if code not in (0, "0", None):
            return True
        return state in (False, 0, "0", "false", "False")

    async def _post_auth(self, path: str, data: dict[str, Any]) -> dict[str, Any]:
        await self._throttle(self.db.get_config()["limits"]["api_interval_seconds"])
        client = await self.client()
        response = await client.post(PASSPORT_BASE + path, data=data)
        try:
            payload = response.json()
        except ValueError as exc:
            raise CloudError(f"授权服务返回异常（HTTP {response.status_code}）") from exc
        if response.status_code >= 400 or self._payload_failed(payload):
            raise CloudError(str(payload.get("message") or payload.get("msg") or payload.get("error") or f"授权失败（{payload.get('code')}）"))
        return payload

    async def start_device(self, client_id: str, poll_interval: float) -> dict[str, Any]:
        async with self._device_lock:
            if self.device and self.device.status in {"pending", "scanned"} and time.time() < self.device.expires_at:
                return self.device_status()
            await self.cancel_device()
            verifier = random.randbytes(64).hex()
            challenge = base64.b64encode(hashlib.sha256(verifier.encode()).digest()).decode()
            payload = await self._post_auth(
                "/open/authDeviceCode",
                {"client_id": client_id, "code_challenge": challenge, "code_challenge_method": "sha256"},
            )
            data = payload.get("data") or payload
            uid, qrcode_content = data.get("uid"), data.get("qrcode")
            if not uid or not qrcode_content:
                raise CloudError("设备码响应缺少 uid 或二维码")
            auth_url = qrcode_content if str(qrcode_content).startswith("http") else "https://115.com/?auth=" + str(qrcode_content)
            stream = io.BytesIO()
            qrcode.make(auth_url).save(stream, format="PNG")
            encoded = base64.b64encode(stream.getvalue()).decode()
            self.device = DeviceFlow(
                client_id=client_id, uid=str(uid), verifier=verifier, qrcode=str(qrcode_content),
                auth_url=auth_url, qr_data_url="data:image/png;base64," + encoded,
                expires_at=time.time() + 180,
                status_time=int(data.get("time") or time.time() * 1000),
                status_sign=str(data.get("sign") or ""),
            )
            self.device.task = asyncio.create_task(self._poll_device(poll_interval))
            self.db.log("INFO", f"已创建 AppID {client_id} 的设备授权，等待扫码")
            return self.device_status()

    def device_status(self) -> dict[str, Any]:
        device = self.device
        if not device:
            return {"status": "idle"}
        return {
            "status": device.status,
            "uid": device.uid,
            "client_id": device.client_id,
            "qr_data_url": device.qr_data_url,
            "auth_url": device.auth_url,
            "expires_at": device.expires_at,
            "error": device.error,
        }

    async def _post_auth_json(self, path: str, data: dict[str, Any]) -> dict[str, Any]:
        await self._throttle(self.db.get_config()["limits"]["api_interval_seconds"])
        client = await self.client()
        response = await client.post(PASSPORT_BASE + path, data=data)
        try:
            payload = response.json()
        except ValueError as exc:
            raise CloudError(f"授权服务返回异常（HTTP {response.status_code}）") from exc
        if response.status_code >= 400 or self._payload_failed(payload):
            raise CloudError(str(payload.get("message") or payload.get("msg") or payload.get("error") or f"授权失败（{payload.get('code')}）"))
        return payload

    async def _poll_device(self, interval: float) -> None:
        device = self.device
        if not device:
            return
        try:
            while self.device is device and device.status in {"pending", "scanned"}:
                if time.time() >= device.expires_at:
                    device.status, device.error = "expired", "二维码已过期，请重新生成"
                    return
                await asyncio.sleep(interval)
                query = urlencode({"uid": device.uid, "time": device.status_time, "sign": device.status_sign})
                try:
                    client = await self.client(timeout=90)
                    response = await client.get(QRCODE_BASE + "/get/status/?" + query)
                    payload = response.json()
                except (httpx.HTTPError, ValueError):
                    continue
                if self._payload_failed(payload):
                    continue
                data = payload.get("data") or {}
                status = int(data.get("status", 0))
                if status == 0:
                    continue
                if status == 1:
                    device.status = "scanned"
                    continue
                if status == -1:
                    device.status, device.error = "expired", "二维码已过期，请重新生成"
                    return
                if status == -2:
                    device.status, device.error = "cancelled", "授权已取消"
                    return
                if status != 2:
                    continue
                device.status = "exchanging"
                token = await self._post_auth_json(
                    "/open/deviceCodeToToken", {"uid": device.uid, "code_verifier": device.verifier}
                )
                result = token.get("data") or token
                access, refresh = result.get("access_token"), result.get("refresh_token")
                if not access or not refresh:
                    device.status, device.error = "error", "授权响应缺少 token"
                    return
                device.status = "authorized"
                asyncio.create_task(self._complete_authorization(device, access, refresh, time.time() + int(result.get("expires_in") or 7200)))
                return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            device.status, device.error = "error", str(exc)
            self.db.log("ERROR", f"设备授权失败：{exc}")

    async def _complete_authorization(self, device: DeviceFlow, access: str, refresh: str, expires_at: float) -> None:
        try:
            if self.storage is None:
                raise CloudError("storage 客户端不可用")
            await self.storage.authorize_from_auth({
                "client_id": device.client_id, "access_token": access,
                "refresh_token": refresh, "expires_at": expires_at, "kicked": False,
            })
            if self.device is device:
                self.db.log("INFO", f"AppID {device.client_id} 授权成功，storage 已接收凭据")
            else:
                self.db.log("INFO", f"AppID {device.client_id} 授权凭据已下发 storage")
        except Exception as exc:
            message = str(exc)
            if self.device is device:
                device.status, device.error = "error", message
            self.db.log("ERROR", f"storage 授权下发失败：{message}")

    async def cancel_device(self) -> None:
        device, self.device = self.device, None
        if device and device.task:
            device.task.cancel()
            try:
                await device.task
            except asyncio.CancelledError:
                pass

    async def auth_status(self) -> dict[str, Any]:
        metadata = self.db.get_auth() or {}
        base = {
            "client_id": metadata.get("client_id", ""),
            "expires_at": metadata.get("expires_at", 0),
            "kicked": bool(metadata.get("kicked")),
            "token_custodian": "storage",
            "device": self.device_status(),
        }
        try:
            account = await self.storage.account() if self.storage is not None else None
        except RateLimited as exc:
            return {
                **base, "authorized": None, "storage_status": "throttled",
                "detail": str(exc) or "115 请求触发限流",
                "detail_category": "rate_limited",
            }
        except AuthRequired as exc:
            return {
                **base, "authorized": False, "storage_status": "auth_expired",
                "detail": str(exc) or "115 授权已失效，请重新扫码",
                "detail_category": "auth_required",
            }
        except CloudError:
            return {
                **base, "authorized": None, "storage_status": "unavailable",
                "detail": "storage 暂时不可达，无法确认账号状态",
                "detail_category": "storage_unavailable",
            }
        if account is None:
            return {
                **base, "authorized": None, "storage_status": "unavailable",
                "detail": "storage 客户端不可用，无法确认账号状态",
                "detail_category": "storage_unavailable",
            }
        return {
            **base,
            "authorized": bool(account.get("configured") and account.get("connected")),
            "storage_status": account.get("status"),
            "detail": "storage 中的 115 账号已连接" if account.get("connected") else "storage 中的 115 账号未授权或不可用",
            "detail_category": "connected" if account.get("connected") else "account_unavailable",
        }

    async def import_token(self, access_token: str, refresh_token: str, client_id: str) -> None:
        if not refresh_token.strip():
            raise ValueError("Refresh Token 不能为空")
        if not access_token.strip():
            raise ValueError("Access Token 不能为空")
        if self.storage is None:
            raise CloudError("storage 客户端不可用")
        await self.storage.authorize_from_auth({
            "client_id": client_id,
            "access_token": access_token.strip(),
            "refresh_token": refresh_token.strip(),
            "expires_at": 0,
            "kicked": False,
        })
        self.db.log("INFO", f"已导入 AppID {client_id} 的 token，storage 已接收")
