from __future__ import annotations

import asyncio
import os
import time
from typing import Any
from urllib.parse import quote

import httpx

from . import __version__
from .access_budget import AccessBudget, BudgetExceeded
from .cloud115 import AuthRequired, CloudError, RateLimited
from .db import Database, now

DEFAULT_STORAGE_URL = "http://sync115-storage:8080"
USER_AGENT = f"Sync115/{__version__}"


class StorageAuthError(CloudError):
    pass


def normalize_target_path(value: str) -> str:
    value = str(value or "").strip().replace("\\", "/")
    if value in {"", "/"}:
        return "/"
    parts = [part for part in value.split("/") if part not in {"", "."}]
    if any(part == ".." for part in parts):
        raise ValueError("目标目录不能包含 .. 路径")
    return "/" + "/".join(parts)


def join_target_path(target_path: str, rel_path: str) -> str:
    target = normalize_target_path(target_path)
    parts = [part for part in str(rel_path).replace("\\", "/").split("/") if part not in {"", "."}]
    if any(part == ".." for part in parts):
        raise ValueError("文件路径不能包含 ..")
    return (target.rstrip("/") + "/" + "/".join(parts)).rstrip("/") or "/"


class StorageClient:
    def __init__(self, db: Database, budget: AccessBudget | None = None):
        self.db = db
        self.budget = budget or AccessBudget(db)
        self._client: httpx.AsyncClient | None = None
        self._client_lock = asyncio.Lock()
        self._disk_lock = asyncio.Lock()
        self._disk: dict[str, int] | None = None
        self._disk_updated = 0.0
        self._disk_ttl = 60.0
        self._info: dict[str, Any] | None = None
        self._info_updated = 0.0
        self._snapshot_cache: dict[tuple[str, int], tuple[float, dict[str, Any]]] = {}
        self._snapshot_lock = asyncio.Lock()

    async def client(self, timeout: float = 30) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            async with self._client_lock:
                if self._client is None or self._client.is_closed:
                    self._client = httpx.AsyncClient(
                        timeout=timeout,
                        follow_redirects=False,
                        headers={"User-Agent": USER_AGENT},
                        trust_env=False,
                    )
        return self._client

    async def close(self) -> None:
        client, self._client = self._client, None
        if client is not None and not client.is_closed:
            await client.aclose()

    @staticmethod
    def _detail(payload: Any, status_code: int) -> str:
        if isinstance(payload, dict):
            detail = payload.get("detail") or payload.get("error") or payload.get("message")
            if isinstance(detail, dict):
                detail = detail.get("message") or detail.get("error") or str(detail)
            if detail:
                return str(detail)
        return f"storage 服务返回异常（HTTP {status_code}）"

    def sanitize(self, value: Any, extra_secrets: tuple[str, ...] = ()) -> str:
        text = str(value or "")
        secrets = [os.environ.get("SYNC115_INTERNAL_TOKEN", ""), *extra_secrets]
        auth = self.db.get_auth()
        if auth:
            secrets.extend([str(auth.get("access_token") or ""), str(auth.get("refresh_token") or "")])
        for secret in secrets:
            if secret:
                text = text.replace(secret, "[已隐藏]")
        return text[:1000]

    async def _request(
        self,
        method: str,
        path: str,
        *,
        allow_empty: bool = False,
        required: tuple[str, ...] = (),
        record: bool = True,
        redact: tuple[str, ...] = (),
        **kwargs: Any,
    ) -> dict[str, Any]:
        config = self.db.get_config()
        token = os.environ.get("SYNC115_INTERNAL_TOKEN", "")
        if not token:
            raise CloudError("SYNC115_INTERNAL_TOKEN 未配置")
        client = await self.client(config["limits"]["request_timeout_seconds"])
        operation = path.split("?", 1)[0]
        reservation_id = None
        if record:
            reservation_id = self.budget.reserve_request(operation)
        started = time.monotonic()
        status_code: int | None = None
        api_code: str | None = None
        message = ""
        content_type = ""
        protocol_error = False
        try:
            response = await client.request(
                method, self.base_url + path, headers={"X-Internal-Token": token}, **kwargs,
            )
            status_code = response.status_code
            content_type = response.headers.get("content-type", "")
            if allow_empty and (response.status_code == 204 or not response.content.strip()):
                payload: Any = {}
            else:
                try:
                    payload = response.json()
                except ValueError:
                    payload = {}
                    protocol_error = True
                    message = self.sanitize(response.text[:1000], redact)
        except httpx.HTTPError as exc:
            message = self.sanitize(f"无法连接 storage 服务：{type(exc).__name__}", redact)
            if reservation_id:
                self.budget.settle_reservation(reservation_id, status_code=None, message=message)
                self.db.log("INFO", f"storage {operation}：other_error，耗时 {time.monotonic() - started:.3f}s")
            raise CloudError(message) from exc
        if isinstance(payload, dict):
            api_code = payload.get("code", payload.get("state"))
            if status_code >= 400:
                message = self.sanitize(self._detail(payload, status_code), redact)
            else:
                message = self.sanitize(str(payload.get("message") or payload.get("detail") or ""), redact)
            missing = [key for key in required if key not in payload]
            if missing:
                protocol_error = True
                message = self.sanitize("storage 响应缺少字段：" + ", ".join(missing), redact)
        else:
            protocol_error = True
            message = "storage 返回非 JSON 对象"
        if reservation_id:
            self.budget.settle_reservation(
                reservation_id,
                status_code=None if protocol_error and (status_code or 0) < 400 else status_code,
                api_code=api_code,
                message=message,
                content_type=content_type,
            )
            self.db.log("INFO", f"storage {operation}：完成，耗时 {time.monotonic() - started:.3f}s")
        if status_code == 401:
            if any(keyword in message for keyword in ("X-Internal-Token", "SYNC115_INTERNAL_TOKEN", "内部通信认证失败")):
                raise StorageAuthError(message or "storage 内部通信认证失败，请检查 SYNC115_INTERNAL_TOKEN")
            raise AuthRequired(message or "115 授权已失效，请重新扫码授权")
        if status_code == 429:
            raise RateLimited(message or "storage 返回 HTTP 429")
        if status_code >= 400:
            if any(keyword in message for keyword in ("频繁", "频率", "限流", "访问上限", "too many", "frequent")):
                raise RateLimited(message)
            raise CloudError(message)
        if isinstance(payload, dict) and str(api_code or "0").strip().lower() not in {"0", "1", "true", "none"}:
            message = self.sanitize(self._detail(payload, status_code), redact)
            if str(api_code) in {"40140109", "40140110", "40140116"}:
                raise AuthRequired(message or "115 授权已失效，请重新扫码授权")
            if str(api_code) in {"406", "770004"}:
                raise RateLimited(message)
            raise CloudError(message or f"storage 返回错误（{api_code}）")
        if protocol_error:
            raise CloudError(message or "storage 响应格式异常")
        return payload

    async def scan(
        self,
        exclude_extensions: list[str],
        exclude_dir_keywords: list[str],
        source_subdir: str = "/",
        include_extensions: list[str] | None = None,
        incremental: bool = False,
        progress_id: str = "",
    ) -> dict[str, Any]:
        payload = await self._request(
            "POST", "/v1/scan",
            json={
                "exclude_extensions": exclude_extensions,
                "exclude_dir_keywords": exclude_dir_keywords,
                "include_extensions": include_extensions or [],
                "source_subdir": source_subdir,
                "incremental": bool(incremental),
                "progress_id": str(progress_id),
            },
            timeout=max(self.db.get_config()["limits"]["request_timeout_seconds"], 300),
            required=("files", "disk"),
            record=False,
        )
        await self._remember_disk(payload.get("disk"))
        return payload

    async def local_browse(self, path: str = "/") -> dict[str, Any]:
        return await self._request("GET", "/v1/local-browse", params={"path": path}, record=False)

    async def watch(self, *, after_version: int = 0, timeout: int = 25) -> dict[str, Any]:
        return await self._request(
            "GET", "/v1/watch",
            params={"after_version": max(0, int(after_version)), "timeout": max(1, min(60, int(timeout)))},
            timeout=max(self.db.get_config()["limits"]["request_timeout_seconds"], timeout + 10),
            required=("version", "paths", "full_required", "watcher_ready"),
            record=False,
        )

    async def account(self) -> dict[str, Any]:
        return await self._request(
            "GET", "/v1/account",
            required=("configured", "connected", "status", "detail", "account"),
        )

    async def storage_info(self, *, refresh: bool = False, record: bool = False) -> dict[str, Any]:
        async with self._disk_lock:
            if not refresh and self._info is not None and time.monotonic() - self._info_updated < self._disk_ttl:
                return self._info
        payload = await self._request(
            "GET", "/v1/storage", record=record,
            required=("source_root", "root_exists", "disk", "connector_version", "rclone_version"),
        )
        disk = payload.get("disk")
        if payload.get("connector_ready") is False or payload.get("rclone_ready") is False:
            raise CloudError("storage 已启动，但 115 连接器或 rclone 尚未就绪")
        async with self._disk_lock:
            if isinstance(disk, dict) and all(isinstance(disk.get(key), int) for key in ("total", "used", "free")):
                self._disk = {key: disk[key] for key in ("total", "used", "free")}
                self._disk_updated = time.monotonic()
            self._info = payload
            self._info_updated = time.monotonic()
        return payload

    async def _remember_disk(self, disk: Any) -> None:
        if not isinstance(disk, dict) or not all(isinstance(disk.get(key), int) for key in ("total", "used", "free")):
            return
        async with self._disk_lock:
            self._disk = {key: disk[key] for key in ("total", "used", "free")}
            self._disk_updated = time.monotonic()

    @property
    def disk(self) -> dict[str, int] | None:
        if self._disk is None or time.monotonic() - self._disk_updated >= self._disk_ttl:
            return None
        return dict(self._disk)

    async def authorize_from_auth(self, auth: dict[str, Any]) -> dict[str, Any]:
        payload = await self._request(
            "POST", "/v1/authorization", json=self._auth_payload(auth),
            record=False, redact=(str(auth.get("access_token") or ""), str(auth.get("refresh_token") or "")),
        )
        await self.confirm_auth(auth)
        return payload

    async def restore_authorization(self) -> bool:
        auth = self.db.get_auth()
        if not auth or not auth.get("refresh_token") or not auth.get("access_token"):
            return False
        await self.authorize_from_auth(auth)
        self.db.log("INFO", "旧版本地凭据已成功迁移到 storage，本地 token 已清空")
        return True

    async def authorize(self, access_token: str, refresh_token: str, client_id: str) -> None:
        await self.authorize_from_auth({
            "client_id": str(client_id).strip(),
            "access_token": str(access_token).strip(),
            "refresh_token": str(refresh_token).strip(),
            "expires_at": 0,
            "kicked": False,
        })

    def _auth_payload(self, auth: dict[str, Any]) -> dict[str, Any]:
        config = self.db.get_config()
        return {
            "access_token": auth["access_token"],
            "refresh_token": auth["refresh_token"],
            "client_id": auth["client_id"],
            "limit_rate": config["limits"]["api_interval_seconds"],
            "page_size": config["storage"]["cloud_page_size"],
        }

    async def confirm_auth(self, auth: dict[str, Any]) -> None:
        with self.db.transaction() as conn:
            conn.execute(
                "INSERT INTO auth(id,client_id,access_token,refresh_token,expires_at,kicked,updated_at) "
                "VALUES(1,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET "
                "client_id=excluded.client_id,access_token='',refresh_token='',"
                "expires_at=excluded.expires_at,kicked=excluded.kicked,updated_at=excluded.updated_at",
                (
                    auth["client_id"], "", "", float(auth.get("expires_at") or 0),
                    int(auth.get("kicked", False)), now(),
                ),
            )

    async def logout(self) -> None:
        try:
            await self._request("DELETE", "/v1/authorization", allow_empty=True, record=False)
        finally:
            self.db.clear_auth()

    async def browse(self, path: str = "/") -> dict[str, Any]:
        path = str(path or "/").replace("\\", "/")
        if not path.startswith("/"):
            path = "/" + path
        return await self._request("GET", "/v1/browse", params={"path": path})

    def invalidate_snapshot(self) -> None:
        self._snapshot_cache.clear()

    async def snapshot(
        self, target_path: str = "/", *, max_directories: int = 10000, use_cache: bool = True, progress_id: str = "",
    ) -> dict[str, Any]:
        key = (normalize_target_path(target_path), int(max_directories))
        ttl = float(self.db.get_config()["storage"].get("snapshot_ttl_seconds", 300) or 0)
        if use_cache and ttl > 0:
            async with self._snapshot_lock:
                cached = self._snapshot_cache.get(key)
                if cached and time.monotonic() - cached[0] < ttl:
                    return cached[1]
        params: dict[str, Any] = {"path": key[0], "max_directories": key[1]}
        if progress_id:
            params["progress_id"] = progress_id
        result = await self._request(
            "GET", "/v1/cloud-list",
            params=params,
            timeout=max(self.db.get_config()["limits"]["request_timeout_seconds"], 1800),
        )
        if ttl > 0:
            async with self._snapshot_lock:
                self._snapshot_cache[key] = (time.monotonic(), result)
        return result

    async def snapshot_progress(self, progress_id: str) -> dict[str, Any]:
        return await self._request("GET", "/v1/cloud-progress", params={"id": progress_id}, record=False, timeout=5)

    async def rename_file(self, file_id: str, target_path: str) -> dict[str, Any]:
        try:
            return await self._request("POST", "/v1/files/rename", json={"file_id": str(file_id), "target_path": normalize_target_path(target_path)})
        finally:
            self.invalidate_snapshot()

    async def move_file(self, file_id: str, target_path: str) -> dict[str, Any]:
        try:
            return await self._request("POST", "/v1/files/move", json={"file_id": str(file_id), "target_path": normalize_target_path(target_path)})
        finally:
            self.invalidate_snapshot()

    async def ensure_directories(self, paths: list[str]) -> None:
        if paths:
            await self._request("POST", "/v1/directories", json={"paths": [normalize_target_path(path) for path in paths]})

    async def rename_folder(self, path: str, new_name: str) -> dict[str, Any]:
        try:
            return await self._request(
                "POST", "/v1/folders/rename",
                json={"path": normalize_target_path(path), "new_name": new_name},
                required=("path", "name", "changed"),
            )
        finally:
            self.invalidate_snapshot()

    async def delete_empty_folder(self, path: str) -> dict[str, Any]:
        try:
            return await self._request(
                "POST", "/v1/folders/delete",
                json={"path": normalize_target_path(path)},
                required=("path", "deleted"),
            )
        finally:
            self.invalidate_snapshot()

    async def upload(self, rel_path: str, target_path: str, *, stage: bool = False, part_size_mb: int = 20, source_subdir: str = "/") -> str:
        payload = await self._request(
            "POST", "/v1/upload",
            json={
                "rel_path": rel_path,
                "target_path": target_path,
                "stage": bool(stage),
                "part_size_mb": int(part_size_mb),
                "source_subdir": source_subdir,
            },
        )
        job_id = str(payload.get("job_id") or "")
        if not job_id:
            raise CloudError("storage 上传响应缺少 job_id")
        return job_id

    async def job_status(self, job_id: str) -> dict[str, Any]:
        return await self._request("GET", "/v1/jobs/" + quote(job_id, safe=""), record=False)

    async def cancel_upload(self, job_id: str) -> None:
        await self._request("POST", "/v1/jobs/" + quote(job_id, safe="") + "/cancel", allow_empty=True, record=False)

    async def hash_file(self, rel_path: str) -> dict[str, Any]:
        return await self._request(
            "GET", "/v1/hash", params={"rel_path": rel_path}, record=False,
            required=("sha1", "size", "rel_path"),
        )

    async def delete_paths(self, paths: list[str]) -> int:
        if not paths:
            return 0
        payload = await self._request("POST", "/v1/delete", json={"paths": [normalize_target_path(path) for path in paths]})
        return int(payload.get("deleted") or 0)

    async def download_link(self, path: str) -> dict[str, Any]:
        return await self._request("GET", "/v1/link", params={"path": normalize_target_path(path)}, required=("url",))

    async def update_settings(self, limit_rate: float, page_size: int, source_subdir: str = "/") -> None:
        try:
            await self._request(
                "POST", "/v1/settings",
                json={"limit_rate": float(limit_rate), "page_size": int(page_size), "source_subdir": source_subdir},
                record=False,
            )
        except CloudError as exc:
            self.db.log("WARNING", f"同步 storage 限速配置失败：{self.sanitize(exc)}")

    @property
    def base_url(self) -> str:
        return os.environ.get("SYNC115_STORAGE_URL", DEFAULT_STORAGE_URL).rstrip("/")
