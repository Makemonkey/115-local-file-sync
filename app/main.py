from __future__ import annotations

import hashlib
import hmac
import os
import platform
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path, PurePosixPath
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from . import ai_assistant, notify, __version__
from .access_budget import AccessBudget, BudgetExceeded
from .cloud115 import Cloud115, CloudError
from .config import AppConfig
from .db import Database
from .health import AccountMonitor
from .storage import StorageClient, join_target_path, normalize_target_path
from .sync import SyncService

VERSION = __version__
db = Database()
budget = AccessBudget(db)
storage = StorageClient(db, budget)
cloud = Cloud115(db, storage)
monitor = AccountMonitor(db, cloud, budget)
sync = SyncService(db, cloud, monitor)
_browse_paths: dict[str, str] = {"0": "/"}


def _browse_id(path: str) -> str:
    path = normalize_target_path(path)
    for key, value in _browse_paths.items():
        if value == path:
            return key
    value = str(int(hashlib.sha256(path.encode()).hexdigest()[:19], 16) or 1)
    while value in _browse_paths and _browse_paths[value] != path:
        value = str((int(value) % (10**19 - 1)) + 1)
    if len(_browse_paths) >= 2000:
        for key in list(_browse_paths)[1:1001]:
            _browse_paths.pop(key, None)
    _browse_paths[value] = path
    return value


@asynccontextmanager
async def lifespan(app: FastAPI):
    os.chmod(db.path, 0o600)
    db.log("INFO", f"115 本地文件同步器 v{VERSION} 启动")
    await monitor.start()
    db.log("INFO", "启动流程：账号监控已启动")
    try:
        await storage.restore_authorization()
    except CloudError:
        db.log("WARNING", "storage 暂时不可达，旧版本地凭据已保留，将在账号检测时重试迁移")
    db.log("INFO", "启动流程：本地凭据检查完成")
    try:
        config = db.get_config()
        await storage.update_settings(config["limits"]["api_interval_seconds"], config["storage"]["cloud_page_size"], config["storage"]["local_root"])
    except CloudError:
        pass
    db.log("INFO", "启动流程：storage 设置已同步")
    await sync.start()
    db.log("INFO", "启动流程：同步任务已启动")
    try:
        yield
    finally:
        await sync.close()
        await monitor.close()
        await cloud.close()
        await storage.close()
        await notify.close()
        await ai_assistant.close()


app = FastAPI(title="115 本地文件同步器", version=VERSION, lifespan=lifespan, docs_url=None, redoc_url=None)


@app.middleware("http")
async def security_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; "
        "script-src 'self' 'unsafe-inline'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
    )
    return response


def require_admin(x_admin_token: str | None = Header(default=None)) -> None:
    expected = db.get_config()["server"]["web_password"]
    if expected and not hmac.compare_digest(x_admin_token or "", expected):
        raise HTTPException(status_code=401, detail="网页密码错误，请重新输入")


def body_dict(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise HTTPException(status_code=422, detail="请求体必须是 JSON 对象")
    return value


@app.exception_handler(ValueError)
async def value_error_handler(request: Request, exc: ValueError):
    return JSONResponse(status_code=422, content={"detail": str(exc)})


@app.exception_handler(BudgetExceeded)
async def budget_exceeded_handler(request: Request, exc: BudgetExceeded):
    retry_after = max(1, int(exc.wait_seconds))
    return JSONResponse(
        status_code=429,
        content={"detail": str(exc), "retry_after": retry_after},
        headers={"Retry-After": str(retry_after)},
    )


@app.get("/api/health")
async def health():
    return {"ok": True, "version": VERSION, "time": time.time()}


def public_config(config: dict[str, Any]) -> dict[str, Any]:
    result = AppConfig.from_dict(config).to_dict()
    if result["ai"]["api_key"]:
        result["ai"]["api_key"] = "********"
    return result


@app.get("/api/config", dependencies=[Depends(require_admin)])
async def get_config():
    return public_config(db.get_config())


@app.put("/api/config", dependencies=[Depends(require_admin)])
async def put_config(request: Request):
    incoming = body_dict(await request.json())
    previous = db.get_config()
    if incoming.get("ai", {}).get("api_key") == "********":
        incoming["ai"]["api_key"] = previous["ai"]["api_key"]
    config = db.save_config(incoming)
    if any(previous[section] != config[section] for section in ("filters", "policies", "storage")):
        sync.request_compare(full=True)
    await storage.update_settings(config["limits"]["api_interval_seconds"], config["storage"]["cloud_page_size"], config["storage"]["local_root"])
    db.log("INFO", "配置已保存到持久化目录")
    return {"ok": True, "config": public_config(config)}


@app.post("/api/config/reset", dependencies=[Depends(require_admin)])
async def reset_config():
    config = db.save_config(AppConfig().to_dict())
    sync.request_compare(full=True)
    await storage.update_settings(config["limits"]["api_interval_seconds"], config["storage"]["cloud_page_size"], config["storage"]["local_root"])
    db.log("WARNING", "配置已恢复默认值")
    return {"ok": True, "config": public_config(config)}


@app.get("/api/config/backup", dependencies=[Depends(require_admin)])
async def config_backup():
    config = db.get_config()
    db.log("INFO", "已导出配置备份")
    return {"ok": True, "version": VERSION, "exported_at": time.time(), "config": config}


@app.post("/api/config/import", dependencies=[Depends(require_admin)])
async def config_import(request: Request):
    payload = body_dict(await request.json())
    incoming = payload.get("config") if isinstance(payload.get("config"), dict) else payload
    config = db.save_config(incoming)
    sync.request_compare(full=True)
    await storage.update_settings(config["limits"]["api_interval_seconds"], config["storage"]["cloud_page_size"], config["storage"]["local_root"])
    db.log("WARNING", "已从配置备份恢复配置")
    return {"ok": True, "config": public_config(config)}


@app.get("/api/account/health", dependencies=[Depends(require_admin)])
async def account_health():
    return monitor.snapshot()


@app.get("/api/account/budget", dependencies=[Depends(require_admin)])
async def account_budget():
    return budget.snapshot(db.get_config())


@app.post("/api/account/check", dependencies=[Depends(require_admin)])
async def account_check():
    return await monitor.probe_account()


@app.get("/api/system/status", dependencies=[Depends(require_admin)])
async def system_status():
    app_storage = monitor.snapshot()
    storage_info = None
    storage_error = ""
    try:
        storage_info = await storage.storage_info(refresh=True, record=False)
    except Exception as exc:
        storage_error = storage.sanitize(f"storage 服务不可达：{exc}")
    storage_state = app_storage.get("status")
    storage_healthy = storage_info is not None
    return {
        "ok": True,
        "version": VERSION,
        "time": time.time(),
        "architecture": {
            "mode": "dual-container",
            "app_role": "Web/API、扫码授权、同步任务、调度、访问预算、AI；不挂载 /source，不保存 refresh token",
            "storage_role": "独占 115 凭据，负责 /source 扫描、115 浏览/列目录/上传/秒传/断点续传、下载链接、rclone 本地暂存",
            "token_custodian": "storage",
            "app_egress": "App 需要外网访问以调用 LLM、115 扫码和 TCP 网络检查；storage 通过独立 egress 网络访问 115",
            "data_flow": "App --HTTP X-Internal-Token--> storage；App --进程内 analyze--> AI",
        },
        "containers": {
            "app": {
                "role": "app",
                "healthy": True,
                "version": VERSION,
                "port": 8080,
                "architecture": platform.machine() or "unknown",
                "account_status": app_storage.get("status"),
            },
            "storage": {
                "role": "storage",
                "healthy": bool(storage_healthy),
                "url": storage.base_url,
                "version": (storage_info or {}).get("connector_version") or (storage_info or {}).get("rclone_version"),
                "connector_version": (storage_info or {}).get("connector_version"),
                "rclone_version": (storage_info or {}).get("rclone_version"),
                "architecture": "自研 115 连接器 + rclone（由 storage 镜像提供）",
                "account_status": app_storage.get("status"),
                "detail": storage_error or ("storage 服务可达" if storage_healthy else "storage 服务状态未知"),
                "source_root": (storage_info or {}).get("source_root"),
                "root_exists": (storage_info or {}).get("root_exists"),
                "disk": (storage_info or {}).get("disk") or storage.disk,
            },
        },
    }


def error_category(value: Any) -> str:
    text = str(value or "").lower()
    if not text:
        return "none"
    if "频繁" in text or "限流" in text or "429" in text or "frequency" in text:
        return "rate_limited"
    if "授权" in text or "登录" in text or "失效" in text or "expired" in text or "unauthorized" in text:
        return "auth_required"
    if "storage" in text or "internal_token" in text or "connect" in text:
        return "storage_unavailable"
    if "超时" in text or "timeout" in text:
        return "timeout"
    if "磁盘" in text or "空间" in text or "space" in text:
        return "disk_space"
    if "冲突" in text or "同名" in text or "conflict" in text or "已跳过" in text:
        return "conflict"
    if "停止" in text or "暂停" in text or "cancel" in text or "paused" in text:
        return "cancelled"
    if "重试" in text or "retry" in text or "上传" in text or "upload" in text:
        return "upload_failed"
    return "other"


def ai_context() -> dict[str, Any]:
    config = db.get_config()
    stats = sync.stats()
    context = {
        "stats": {
            "running": stats["running"], "paused": stats["paused"],
            "total_files": stats["total_files"], "pending": stats["pending"],
            "uploading": stats["uploading"], "done": stats["done"],
            "failed": stats["failed"], "conflict": stats["conflict"],
            "uploaded_today": stats["uploaded_today"],
        },
        "account": {
            "status": monitor.state.get("status"),
            "network_ok": monitor.state.get("network_ok"),
            "network_failures": monitor.state.get("network_failures"),
            "cooldown_remaining": monitor.cooldown_remaining(),
        },
        "config": {
            "limits": config["limits"],
            "schedule": config["schedule"],
            "filters": {
                "exclude_extensions_count": len(config["filters"]["exclude_extensions"]),
                "exclude_dir_keywords_count": len(config["filters"]["exclude_dir_keywords"]),
                "include_extensions_count": len(config["filters"]["include_extensions"]),
                "include_paths_count": len(config["filters"]["include_paths"]),
                "min_file_size_mb": config["filters"]["min_file_size_mb"],
                "max_file_size_mb": config["filters"]["max_file_size_mb"],
                "min_age_minutes": config["filters"]["min_age_minutes"],
            },
            "policies": config["policies"],
            "advanced": {
                "dry_run": config["advanced"]["dry_run"],
                "log_level": config["advanced"]["log_level"],
                "stage_before_upload": config["advanced"]["stage_before_upload"],
            },
            "notify": {
                "enabled": config["notify"]["enabled"],
                "webhook_configured": bool(config["notify"]["webhook_url"]),
            },
            "health": config["health"],
        },
        "jobs": [
            {
                "id": job["id"],
                "size": job["size"],
                "state": job["state"],
                "attempts": job["attempts"],
                "error_category": error_category(job["last_error"]),
            }
            for job in db.jobs() if job["state"] in {"failed", "conflict", "pending", "uploading"}
        ][:50],
    }
    if config["ai"]["share_logs"]:
        context["logs"] = [
            {"level": row["level"], "category": error_category(row["message"]), "time": row["time"]}
            for row in db.logs(config["ai"]["max_log_lines"])
        ]
    return context


@app.get("/api/ai/status", dependencies=[Depends(require_admin)])
async def ai_status():
    config = db.get_config()["ai"]
    return {
        "available": True,
        "mode": "in_process",
        "service": {"ok": True, "mode": "in_process", "version": VERSION},
        "configured": bool(config["enabled"] and config["api_key"] and config["base_url"] and config["model"]),
    }


@app.post("/api/ai/chat", dependencies=[Depends(require_admin)])
async def ai_chat(request: Request):
    payload = body_dict(await request.json())
    message = str(payload.get("message") or "").strip()
    if not message or len(message) > 4000:
        raise ValueError("问题不能为空且不能超过 4000 字")
    config = db.get_config()["ai"]
    try:
        return await ai_assistant.analyze({"message": message, "context": ai_context(), "ai": config})
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception:
        db.log("ERROR", "AI 进程内分析失败")
        raise HTTPException(status_code=503, detail="AI 进程内分析失败，请稍后重试") from exc


@app.get("/api/auth/status", dependencies=[Depends(require_admin)])
async def auth_status():
    try:
        return await cloud.auth_status()
    except CloudError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@app.get("/api/auth/device/status", dependencies=[Depends(require_admin)])
async def auth_device_status():
    return {"device": cloud.device_status()}


@app.post("/api/auth/device", dependencies=[Depends(require_admin)])
async def auth_device(request: Request):
    payload = body_dict(await request.json())
    client_id = str(payload.get("client_id") or db.get_config()["auth"]["client_id_pool"][0]).strip()
    if not re.fullmatch(r"\d{1,20}", client_id):
        raise HTTPException(status_code=422, detail="AppID 必须为数字")
    interval = db.get_config()["auth"]["poll_interval_seconds"]
    try:
        return {"ok": True, "device": await cloud.start_device(client_id, interval)}
    except CloudError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/auth/cancel", dependencies=[Depends(require_admin)])
async def auth_cancel():
    await cloud.cancel_device()
    return {"ok": True}


@app.post("/api/auth/logout", dependencies=[Depends(require_admin)])
async def auth_logout():
    await cloud.cancel_device()
    try:
        await storage.logout()
    except Exception as exc:
        detail = storage.sanitize(f"storage 删除授权失败，但 App 本地授权元数据已清除：{exc}")
        db.log("WARNING", detail)
        return {"ok": True, "storage_deleted": False, "detail": detail}
    db.log("WARNING", "已删除 storage 中的 115 授权，并清除 App 本地授权元数据")
    return {"ok": True, "storage_deleted": True}


@app.post("/api/auth/import", dependencies=[Depends(require_admin)])
async def auth_import(request: Request):
    payload = body_dict(await request.json())
    client_id = str(payload.get("client_id") or "").strip()
    if not re.fullmatch(r"\d{1,20}", client_id):
        raise HTTPException(status_code=422, detail="请填写有效的 AppID")
    try:
        await cloud.import_token(
            str(payload.get("access_token") or ""), str(payload.get("refresh_token") or ""), client_id
        )
    except CloudError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return {"ok": True}


@app.get("/api/stats", dependencies=[Depends(require_admin)])
async def stats():
    return sync.stats()


@app.post("/api/compare/start", dependencies=[Depends(require_admin)])
async def compare_start(request: Request):
    data = body_dict(await request.json())
    result = await sync.request_compare(full=bool(data.get("full", False)))
    return {"ok": True, **result}


@app.get("/api/compare/tasks", dependencies=[Depends(require_admin)])
async def compare_tasks(limit: int = Query(default=50, ge=1, le=500)):
    return {
        "items": db.compare_tasks(limit),
        "running": sync.compare_busy,
        "queued": sync.compare_queued,
        "progress": sync.stats().get("compare", {}).get("last"),
    }


@app.get("/api/compare/result", dependencies=[Depends(require_admin)])
async def compare_result(limit: int = Query(default=10000, ge=1, le=20000)):
    config = db.get_config()
    target_path = normalize_target_path(config["storage"]["target_path"])
    target_cid = str(config["storage"].get("target_cid") or "0")
    counts = db.compare_result_counts()
    directories = db.compare_directory_items(limit)
    directory_counts = db.compare_directory_counts()
    return {
        "task": db.last_compare_task(),
        "items": db.compare_result_items(target_path, target_cid, limit),
        "counts": counts,
        "total": sum(counts.values()),
        "target_path": target_path,
        "directories": directories,
        "directory_counts": directory_counts,
        "directory_total": sum(directory_counts.values()),
    }


@app.post("/api/compare/item/delete", dependencies=[Depends(require_admin)])
async def compare_item_delete(request: Request):
    data = body_dict(await request.json())
    rel_path = str(data.get("rel_path") or "").strip()
    if not rel_path:
        raise HTTPException(status_code=422, detail="缺少文件路径")
    if sync.busy or sync.compare_busy:
        raise HTTPException(status_code=409, detail="请先等待同步或目录比对结束")
    config = db.get_config()
    target_path = normalize_target_path(config["storage"]["target_path"])
    target_cid = str(config["storage"].get("target_cid") or "0")
    try:
        result = db.remove_compare_item(rel_path, target_path, target_cid)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"ok": True, **result}


@app.post("/api/compare/results/clear", dependencies=[Depends(require_admin)])
async def compare_results_clear():
    if sync.busy or sync.compare_busy:
        raise HTTPException(status_code=409, detail="请先等待同步或目录比对结束")
    return {"ok": True, **db.clear_compare_results()}


@app.post("/api/compare/directory/fix", dependencies=[Depends(require_admin)])
async def compare_directory_fix(request: Request):
    data = body_dict(await request.json())
    action = str(data.get("action") or "").strip()
    rel_path = str(data.get("rel_path") or "").strip().strip("/")
    if action not in {"create_cloud", "delete_cloud"}:
        raise HTTPException(status_code=422, detail="未知的一键修改动作")
    if sync.busy or sync.compare_busy:
        raise HTTPException(status_code=409, detail="请先等待同步或目录比对结束")
    config = db.get_config()
    target_path = normalize_target_path(config["storage"]["target_path"])
    rows = db.compare_directory_items()
    if action == "create_cloud":
        targets = [
            row for row in rows
            if row["status"] == "local_only" and (not rel_path or row["rel_path"] == rel_path)
        ]
        if rel_path and not targets:
            raise HTTPException(status_code=404, detail="没有找到该需要补建的云端目录")
        if not targets:
            return {"ok": True, "action": action, "fixed": 0, "removed": 0}
        paths = [join_target_path(target_path, row["rel_path"]) for row in targets]
        try:
            await storage.ensure_directories(paths)
        except CloudError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        storage.invalidate_snapshot()
        removed = db.delete_compare_directories([row["rel_path"] for row in targets])
        db.log("INFO", f"一键补建云端目录 {len(paths)} 个")
        return {"ok": True, "action": action, "fixed": len(paths), "removed": removed}
    targets = [
        row for row in rows
        if row["status"] == "cloud_only" and int(row.get("cloud_files") or 0) == 0
        and int(row.get("cloud_subdirs") or 0) == 0 and (not rel_path or row["rel_path"] == rel_path)
    ]
    if rel_path and not targets:
        if any(row["rel_path"] == rel_path for row in rows):
            raise HTTPException(status_code=409, detail="云端目录不是空的，不能一键删除")
        raise HTTPException(status_code=404, detail="没有找到该云端目录")
    if not targets:
        return {"ok": True, "action": action, "fixed": 0, "removed": 0}
    fixed = 0
    for row in targets:
        try:
            result = await storage.delete_empty_folder(join_target_path(target_path, row["rel_path"]))
        except CloudError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if result.get("deleted"):
            fixed += 1
    removed = db.delete_compare_directories([row["rel_path"] for row in targets])
    db.log("INFO", f"一键删除云端空目录 {fixed} 个")
    return {"ok": True, "action": action, "fixed": fixed, "removed": removed}


@app.post("/api/compare/item/sync", dependencies=[Depends(require_admin)])
async def compare_item_sync(request: Request):
    data = body_dict(await request.json())
    rel_path = str(data.get("rel_path") or "").strip()
    if not rel_path:
        raise HTTPException(status_code=422, detail="缺少文件路径")
    result = await sync.start_single(rel_path)
    if not result.get("ok"):
        raise HTTPException(status_code=409, detail=str(result.get("error") or "无法立即同步"))
    return {"ok": True}


@app.post("/api/sync/start", dependencies=[Depends(require_admin)])
async def sync_start():
    if sync.busy:
        raise HTTPException(status_code=409, detail="已有同步任务正在运行")
    if sync.compare_busy:
        await sync.start_now()
        return {"ok": True, "queued": True}
    config = db.get_config()
    target_path = normalize_target_path(config["storage"]["target_path"])
    if db.pending_job_count(target_path) <= 0:
        raise HTTPException(status_code=409, detail="当前没有待上传任务，请先点击“立即比对”更新同步文件列表")
    await sync.start_now()
    return {"ok": True}


@app.post("/api/sync/pause", dependencies=[Depends(require_admin)])
async def sync_pause():
    await sync.pause()
    return {"ok": True}


@app.post("/api/sync/resume", dependencies=[Depends(require_admin)])
async def sync_resume():
    await sync.resume()
    return {"ok": True}


@app.post("/api/sync/stop", dependencies=[Depends(require_admin)])
async def sync_stop():
    await sync.stop()
    return {"ok": True}


@app.get("/api/jobs", dependencies=[Depends(require_admin)])
async def jobs(limit: int = Query(default=100, ge=1, le=1000)):
    return {"items": db.jobs(limit)}


@app.post("/api/jobs/retry", dependencies=[Depends(require_admin)])
async def retry_jobs():
    if sync.busy or sync.compare_busy:
        raise HTTPException(status_code=409, detail="请先等待同步或目录比对结束")
    return {"ok": True, "count": db.retry_jobs()}


@app.delete("/api/jobs", dependencies=[Depends(require_admin)])
async def clear_jobs(state: str = Query(default="done", pattern="^(done|failed|conflict|all)$")):
    if sync.busy or sync.compare_busy:
        raise HTTPException(status_code=409, detail="请先等待同步或目录比对结束")
    return {"ok": True, "count": db.clear_jobs(state)}


@app.get("/api/logs", dependencies=[Depends(require_admin)])
async def logs(limit: int = Query(default=200, ge=1, le=1000)):
    return {"items": db.logs(limit)}


@app.get("/api/cloud/list", dependencies=[Depends(require_admin)])
async def cloud_list(path: str = Query(default="/"), max_directories: int = Query(default=10000, ge=1, le=1000000)):
    path = normalize_target_path(path)
    try:
        return await storage.snapshot(path, max_directories=max_directories)
    except CloudError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/cloud/browse", dependencies=[Depends(require_admin)])
async def browse(cid: str | None = Query(default=None, pattern=r"^\d{1,20}$"), path: str = Query(default="/")):
    try:
        if cid is not None:
            if cid not in _browse_paths:
                raise HTTPException(status_code=404, detail="目录 CID 无法解析，请从目录列表重新进入")
            path = _browse_paths[cid]
        path = normalize_target_path(path)
        result = await storage.browse(path)
        items = []
        for item in result.get("items") or []:
            if not isinstance(item, dict):
                continue
            adapted = dict(item)
            item_path = normalize_target_path(str(item.get("path") or ""))
            adapted["id"] = _browse_id(item_path)
            adapted["cid"] = str(item.get("fid") or adapted["id"])
            items.append(adapted)
        parts = [part for part in path.split("/") if part]
        breadcrumb = [{"id": "0", "name": "根目录"}]
        for index in range(1, len(parts) + 1):
            current = "/" + "/".join(parts[:index])
            breadcrumb.append({"id": _browse_id(current), "name": parts[index - 1]})
        return {**result, "items": items, "path": path, "current_path": path, "parent": result.get("parent"), "breadcrumb": breadcrumb}
    except (CloudError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/cloud/folder/rename", dependencies=[Depends(require_admin)])
async def cloud_folder_rename(request: Request):
    payload = body_dict(await request.json())
    path = normalize_target_path(str(payload.get("path") or ""))
    new_name = str(payload.get("new_name") or "").strip()
    if path == "/":
        raise HTTPException(status_code=422, detail="不能重命名根目录")
    if not new_name or new_name in {".", ".."} or "/" in new_name or "\\" in new_name or "\x00" in new_name or len(new_name.encode("utf-8")) > 255:
        raise HTTPException(status_code=422, detail="新目录名称无效")
    if sync.busy or sync.compare_busy:
        raise HTTPException(status_code=409, detail="请先等待同步或目录比对结束")
    try:
        result = await storage.rename_folder(path, new_name)
    except CloudError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if result.get("changed"):
        db.log("INFO", f"已重命名云端目录：{path} → {new_name}")
    return {"ok": True, **result}


@app.get("/api/local/browse", dependencies=[Depends(require_admin)])
async def local_browse(path: str = Query(default="/")):
    try:
        return await storage.local_browse(path)
    except (CloudError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


static_dir = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=static_dir), name="static")


@app.get("/")
async def index():
    return FileResponse(static_dir / "index.html")
