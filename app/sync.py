from __future__ import annotations

import asyncio
import re
import time
import unicodedata
from pathlib import PurePosixPath
from typing import Any

from . import ai_assistant, notify
from .access_budget import BudgetExceeded
from .cloud115 import AuthRequired, CloudError, RateLimited
from .db import Database, now
from .health import AccountMonitor
from .storage import join_target_path, normalize_target_path


def normalize_path(value: str) -> str:
    value = unicodedata.normalize("NFC", value).replace("\\", "/")
    return str(PurePosixPath(value))


def _normalized_stem_key(rel_path: str) -> tuple[str, str]:
    name = PurePosixPath(rel_path).name
    stem, dot, ext = name.rpartition(".")
    if not dot:
        stem, ext = name, ""
    value = unicodedata.normalize("NFKC", stem).lower()
    value = re.sub(r"[\(\[（【][^)\]）】]{0,40}(?:19|20)\d{2}[^)\]）】]{0,40}[\)\]）】]", "", value)
    value = re.sub(r"(?:19|20)\d{2}", "", value)
    value = re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "", value)
    return value, ext.lower()


class SyncService:
    def __init__(self, db: Database, cloud: Any, monitor: AccountMonitor):
        self.db, self.cloud, self.monitor = db, cloud, monitor
        self.storage = getattr(cloud, "storage", cloud)
        self.trigger = asyncio.Event()
        self.paused = False
        self.stop_requested = False
        self.busy = False
        self.run_id: int | None = None
        self.worker: asyncio.Task | None = None
        self.active_job_id: int | None = None
        self._active_job: dict[str, Any] | None = None
        self._cancel_tasks: set[asyncio.Task] = set()
        self._watcher_ready = False
        self.compare_trigger = asyncio.Event()
        self.compare_busy = False
        self.compare_queued = False
        self.compare_full = False
        self._reconcile_followup = False
        self._budget_resume = False
        self.compare_task_id: int | None = None
        self.compare_worker: asyncio.Task | None = None
        self._watch_full_required = False
        self._last_full_scan_at = float(self.db.get_meta("last_full_scan_at", 0) or 0)
        self._compare_progress: dict[str, Any] | None = None
        self._next_upload_at = 0.0
        self._manual_upload = False
        self._watch_version = 0
        self._watch_ready = False
        self._pending_changes = False
        storage_config = self.db.get_config()["storage"]
        self._pending_full = not self.db.cloud_baseline_ready(
            normalize_target_path(storage_config["target_path"]), str(storage_config.get("target_cid") or "0"),
        )
        self._debounce_until = 0.0

    async def start(self) -> None:
        if not self.worker or self.worker.done():
            self.worker = asyncio.create_task(self._loop())
        if not self.compare_worker or self.compare_worker.done():
            self.compare_worker = asyncio.create_task(self._compare_loop())

    async def close(self) -> None:
        self.stop_requested = True
        self.trigger.set()
        self.compare_trigger.set()
        for worker in (self.worker, self.compare_worker):
            if worker:
                worker.cancel()
                try:
                    await worker
                except asyncio.CancelledError:
                    pass
        if self._cancel_tasks:
            await asyncio.gather(*self._cancel_tasks, return_exceptions=True)

    async def request_compare(self, *, full: bool = False) -> dict[str, Any]:
        if self.busy or self.compare_busy:
            self.compare_queued = True
        self.compare_full = self.compare_full or full
        self.compare_trigger.set()
        return {"queued": self.compare_queued or self.busy}

    def _cancel_active(self) -> None:
        job = self._active_job
        if job:
            self._active_job = None
            task = asyncio.create_task(self._cancel_job(job))
            self._cancel_tasks.add(task)
            task.add_done_callback(self._cancel_tasks.discard)

    async def _cancel_job(self, job: dict[str, Any]) -> None:
        job_id = str(job.get("rclone_job_id") or "")
        if not job_id:
            return
        try:
            await self.storage.cancel_upload(job_id)
            with self.db.transaction() as conn:
                conn.execute(
                    "UPDATE jobs SET state='pending',progress=0,rclone_job_id='',last_error=?,updated_at=? "
                    "WHERE id=? AND state='uploading'",
                    ("同步已停止，上传已取消", now(), job["id"]),
                )
        except Exception as exc:
            self.db.log("WARNING", f"取消 storage 上传任务失败：{self.storage.sanitize(exc)}")

    async def start_now(self) -> None:
        self.paused = False
        self.stop_requested = False
        self._manual_upload = True
        self.trigger.set()

    async def start_single(self, rel_path: str) -> dict[str, Any]:
        if self.busy:
            return {"ok": False, "error": "已有同步任务正在运行，请稍后再试"}
        if self.compare_busy:
            return {"ok": False, "error": "目录比对进行中，请稍后再试"}
        config = self.db.get_config()
        target_path = normalize_target_path(config["storage"]["target_path"])
        target_cid = str(config["storage"].get("target_cid") or "0")
        job = self.db.get_job(rel_path, target_path, target_cid)
        if not job:
            return {"ok": False, "error": "该文件不在待上传队列中"}
        if job["state"] == "failed":
            self.db.reset_job(job["id"])
        elif job["state"] != "pending":
            return {"ok": False, "error": "该文件当前状态不能立即同步，仅待上传或失败任务支持立即同步"}
        self.busy = True
        self.paused = False
        self.stop_requested = False
        task = asyncio.create_task(self._run_single(rel_path))
        self._cancel_tasks.add(task)
        task.add_done_callback(self._cancel_tasks.discard)
        return {"ok": True}

    async def _run_single(self, rel_path: str) -> None:
        try:
            await self.run_cycle(manual=True, only_rel=rel_path, reserved=True)
        except Exception as exc:
            self.db.log("ERROR", f"立即同步异常：{self.storage.sanitize(exc)}")
            self.busy = False

    async def pause(self) -> None:
        self.paused = True

    async def resume(self) -> None:
        self.paused = False
        self.trigger.set()

    async def stop(self) -> None:
        self.stop_requested = True
        self.trigger.set()
        self._cancel_active()

    def _check_control(self) -> None:
        if self.stop_requested:
            raise CloudError("同步已由用户停止")

    async def _wait_for_resume(self) -> None:
        while self.paused and not self.stop_requested:
            await asyncio.sleep(0.2)
        self._check_control()

    async def _wait(self, seconds: float) -> None:
        await self._wait_for_resume()
        seconds = max(seconds, self.monitor.suggested_interval())
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            self._check_control()
            await asyncio.sleep(min(0.5, max(0, end - time.monotonic())))
            await self._wait_for_resume()

    async def _loop(self) -> None:
        while True:
            try:
                if self.stop_requested:
                    self.trigger.clear()
                    await self.trigger.wait()
                    continue
                await self._wait_for_resume()
                if self.stop_requested:
                    continue
                config = self.db.get_config()
                manual = self._manual_upload
                self._manual_upload = False
                if not manual and not config["schedule"].get("auto_upload", True):
                    self.trigger.clear()
                    await self.trigger.wait()
                    continue
                self.trigger.clear()
                while self.compare_busy and not self.stop_requested:
                    self.compare_queued = True
                    await asyncio.sleep(0.5)
                if self.stop_requested:
                    continue
                await self.run_cycle(manual=manual)
                if self.stop_requested or manual:
                    continue
                config = self.db.get_config()
                if not config["schedule"].get("auto_upload", True):
                    continue
                wait_seconds = self.monitor.budget.wait_seconds()
                has_pending = bool(self.db.pending_job_count(normalize_target_path(config["storage"]["target_path"])))
                if wait_seconds <= 0 and has_pending:
                    wait_seconds = self._upload_wait_seconds(config["schedule"], config["limits"])
                if wait_seconds > 0:
                    try:
                        await asyncio.wait_for(self.trigger.wait(), timeout=max(1.0, min(wait_seconds, 3600.0)))
                    except asyncio.TimeoutError:
                        pass
                elif not has_pending:
                    await self.trigger.wait()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.db.log("ERROR", f"同步调度器异常：{self.storage.sanitize(exc)}")
                await asyncio.sleep(max(10, self.monitor.suggested_interval()))

    async def _watch_notice(self, timeout: float) -> dict[str, Any] | None:
        timeout = max(0.1, timeout)
        watch_task = asyncio.create_task(self.storage.watch(after_version=self._watch_version, timeout=25))
        trigger_task = asyncio.create_task(self.compare_trigger.wait())
        try:
            done, _ = await asyncio.wait({watch_task, trigger_task}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
            if watch_task in done:
                return watch_task.result()
            return None
        finally:
            for task in (watch_task, trigger_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(watch_task, trigger_task, return_exceptions=True)

    async def _wait_for_compare_notice(self, timeout: float) -> None:
        if self.db.get_config()["schedule"].get("watch_enabled", True):
            await self._watch_notice(timeout)
        else:
            try:
                await asyncio.wait_for(self.compare_trigger.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                pass

    def _full_scan_due(self, schedule: dict[str, Any]) -> bool:
        hours = max(0, int(schedule.get("full_scan_hours") or 0))
        if not hours:
            return False
        target_path = normalize_target_path(self.db.get_config()["storage"]["target_path"])
        target_cid = self.db.get_config()["storage"]["target_cid"]
        if not self.db.cloud_baseline_ready(target_path, target_cid):
            return True
        if not self._last_full_scan_at:
            self._last_full_scan_at = float(self.db.get_meta(f"cloud_baseline_time:{target_path}:{target_cid}", 0) or 0)
        return time.time() - self._last_full_scan_at >= hours * 3600

    async def _compare_loop(self) -> None:
        while True:
            try:
                config = self.db.get_config()
                schedule = config["schedule"]
                if self._full_scan_due(schedule):
                    self._pending_full = True
                manual = self.compare_trigger.is_set()
                if manual:
                    self.compare_trigger.clear()
                    self.compare_full = self.compare_full or self.compare_queued
                if self.compare_full:
                    self._pending_full = True
                while self.busy:
                    self.compare_queued = True
                    await asyncio.sleep(0.5)
                self.compare_queued = False
                if not manual:
                    if schedule.get("watch_enabled", True):
                        while not self._pending_full and not self.compare_queued:
                            debounce = max(1, int(schedule.get("event_debounce_seconds", 3) or 3))
                            timeout = 25.0
                            if self._pending_changes:
                                timeout = min(timeout, max(0.1, self._debounce_until - time.monotonic()))
                            notice = await self._watch_notice(timeout)
                            if self.compare_trigger.is_set():
                                manual = True
                                self.compare_trigger.clear()
                                break
                            if notice is not None:
                                self._watch_version = max(self._watch_version, int(notice.get("version") or 0))
                                self._watch_ready = bool(notice.get("watcher_ready"))
                                if notice.get("full_required") or not self._watch_ready:
                                    self._pending_full = True
                                    self._watch_full_required = True
                                    self._debounce_until = time.monotonic()
                                    break
                                if notice.get("paths"):
                                    self._pending_changes = True
                                    self._debounce_until = time.monotonic() + max(1, int(schedule.get("event_debounce_seconds", 3) or 3))
                            if self._pending_changes and time.monotonic() >= self._debounce_until:
                                break
                    elif not self._pending_full and not self._pending_changes and not self.compare_queued:
                        await self._wait_for_compare_notice(25.0)
                        continue
                if self._watch_version <= 0 and schedule.get("watch_enabled", True):
                    notice = await self._watch_notice(1.0)
                    if notice is not None:
                        self._watch_version = max(self._watch_version, int(notice.get("version") or 0))
                        self._watch_ready = bool(notice.get("watcher_ready"))
                        if notice.get("full_required") or not self._watch_ready:
                            self._pending_full = True
                            self._watch_full_required = True
                            self._debounce_until = time.monotonic()
                    if self.compare_trigger.is_set():
                        manual = True
                        self.compare_trigger.clear()
                scheduled_full = self._full_scan_due(schedule)
                refresh_snapshot = bool(self.compare_full or scheduled_full or (self._pending_full and not self._watch_full_required))
                full = bool(self._pending_full or self.compare_full or self._watch_full_required or scheduled_full)
                compare_result = await self.run_compare(
                    manual=manual, refresh_snapshot=refresh_snapshot,
                    _reconcile_pass=self._reconcile_followup,
                )
                if compare_result.get("error"):
                    await self._wait_for_compare_notice(max(10, self.monitor.suggested_interval()))
                    continue
                if compare_result.get("deferred") and compare_result.get("deferred") != "request_budget":
                    self.db.log("WARNING", f"完整校准未完成，将在下次触发时重试：{compare_result['deferred']}")
                    await self._wait_for_compare_notice(max(10, self.monitor.suggested_interval()))
                    continue
                if compare_result.get("deferred") == "request_budget":
                    await self._wait_for_compare_notice(max(1.0, min(float(compare_result.get("wait_seconds") or 1.0), 3600.0)))
                    continue
                self._pending_full = False
                self._pending_changes = False
                self._watch_full_required = False
                if refresh_snapshot and not compare_result.get("error") and not compare_result.get("deferred"):
                    target_path = normalize_target_path(self.db.get_config()["storage"]["target_path"])
                    target_cid = self.db.get_config()["storage"]["target_cid"]
                    self._last_full_scan_at = time.time()
                    self.db.set_meta(f"cloud_baseline_time:{target_path}:{target_cid}", self._last_full_scan_at)
                self.compare_full = False
                self._reconcile_followup = False
                schedule = self.db.get_config()["schedule"]
                if schedule.get("auto_upload", True) and not self.busy:
                    active_config = self.db.get_config()
                    if self.db.pending_job_count(normalize_target_path(active_config["storage"]["target_path"])):
                        await self.start_now()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.db.log("ERROR", f"比对调度器异常：{self.storage.sanitize(exc)}")
                await self._wait_for_compare_notice(max(10, self.monitor.suggested_interval()))

    @staticmethod
    def _upload_wait_seconds(schedule: dict[str, Any], limits: dict[str, Any]) -> float:
        return max(1.0, float(limits.get("api_interval_seconds") or 0))

    def _select_files(self, local: list[dict[str, Any]], config: dict[str, Any]) -> tuple[list[dict[str, Any]], int]:
        filters = config["filters"]
        include_paths = list(filters.get("include_paths") or [])
        include_exts = set(filters.get("include_extensions") or [])
        min_size = int(filters.get("min_file_size_mb") or 0) * 1024 * 1024
        max_size = int(filters.get("max_file_size_mb") or 0) * 1024 * 1024
        min_age = int(filters.get("min_age_minutes") or 0) * 60
        now_ts = time.time()
        selected: list[dict[str, Any]] = []
        excluded = 0
        for item in local:
            rel = item["rel_path"]
            if include_paths and not any(rel == prefix or rel.startswith(prefix + "/") for prefix in include_paths):
                excluded += 1
                continue
            if include_exts and PurePosixPath(rel).suffix.lower() not in include_exts:
                excluded += 1
                continue
            if min_size and int(item.get("size") or 0) < min_size:
                excluded += 1
                continue
            if max_size and int(item.get("size") or 0) > max_size:
                excluded += 1
                continue
            if min_age and float(item.get("mtime") or 0) > 0 and now_ts - float(item.get("mtime") or 0) < min_age:
                excluded += 1
                continue
            selected.append(item)
        return selected, excluded

    @staticmethod
    def _normalize_scan_files(raw_files: Any) -> list[dict[str, Any]]:
        files: list[dict[str, Any]] = []
        if not isinstance(raw_files, list):
            return files
        for item in raw_files:
            if not isinstance(item, dict):
                continue
            rel = normalize_path(str(item.get("rel_path") or ""))
            if rel in {"", "."} or rel.startswith("/") or ".." in PurePosixPath(rel).parts:
                continue
            files.append({
                "rel_path": rel,
                "size": int(item.get("size") or 0),
                "mtime": float(item.get("mtime") or 0),
                "sha1": str(item.get("sha1") or ""),
                "preid": "",
            })
        files.sort(key=lambda item: item["rel_path"])
        return files

    async def _snapshot_with_progress(
        self, task_id: int, path: str, max_directories: int, *, use_cache: bool,
    ) -> dict[str, Any]:
        progress_id = f"{task_id}-{int(time.time() * 1000)}"
        snapshot_task = asyncio.create_task(
            self.storage.snapshot(path, max_directories=max_directories, use_cache=use_cache, progress_id=progress_id),
        )
        try:
            while not snapshot_task.done():
                await asyncio.wait({snapshot_task}, timeout=1.0)
                if snapshot_task.done():
                    break
                try:
                    live = await self.storage.snapshot_progress(progress_id)
                except Exception:
                    continue
                if not live.get("running"):
                    await asyncio.sleep(0.2)
                    continue
                directories = max(0, int(live.get("directories") or 0))
                files = max(0, int(live.get("files") or 0))
                pending = max(0, int(live.get("pending") or 0))
                live_paths = live.get("live_paths") if isinstance(live.get("live_paths"), list) else []
                current_path = str(live_paths[-1].get("path") or "") if live_paths and isinstance(live_paths[-1], dict) else ""
                ratio = directories / (directories + pending) if directories + pending > 0 else 0.0
                progress = min(64.0, 38.0 + ratio * 26.0)
                phase = f"读取云端目录 · 已处理 {directories} 个目录、{files} 个文件"
                if pending:
                    phase += f"、待处理 {pending} 个"
                self._compare_progress = {
                    "task_id": task_id, "progress": round(progress, 1), "progress_done": directories,
                    "progress_total": 0, "phase": phase, "current_path": current_path, "live_paths": live_paths,
                }
                self.db.update_compare_progress(task_id, round(progress, 1), phase)
            return await snapshot_task
        except asyncio.CancelledError:
            snapshot_task.cancel()
            raise

    @staticmethod
    def _cloud_snapshot_scope(snapshot: dict[str, Any]) -> tuple[dict[str, tuple[int, str]], dict[str, str], set[str], dict[str, str]]:
        files: dict[str, tuple[int, str]] = {}
        file_ids: dict[str, str] = {}
        directories: set[str] = set()
        directory_ids: dict[str, str] = {}
        def relative(raw_path: Any) -> str:
            return normalize_path(str(raw_path or "").lstrip("/"))

        for item in snapshot.get("files") or []:
            if not isinstance(item, dict):
                continue
            rel = relative(item.get("path"))
            if rel in {"", "."} or rel.startswith("/") or ".." in PurePosixPath(rel).parts:
                continue
            files[rel] = (int(item.get("size") or 0), str(item.get("sha1") or ""))
            file_id = str(item.get("file_id") or item.get("id") or "")
            if file_id:
                file_ids[rel] = file_id
        for item in snapshot.get("directories") or []:
            if not isinstance(item, dict):
                continue
            rel = relative(item.get("path"))
            if rel in {"", "."} or rel.startswith("/") or ".." in PurePosixPath(rel).parts:
                continue
            directories.add(rel)
            folder_id = str(item.get("id") or "")
            if folder_id:
                directory_ids[rel] = folder_id
        return files, file_ids, directories, directory_ids

    async def run_compare(self, *, manual: bool = False, refresh_snapshot: bool = False, _reconcile_pass: bool = False) -> dict[str, Any]:
        if self.compare_busy:
            return {"changed": False, "plan_needed": False, "deferred": ""}
        config = self.db.get_config()
        filters = config["filters"]
        schedule = config["schedule"]
        target_path = normalize_target_path(config["storage"]["target_path"])
        target_cid = config["storage"]["target_cid"]
        incremental_enabled = bool(config["storage"].get("incremental_enabled", True))
        force_full = refresh_snapshot or not incremental_enabled or not self.db.cloud_baseline_ready(target_path, target_cid)
        wait_seconds = self.monitor.budget.wait_seconds()
        if wait_seconds > 0:
            self.db.log("INFO", f"目录比对等待统一请求预算释放，约 {int(wait_seconds)} 秒")
            return {"changed": False, "plan_needed": False, "deferred": "request_budget", "wait_seconds": wait_seconds}
        pre_task_id: int | None = None
        if manual or force_full:
            pre_task_id = self.db.create_compare_task("full" if force_full else "incremental")
            self.compare_busy = True
            self.compare_task_id = pre_task_id
            self._compare_progress = {
                "task_id": pre_task_id, "progress": 3.0, "progress_done": 0,
                "progress_total": 0, "phase": "扫描本地文件",
            }
            self.db.update_compare_progress(pre_task_id, 3, "扫描本地文件")
        scan_progress_id = f"scan-{pre_task_id}-{int(time.time() * 1000)}"
        try:
            scan_task = asyncio.create_task(self.storage.scan(
                filters["exclude_extensions"],
                filters["exclude_dir_keywords"],
                str(config["storage"].get("local_root") or "/"),
                include_extensions=filters.get("include_extensions") or [],
                incremental=not force_full,
                progress_id=scan_progress_id,
            ))
            scan_started = time.monotonic()
            while not scan_task.done():
                await asyncio.wait({scan_task}, timeout=1.0)
                elapsed = max(0, int(time.monotonic() - scan_started))
                try:
                    live = await self.storage.snapshot_progress(scan_progress_id)
                except Exception:
                    live = {}
                live_paths = live.get("live_paths") if isinstance(live.get("live_paths"), list) else []
                current_path = str(live_paths[-1].get("path") or "") if live_paths and isinstance(live_paths[-1], dict) else ""
                phase = f"扫描本地文件 · 已扫描 {int(live.get('files') or 0)} 个文件、{int(live.get('directories') or 0)} 个目录（{elapsed} 秒）"
                self._compare_progress = {
                    "task_id": pre_task_id, "progress": min(30.0, 3.0 + elapsed * 0.2),
                    "progress_done": int(live.get("files") or 0), "progress_total": 0, "phase": phase,
                    "current_path": current_path, "live_paths": live_paths,
                }
                if pre_task_id is not None:
                    self.db.update_compare_progress(pre_task_id, min(30.0, 3.0 + elapsed * 0.2), phase)
            result = await scan_task
        except (AuthRequired, RateLimited, CloudError) as exc:
            if isinstance(exc, RateLimited):
                self.monitor.penalize(str(exc), classified=True)
            message = self.storage.sanitize(exc)
            self.db.log("ERROR", f"目录比对失败：{message}")
            if pre_task_id is not None:
                self.db.update_compare_task(
                    pre_task_id, status="failed", finished_at=now(), phase="扫描失败", message=message,
                )
                self.compare_busy = False
                self.compare_task_id = None
                self._compare_progress = None
            return {"changed": False, "plan_needed": False, "deferred": "", "error": message}
        except BudgetExceeded as exc:
            self.db.log("INFO", f"目录比对等待统一请求预算释放，约 {int(exc.wait_seconds)} 秒")
            if pre_task_id is not None:
                self.db.update_compare_task(
                    pre_task_id, status="failed", finished_at=now(), phase="预算等待", message=str(exc),
                )
                self.compare_busy = False
                self.compare_task_id = None
                self._compare_progress = None
            return {"changed": False, "plan_needed": False, "deferred": "request_budget", "wait_seconds": exc.wait_seconds}
        except Exception as exc:
            message = self.storage.sanitize(exc)
            self.db.log("ERROR", f"目录比对失败：{message}")
            if pre_task_id is not None:
                self.db.update_compare_task(
                    pre_task_id, status="failed", finished_at=now(), phase="扫描失败", message=message,
                )
                self.compare_busy = False
                self.compare_task_id = None
                self._compare_progress = None
            return {"changed": False, "plan_needed": False, "deferred": "", "error": message}
        self._watcher_ready = bool(result.get("watcher_ready", False))
        if bool(result.get("truncated")) and bool(result.get("full", True)):
            return {"changed": False, "plan_needed": False, "deferred": "本地扫描不完整，请检查挂载权限或扫描路径后重试"}
        is_full = bool(result.get("full", True))
        watcher_recovery = bool(result.get("full_required"))
        scan_directories: set[str] = set()
        if is_full and isinstance(result.get("directories"), list):
            for item in result["directories"]:
                raw = item.get("rel_path") if isinstance(item, dict) else item
                rel = normalize_path(str(raw or ""))
                if rel in {"", "."} or rel.startswith("/") or ".." in PurePosixPath(rel).parts:
                    continue
                scan_directories.add(rel)
        changed_files = self._normalize_scan_files(result.get("files"))
        recovery_scope_rels: set[str] = set()
        recovery_deleted: list[str] = []
        if watcher_recovery:
            if changed_files:
                changed_files, filtered_count = self._select_files(changed_files, config)
                if filtered_count:
                    self.db.log("INFO", f"同步规则过滤了 {filtered_count} 个本地文件，不参与恢复比对")
            old_map = {
                item["rel_path"]: (int(item["size"]), float(item["mtime"]), str(item.get("sha1") or ""))
                for item in self.db.all_files()
            }
            new_map = {
                item["rel_path"]: (int(item["size"]), float(item["mtime"]), str(item.get("sha1") or ""))
                for item in changed_files
            }
            changed_files = [
                item for item in changed_files
                if old_map.get(item["rel_path"]) != new_map[item["rel_path"]]
            ]
            recovery_deleted = sorted(set(old_map) - set(new_map))
            recovery_scope_rels = {item["rel_path"] for item in changed_files} | set(recovery_deleted)
        elif not is_full and changed_files:
            changed_files, filtered_count = self._select_files(changed_files, config)
            if filtered_count:
                self.db.log("INFO", f"同步规则过滤了 {filtered_count} 个本地变化，不访问云端")
        raw_deleted = result.get("deleted") if isinstance(result.get("deleted"), list) else []
        deleted_paths = [normalize_path(str(item)) for item in raw_deleted if str(item).strip()] if not is_full else []
        local_changed = False
        deleted_present: list[str] = []
        if is_full and not watcher_recovery:
            local_changed = self.db.replace_files(changed_files, target_path)
            plan_needed = bool(force_full or local_changed)
            scanned_count = len(changed_files)
        else:
            if watcher_recovery:
                deleted_paths = recovery_deleted
            local_changed, deleted_present = self.db.apply_file_changes(changed_files, deleted_paths, target_path)
            if watcher_recovery:
                is_full = False
            if deleted_present:
                with self.db.transaction() as conn:
                    conn.executemany("DELETE FROM compare_items WHERE rel_path=?", [(rel,) for rel in deleted_present])
            plan_needed = bool(changed_files or deleted_present)
            scanned_count = self.db.total_files()
            if changed_files:
                self.db.log("INFO", f"增量扫描发现变化：新增或修改 {len(changed_files)} 个，本地删除 {len(deleted_present)} 个")
            elif deleted_present:
                self.db.log("INFO", f"增量扫描发现本地删除：{len(deleted_present)} 个文件已从待上传队列移除")
        record_needed = bool(force_full or manual or local_changed or deleted_present)
        if not record_needed and not deleted_present:
            return {
                "changed": False,
                "plan_needed": False,
                "deferred": "",
                "jobs": self.db.next_jobs(target_path),
                "scanned": scanned_count,
            }
        mode = "full" if is_full else "incremental"
        mode_label = "全量扫描" if is_full else "增量扫描"
        task_id = pre_task_id or self.db.create_compare_task(mode)
        self.compare_busy = True
        self.compare_task_id = task_id
        self._compare_progress = {
            "task_id": task_id, "progress": 36.0, "progress_done": 0,
            "progress_total": 0, "phase": "准备读取云端目录",
        }
        self.db.update_compare_progress(task_id, 36, "准备读取云端目录")
        if is_full:
            self.db.log("INFO", "开始全量目录比对：正在扫描本地文件并读取 115 云端目录，云端目录较多时可能需要几分钟")
        else:
            self.db.log("INFO", "开始增量目录比对：正在核对本地变化与 115 云端目录")
        compare_result: dict[str, Any] = {
            "changed": local_changed,
            "plan_needed": False,
            "deferred": "",
            "jobs": self.db.next_jobs(target_path),
            "scanned": scanned_count,
            "compare_task_id": task_id,
        }
        try:
            if deleted_present and config["policies"]["remote_delete"] and not config["advanced"]["dry_run"]:
                preserve = config["storage"]["preserve_tree"]
                delete_targets = sorted({
                    join_target_path(target_path, rel if preserve else PurePosixPath(rel).name)
                    for rel in deleted_present
                })
                try:
                    await self.monitor.wait_ready()
                    deleted_count = await self.storage.delete_paths(delete_targets)
                    self.db.log("WARNING", f"删除规则生效：本地已删除 {len(deleted_present)} 个文件，已同步删除云端副本 {deleted_count} 个")
                except CloudError as exc:
                    self.db.log("WARNING", f"增量删除云端文件延后：{self.storage.sanitize(exc)}")
            if not plan_needed and incremental_scope:
                message = f"增量比对完成：本地删除 {len(deleted_present)} 个，未发现新增或修改"
                self.db.update_compare_task(
                    task_id, status="completed", finished_at=now(), scanned=scanned_count,
                    changed_files=0, deleted=len(deleted_present), message=message,
                    progress=100, progress_done=1, progress_total=1, phase="已完成",
                )
                self._compare_progress = None
                return compare_result
            try:
                await self.monitor.wait_ready()
            except CloudError as exc:
                deferred = self.storage.sanitize(exc)
                self.db.update_compare_task(
                    task_id, status="failed", finished_at=now(), scanned=scanned_count,
                    deleted=len(deleted_present), message=f"比对延后：{deferred}",
                )
                self.db.log("WARNING", f"目录比对延后：{deferred}")
                compare_result["deferred"] = deferred
                return compare_result
            all_local = self.db.all_files()
            scope_rels = recovery_scope_rels | {item["rel_path"] for item in changed_files} | set(deleted_present)
            incremental_scope = bool(not is_full and scope_rels and config["storage"]["preserve_tree"])
            local = all_local
            cloud_files: dict[str, tuple[int, str]] = {}
            cloud_ids: dict[str, str] = {}
            cloud_directories: set[str] = set()
            cloud_directory_ids: dict[str, str] = {}
            if incremental_scope:
                changed_rels = scope_rels
                local = [item for item in all_local if item["rel_path"] in changed_rels]
                parents = sorted({str(PurePosixPath(rel).parent) for rel in changed_rels})
                for parent in parents:
                    scope_path = join_target_path(target_path, parent)
                    snapshot = await self._snapshot_with_progress(
                        task_id, scope_path, config["storage"]["max_cloud_folders"], use_cache=True,
                    )
                    if bool(snapshot.get("truncated")):
                        raise CloudError(f"云端目录 {parent} 快照不完整，未更新持久基线；请提高目录上限后重新校准")
                    scoped_files, scoped_ids, scoped_dirs, scoped_dir_ids = self._cloud_snapshot_scope(snapshot)
                    self.db.apply_cloud_directory(target_path, target_cid, parent, snapshot.get("files") or [], snapshot.get("directories") or [])
                    prefix = "" if parent == "." else parent + "/"
                    if parent != ".":
                        cloud_directories.add(parent)
                    for rel, meta in scoped_files.items():
                        full_rel = prefix + rel
                        cloud_files[full_rel] = meta
                        if rel in scoped_ids:
                            cloud_ids[full_rel] = scoped_ids[rel]
                    for rel in scoped_dirs:
                        cloud_directories.add(prefix + rel)
                        if rel in scoped_dir_ids:
                            cloud_directory_ids[prefix + rel] = scoped_dir_ids[rel]
                self.db.log("INFO", f"增量比对仅读取本地变化涉及的 {len(parents)} 个云端目录")
            else:
                self._compare_progress = {
                    "task_id": task_id, "progress": 38.0, "progress_done": 0,
                    "progress_total": 0, "phase": "读取云端目录",
                }
                self.db.update_compare_progress(task_id, 38, "读取云端目录")
                snapshot = await self._snapshot_with_progress(
                    task_id, target_path, config["storage"]["max_cloud_folders"], use_cache=not refresh_snapshot,
                )
                raw_files = snapshot.get("files")
                raw_directories = snapshot.get("directories")
                if not isinstance(raw_files, list) or not isinstance(raw_directories, list):
                    raise CloudError("storage 云端快照响应格式异常")
                if bool(snapshot.get("truncated")):
                    raise CloudError("云端快照达到目录数量上限，未更新持久基线；请提高上限后重新完整校准")
                for item in raw_files:
                    if not isinstance(item, dict):
                        continue
                    rel = normalize_path(str(item.get("path") or "").lstrip("/"))
                    if rel in {"", "."} or ".." in PurePosixPath(rel).parts:
                        continue
                    cloud_files[rel] = (int(item.get("size") or 0), str(item.get("sha1") or ""))
                    file_id = str(item.get("file_id") or item.get("id") or "")
                    if file_id:
                        cloud_ids[rel] = file_id
                for item in raw_directories:
                    if not isinstance(item, dict):
                        continue
                    rel = normalize_path(str(item.get("path") or "").lstrip("/"))
                    if rel in {"", "."} or ".." in PurePosixPath(rel).parts:
                        continue
                    cloud_directories.add(rel)
                    folder_id = str(item.get("id") or "")
                    if folder_id:
                        cloud_directory_ids[rel] = folder_id
                self.db.replace_cloud_baseline(target_path, target_cid, str(snapshot.get("path") or target_path), raw_files, raw_directories)
                self._last_full_scan_at = time.time()
                self.db.set_meta(f"cloud_baseline_time:{target_path}:{target_cid}", self._last_full_scan_at)
            local_directories = set(scan_directories)
            for item in local:
                for parent in PurePosixPath(item["rel_path"]).parents:
                    parent_rel = parent.as_posix()
                    if parent_rel != ".":
                        local_directories.add(parent_rel)
            self._compare_progress = {
                "task_id": task_id, "progress": 65.0, "progress_done": 0,
                "progress_total": len(local), "phase": "分析文件与目录差异",
            }
            self.db.update_compare_progress(task_id, 65, "分析文件与目录差异")
            todo, skipped, conflicts, delete_paths, cloud_extra, duplicates, actions = await self.plan(
                local, cloud_files, target_cid, target_path, task_id=task_id,
                local_directories=local_directories, cloud_directories=cloud_directories, cloud_ids=cloud_ids,
                cloud_directory_ids=cloud_directory_ids, incremental_scope=incremental_scope,
            )
            reconciled = reconcile_failed = 0
            if actions and not config["advanced"]["dry_run"] and schedule.get("auto_reconcile", True):
                reconciled, reconcile_failed = await self._apply_reconcile_actions(
                    actions, target_cid, target_path, task_id=task_id, reconcile_pass=_reconcile_pass,
                )
            compare_result.update({"reconciled": reconciled, "reconcile_failed": reconcile_failed})
            self._compare_progress = {
                "task_id": task_id, "progress": 95.0, "progress_done": len(local),
                "progress_total": len(local), "phase": "整理比对结果",
            }
            self.db.update_compare_progress(task_id, 95, "整理比对结果", len(local), len(local))
            deleted_cloud = 0
            if config["policies"]["remote_delete"] and delete_paths and not config["advanced"]["dry_run"]:
                deleted_cloud = await self.storage.delete_paths(delete_paths)
                self.db.log("WARNING", f"删除规则生效：已删除云端多余文件 {deleted_cloud} 个")
                with self.db.transaction() as conn:
                    conn.execute(
                        "UPDATE compare_items SET status='deleted_cloud',detail=?,updated_at=? WHERE status='cloud_extra'",
                        ("已删除云端多余文件", now()),
                    )
            message = f"{mode_label}与云端比对完成：本地 {scanned_count} 个，本次核对 {len(local)} 个，待上传 {todo}，已存在或过滤 {skipped}，冲突 {conflicts}"
            if duplicates:
                message += f"（其中跨目录/改名识别 {duplicates} 个）"
            if reconciled:
                message += f"，已整理云端路径 {reconciled} 个，将自动重新比对"
            if reconcile_failed:
                message += f"，云端路径整理失败 {reconcile_failed} 个（已阻止重复上传）"
            if cloud_extra:
                if config["policies"]["remote_delete"] and delete_paths:
                    if config["advanced"]["dry_run"]:
                        message += f"，云端多出 {cloud_extra} 个（演练模式未删除）"
                    else:
                        message += f"，云端多出 {cloud_extra} 个（已删除 {deleted_cloud} 个）"
                else:
                    message += f"，云端多出 {cloud_extra} 个（已忽略，不下载不删除）"
            self.db.log("INFO", message)
            self.db.update_compare_task(
                task_id, status="completed", finished_at=now(), scanned=len(local),
                changed_files=(len(local) if is_full else len(changed_files)),
                deleted=len(deleted_present), cloud_count=len(cloud_files), todo=todo,
                skipped=skipped, conflicts=conflicts, delete_cloud=cloud_extra,
                message=message, progress=100, progress_done=1, progress_total=1, phase="已完成",
            )
            self._compare_progress = None
            compare_result.update({
                "changed": True,
                "plan_needed": True,
                "jobs": self.db.next_jobs(target_path),
                "reconciled": reconciled,
                "reconcile_failed": reconcile_failed,
                "scanned": len(local),
                "cloud_count": len(cloud_files),
                "todo": todo,
                "skipped": skipped,
                "conflicts": conflicts,
                "full_scan": is_full,
            })
            if reconciled:
                self.compare_trigger.set()
                self.compare_full = True
                self._reconcile_followup = True
            return compare_result
        except asyncio.CancelledError:
            self.db.update_compare_task(task_id, status="cancelled", finished_at=now(), message="服务停止")
            raise
        except (AuthRequired, RateLimited, CloudError) as exc:
            if isinstance(exc, RateLimited):
                self.monitor.penalize(str(exc), classified=True)
            message = self.storage.sanitize(exc)
            self.db.update_compare_task(
                task_id, status="failed", finished_at=now(), scanned=scanned_count,
                changed_files=len(changed_files), deleted=len(deleted_present), message=message,
                phase="比对失败",
            )
            self.db.log("ERROR", f"目录比对失败：{message}")
            compare_result["deferred"] = message
            return compare_result
        except Exception as exc:
            message = self.storage.sanitize(exc)
            self.db.update_compare_task(
                task_id, status="failed", finished_at=now(), scanned=scanned_count,
                changed_files=len(changed_files), deleted=len(deleted_present), message=message,
                phase="比对失败",
            )
            self.db.log("ERROR", f"目录比对失败：{message}")
            compare_result["deferred"] = message
            return compare_result
        finally:
            self.compare_busy = False
            self.compare_task_id = None
            self._compare_progress = None

    async def _apply_reconcile_actions(
        self, actions: list[dict[str, Any]], target_cid: str, target_path: str,
        *, task_id: int | None = None, reconcile_pass: bool = False,
    ) -> tuple[int, int]:
        applied = failed = 0
        for index, action in enumerate(actions, 1):
            self._check_control()
            phase = "整理云端文件路径"
            if task_id is not None:
                progress = 95.0 + 4.0 * index / max(1, len(actions))
                self._compare_progress = {
                    "task_id": task_id, "progress": progress, "progress_done": index,
                    "progress_total": len(actions), "phase": phase,
                }
                self.db.update_compare_progress(task_id, progress, phase, index, len(actions))
            rel = action["local_rel"]
            try:
                if reconcile_pass:
                    raise CloudError("重新比对后仍需整理，已停止自动操作")
                await self.monitor.wait_ready()
                target = join_target_path(target_path, action["target_rel"])
                parent = str(PurePosixPath(target).parent)
                await self.storage.ensure_directories([parent])
                if action["action"] == "rename":
                    await self.storage.rename_file(action["file_id"], target)
                else:
                    await self.storage.move_file(action["file_id"], target)
                applied += 1
                self.storage.invalidate_snapshot()
                self.db.log("INFO", f"云端路径已整理：{action['cloud_rel']} → {action['target_rel']}（size+SHA1 一致）")
            except (AuthRequired, RateLimited):
                raise
            except CloudError as exc:
                failed += 1
                reason = self.storage.sanitize(exc)
                with self.db.transaction() as conn:
                    conn.execute(
                        "INSERT INTO jobs(rel_path,target_cid,target_path,state,size,action,method,last_error,created_at,updated_at) "
                        "VALUES(?,?,?,'conflict',?,'','',?,?,?) ON CONFLICT(rel_path,target_cid) DO UPDATE SET "
                        "target_path=excluded.target_path,state='conflict',size=excluded.size,last_error=excluded.last_error,updated_at=excluded.updated_at",
                        (rel, target_cid, target_path, action["size"], "云端路径整理失败，已阻止重复上传：" + reason, now(), now()),
                    )
                    conn.execute(
                        "UPDATE compare_items SET status='conflict',detail=?,updated_at=? WHERE rel_path=? AND target_rel=?",
                        ("云端路径整理失败：" + reason, now(), rel, action["target_rel"]),
                    )
                self.db.log("WARNING", f"云端路径整理失败：{action['cloud_rel']} → {action['target_rel']}：{reason}")
        return applied, failed

    async def _match_cloud_duplicates(
        self,
        items: list[dict[str, Any]],
        cloud_files: dict[str, tuple[int, str]],
        exact_cloud: set[str],
        config: dict[str, Any], *, same_parent_only: bool = False,
    ) -> tuple[dict[str, tuple[str, str]], dict[str, int]]:
        matches: dict[str, tuple[str, str]] = {}
        stats = {"rule": 0, "ai": 0, "ai_skipped": 0, "ai_failed": 0}
        if not items:
            return matches, stats
        cloud_by_size: dict[int, list[str]] = {}
        for cloud_rel, (size, _sha1) in cloud_files.items():
            if cloud_rel not in exact_cloud:
                cloud_by_size.setdefault(int(size), []).append(cloud_rel)
        for pool in cloud_by_size.values():
            pool.sort()
        used_cloud: set[str] = set()
        ai_groups: list[dict[str, Any]] = []

        def confirmed(item: dict[str, Any], cloud_rel: str) -> bool:
            cloud_size, cloud_sha1 = cloud_files[cloud_rel]
            local_sha1 = str(item.get("sha1") or "")
            return bool(
                int(item["size"]) == cloud_size and local_sha1 and cloud_sha1
                and local_sha1.upper() == cloud_sha1.upper()
            )

        for item in sorted(items, key=lambda value: str(value.get("rel_path") or "")):
            rel = str(item["rel_path"])
            pool = [cloud_rel for cloud_rel in cloud_by_size.get(int(item["size"]), []) if cloud_rel not in used_cloud]
            if same_parent_only:
                pool = [cloud_rel for cloud_rel in pool if PurePosixPath(cloud_rel).parent == PurePosixPath(rel).parent]
            content_matches = [cloud_rel for cloud_rel in pool if confirmed(item, cloud_rel)]
            if len(content_matches) == 1:
                cloud_rel = content_matches[0]
                used_cloud.add(cloud_rel)
                matches[rel] = (cloud_rel, f"云端已有相同文件（size+SHA1 一致）：{cloud_rel}")
                stats["rule"] += 1
            elif len(content_matches) > 1:
                item["_duplicate_conflict"] = True
                stats["ai_skipped"] += 1
            elif pool:
                # AI 只在本地规则无法确认时帮助寻找候选，最终仍须哈希验证。
                ai_groups.append({"rel": rel, "size": int(item["size"]), "candidates": pool[:20]})
        ai_cfg = config.get("ai") or {}
        ai_ready = bool(
            ai_cfg.get("enabled")
            and ai_cfg.get("compare_match", True)
            and ai_cfg.get("base_url")
            and ai_cfg.get("model")
            and ai_cfg.get("api_key")
        )
        if ai_groups:
            if not ai_ready:
                stats["ai_skipped"] = len(ai_groups)
            else:
                limited = ai_groups[:200]
                stats["ai_skipped"] = len(ai_groups) - len(limited)
                for offset in range(0, len(limited), 20):
                    batch = limited[offset:offset + 20]
                    request_items = [
                        {"id": index, "local": group["rel"], "size": group["size"], "candidates": group["candidates"]}
                        for index, group in enumerate(batch)
                    ]
                    try:
                        mapping = await ai_assistant.match_duplicates(ai_cfg, request_items)
                    except Exception as exc:
                        stats["ai_failed"] = 1
                        self.db.log("WARNING", f"AI 比对匹配失败，剩余文件按待上传处理：{self.storage.sanitize(exc)}")
                        break
                    for local_id, cloud_index in mapping.items():
                        if local_id < 0 or local_id >= len(batch):
                            continue
                        group = batch[local_id]
                        candidates = group["candidates"]
                        if cloud_index < 0 or cloud_index >= len(candidates):
                            continue
                        cloud_rel = candidates[cloud_index]
                        rel = group["rel"]
                        item = next((value for value in items if str(value.get("rel_path") or "") == rel), None)
                        if rel in matches or cloud_rel in used_cloud or item is None:
                            continue
                        if not confirmed(item, cloud_rel):
                            continue
                        used_cloud.add(cloud_rel)
                        matches[rel] = (cloud_rel, f"AI 找到候选且 size+SHA1 一致：{cloud_rel}")
                        stats["ai"] += 1
        if stats["rule"] or stats["ai"] or stats["ai_skipped"] or stats["ai_failed"]:
            summary = f"重复文件识别：规则匹配 {stats['rule']} 个"
            if stats["ai"]:
                summary += f"，AI 识别 {stats['ai']} 个"
            if stats["ai_skipped"]:
                summary += f"，未交由 AI 判断 {stats['ai_skipped']} 个（AI 未启用或超出上限）"
            if stats["ai_failed"]:
                summary += "，AI 调用失败已回退"
            self.db.log("INFO", summary)
        return matches, stats

    async def plan(
        self, local: list[dict[str, Any]], cloud_files: dict[str, tuple[int, str]],
        target_cid: str, target_path: str, *, task_id: int | None = None,
        local_directories: set[str] | None = None, cloud_directories: set[str] | None = None,
        cloud_ids: dict[str, str] | None = None, cloud_directory_ids: dict[str, str] | None = None,
        incremental_scope: bool = False,
    ) -> tuple[int, int, int, list[str], int, int, list[dict[str, Any]]]:
        config = self.db.get_config()
        preserve = config["storage"]["preserve_tree"]
        overwrite_policy = config["policies"]["overwrite_policy"]
        selected, filtered_out = self._select_files(local, config)
        cloud_ids = cloud_ids or {}
        # 只有存在同大小云端候选（含同路径候选）时才按需补齐本地 SHA1；
        # 没有候选的文件直接进入上传判断，避免对整盘大文件做无意义的全量哈希。
        candidate_sizes = {int(size) for size, sha1 in cloud_files.values() if sha1}
        for index, item in enumerate(selected, 1):
            if task_id is not None:
                progress = 60.0 + 5.0 * index / max(1, len(selected))
                self._compare_progress = {"task_id": task_id, "progress": progress, "progress_done": index, "progress_total": len(selected), "phase": "计算本地 SHA1"}
                self.db.update_compare_progress(task_id, progress, "计算本地 SHA1", index, len(selected))
            if item.get("sha1"):
                continue
            cached = self.db.get_file_hash(item["rel_path"], item["size"], float(item.get("mtime") or 0))
            if cached:
                item["sha1"] = cached
                continue
            target_rel = item["rel_path"] if preserve else PurePosixPath(item["rel_path"]).name
            cloud_meta = cloud_files.get(target_rel)
            same_path_candidate = bool(cloud_meta and cloud_meta[1] and int(cloud_meta[0]) == int(item["size"]))
            if not same_path_candidate and int(item["size"]) not in candidate_sizes:
                continue
            self._check_control()
            try:
                hashed = await self.storage.hash_file(item["rel_path"])
                sha1 = str(hashed.get("sha1") or "")
                if sha1 and int(hashed.get("size") or item["size"]) == item["size"]:
                    item["sha1"] = sha1.upper()
                    self.db.upsert_file_hash(item["rel_path"], sha1.upper())
            except Exception as exc:
                self.db.log("WARNING", f"本地 SHA1 计算失败：{item['rel_path']}：{self.storage.sanitize(exc)}")
        pending = skipped = conflicts = 0
        skipped += filtered_out
        target_owner: dict[str, str] = {}
        selected_rels = {item["rel_path"] for item in selected}
        timestamp = now()
        local_directories = set(local_directories or ())
        if not local_directories:
            for item in local:
                for parent in PurePosixPath(item["rel_path"]).parents:
                    parent_rel = parent.as_posix()
                    if parent_rel != ".":
                        local_directories.add(parent_rel)
        cloud_directories = set(cloud_directories or ())
        cloud_directory_ids = cloud_directory_ids or {}
        local_dir_files: dict[str, int] = {}
        for item in local:
            for parent in PurePosixPath(item["rel_path"]).parents:
                parent_rel = parent.as_posix()
                if parent_rel != ".":
                    local_dir_files[parent_rel] = local_dir_files.get(parent_rel, 0) + 1
        cloud_dir_files: dict[str, int] = {}
        for cloud_rel in cloud_files:
            for parent in PurePosixPath(cloud_rel).parents:
                parent_rel = parent.as_posix()
                if parent_rel != ".":
                    cloud_dir_files[parent_rel] = cloud_dir_files.get(parent_rel, 0) + 1
        cloud_dir_children: dict[str, int] = {}
        for cloud_rel in cloud_directories:
            for parent in PurePosixPath(cloud_rel).parents:
                parent_rel = parent.as_posix()
                if parent_rel != ".":
                    cloud_dir_children[parent_rel] = cloud_dir_children.get(parent_rel, 0) + 1
        directory_rows = [
            (rel, "local_only", "本地有，云端没有", timestamp, 1, 0, "", local_dir_files.get(rel, 0), 0, 0)
            for rel in sorted(local_directories - cloud_directories)
        ] + [
            (rel, "cloud_only", "云端有，本地没有", timestamp, 0, 1,
             cloud_directory_ids.get(rel, ""), 0, cloud_dir_files.get(rel, 0), cloud_dir_children.get(rel, 0))
            for rel in sorted(cloud_directories - local_directories)
        ]
        target_counts: dict[str, int] = {}
        for item in selected:
            target_rel = item["rel_path"] if preserve else PurePosixPath(item["rel_path"]).name
            target_counts[target_rel] = target_counts.get(target_rel, 0) + 1
        exact_cloud: set[str] = set()
        match_candidates: list[dict[str, Any]] = []
        for item in selected:
            rel = item["rel_path"]
            target_rel = rel if preserve else PurePosixPath(rel).name
            if target_rel in cloud_files:
                exact_cloud.add(target_rel)
                continue
            if target_counts.get(target_rel, 0) > 1:
                continue
            if any(parent.as_posix() in cloud_files for parent in PurePosixPath(target_rel).parents if parent.as_posix() != "."):
                continue
            match_candidates.append(item)
        if incremental_scope:
            for item in match_candidates:
                target_rel = item["rel_path"]
                if any(
                    PurePosixPath(cloud_rel).parent == PurePosixPath(target_rel).parent
                    and int(meta[0]) == int(item["size"]) and meta[1] and item.get("sha1")
                    and meta[1].upper() == str(item["sha1"]).upper()
                    for cloud_rel, meta in cloud_files.items()
                ):
                    item["_duplicate_conflict"] = True
            matches = {}
        else:
            matches, _match_stats = await self._match_cloud_duplicates(match_candidates, cloud_files, exact_cloud, config)
        matched_cloud = {cloud_rel for cloud_rel, _detail in matches.values()}
        actions: list[dict[str, Any]] = []
        action_by_rel: dict[str, dict[str, Any]] = {}
        for item in selected:
            match = matches.get(item["rel_path"])
            if not match:
                continue
            cloud_rel, _detail = match
            target_rel = item["rel_path"] if preserve else PurePosixPath(item["rel_path"]).name
            if cloud_rel == target_rel:
                continue
            file_id = cloud_ids.get(cloud_rel)
            if not file_id:
                continue
            action = {
                "local_rel": item["rel_path"], "target_rel": target_rel, "cloud_rel": cloud_rel,
                "file_id": file_id, "size": item["size"], "sha1": item["sha1"],
                "action": "move" if PurePosixPath(cloud_rel).parent != PurePosixPath(target_rel).parent and PurePosixPath(cloud_rel).name == PurePosixPath(target_rel).name else "rename",
            }
            actions.append(action)
            action_by_rel[item["rel_path"]] = action
        with self.db.transaction() as conn:
            if incremental_scope:
                conn.executemany(
                    "DELETE FROM compare_items WHERE rel_path=? AND target_rel=?",
                    [(rel, rel if preserve else PurePosixPath(rel).name) for rel in selected_rels],
                )
            else:
                conn.execute("DELETE FROM compare_items")
                conn.execute("DELETE FROM compare_directories")
                conn.executemany(
                    "INSERT INTO compare_directories(rel_path,status,detail,updated_at,local_exists,cloud_exists,cloud_id,local_files,cloud_files,cloud_subdirs) VALUES(?,?,?,?,?,?,?,?,?,?)",
                    directory_rows,
                )
            stale_rows = conn.execute(
                "SELECT id, rel_path FROM jobs WHERE target_cid=? AND target_path=? AND state IN ('pending','conflict')",
                (target_cid, target_path),
            ).fetchall()
            for row in stale_rows:
                if row["rel_path"] not in selected_rels:
                    conn.execute("DELETE FROM jobs WHERE id=?", (row["id"],))

            def record_item(local_rel: str, target_rel: str, size: int, status: str, detail: str) -> None:
                conn.execute(
                    "INSERT INTO compare_items(rel_path,target_rel,size,status,detail,updated_at) VALUES(?,?,?,?,?,?)",
                    (local_rel, target_rel, int(size), status, detail, timestamp),
                )

            progress_stride = max(1, len(selected) // 100)
            for index, item in enumerate(selected, 1):
                self._check_control()
                if task_id is not None:
                    progress = 65.0 + 30.0 * index / max(1, len(selected))
                    self._compare_progress = {
                        "task_id": task_id, "progress": progress, "progress_done": index,
                        "progress_total": len(selected), "phase": "分析文件与目录差异",
                    }
                    if index % progress_stride == 0:
                        await asyncio.sleep(0)
                rel = item["rel_path"]
                target_rel = rel if preserve else PurePosixPath(rel).name
                done = conn.execute(
                    "SELECT state FROM jobs WHERE rel_path=? AND target_cid=? AND target_path=?",
                    (rel, target_cid, target_path),
                ).fetchone()
                conflict_reason = ""
                if target_rel in target_owner and target_owner[target_rel] != rel:
                    conflict_reason = "多个本地文件映射到同一云端路径，已跳过"
                elif any(parent.as_posix() in cloud_files for parent in PurePosixPath(target_rel).parents if parent.as_posix() != "."):
                    conflict_reason = "云端同名路径为文件，无法创建目录"
                if item.get("_duplicate_conflict") and not conflict_reason:
                    conflict_reason = (
                        "增量比对发现同内容候选，需完整校准确认唯一匹配"
                        if incremental_scope else "云端存在多个同内容副本，需人工确认"
                    )
                if target_rel not in target_owner or target_owner[target_rel] == rel:
                    target_owner[target_rel] = rel
                changed_reason = ""
                if target_rel in cloud_files and not conflict_reason:
                    cloud_size, cloud_sha1 = cloud_files[target_rel]
                    local_sha1 = str(item.get("sha1") or "")
                    if cloud_size != item["size"]:
                        changed_reason = "云端同名文件大小不同"
                    elif not local_sha1 or not cloud_sha1:
                        changed_reason = "缺少本地或云端 SHA1，无法确认是否同一文件"
                    elif cloud_sha1.upper() != local_sha1.upper():
                        changed_reason = "云端同名文件内容哈希不同"
                    else:
                        if done and done["state"] in {"pending", "failed", "conflict"}:
                            conn.execute(
                                "DELETE FROM jobs WHERE rel_path=? AND target_cid=? AND target_path=?",
                                (rel, target_cid, target_path),
                            )
                        record_item(rel, target_rel, item["size"], "skipped", "size+SHA1 一致，跳过上传")
                        skipped += 1
                        continue
                if changed_reason and overwrite_policy == "replace":
                    conn.execute(
                        "INSERT INTO jobs(rel_path,target_cid,target_path,state,size,action,method,last_error,created_at,updated_at) "
                        "VALUES(?,?,?,'pending',?,'replace','','',?,?) ON CONFLICT(rel_path,target_cid) DO UPDATE SET "
                        "target_path=excluded.target_path,state='pending',size=excluded.size,action='replace',method='',attempts=0,progress=0,last_error='',updated_at=excluded.updated_at",
                        (rel, target_cid, target_path, item["size"], now(), now()),
                    )
                    record_item(rel, target_rel, item["size"], "pending", "待覆盖上传：" + changed_reason)
                    pending += 1
                    continue
                if conflict_reason or changed_reason:
                    reason = conflict_reason or (changed_reason + "，已按覆盖规则跳过")
                    conn.execute(
                        "INSERT INTO jobs(rel_path,target_cid,target_path,state,size,action,method,last_error,created_at,updated_at) "
                        "VALUES(?,?,?,'conflict',?,'','',?,?,?) ON CONFLICT(rel_path,target_cid) DO UPDATE SET "
                        "target_path=excluded.target_path,state='conflict',size=excluded.size,action='',method='',last_error=excluded.last_error,updated_at=excluded.updated_at",
                        (rel, target_cid, target_path, item["size"], reason, now(), now()),
                    )
                    record_item(rel, target_rel, item["size"], "conflict", reason)
                    conflicts += 1
                    continue
                match = matches.get(rel)
                if match and not conflict_reason:
                    _cloud_rel, detail = match
                    action = action_by_rel.get(rel)
                    if _cloud_rel != target_rel and action is None:
                        reason = "云端缺少文件 ID，无法安全改名或移动"
                        conn.execute(
                            "INSERT INTO jobs(rel_path,target_cid,target_path,state,size,action,method,last_error,created_at,updated_at) "
                            "VALUES(?,?,?,'conflict',?,'','',?,?,?) ON CONFLICT(rel_path,target_cid) DO UPDATE SET "
                            "target_path=excluded.target_path,state='conflict',size=excluded.size,action='',method='',last_error=excluded.last_error,updated_at=excluded.updated_at",
                            (rel, target_cid, target_path, item["size"], reason, now(), now()),
                        )
                        record_item(rel, target_rel, item["size"], "conflict", reason)
                        conflicts += 1
                        continue
                    if action and config["advanced"]["dry_run"]:
                        detail = "演练：计划将云端路径整理为本地路径（" + detail + "）"
                    if done and done["state"] in {"pending", "failed", "conflict"}:
                        conn.execute(
                            "DELETE FROM jobs WHERE rel_path=? AND target_cid=? AND target_path=?",
                            (rel, target_cid, target_path),
                        )
                    record_item(rel, target_rel, item["size"], "skipped", detail)
                    skipped += 1
                    continue
                if done and done["state"] in {"pending", "uploading", "failed"}:
                    if done["state"] == "failed":
                        conn.execute(
                            "UPDATE jobs SET state='pending',progress=0,action='',last_error='',updated_at=? "
                            "WHERE rel_path=? AND target_cid=? AND target_path=?",
                            (now(), rel, target_cid, target_path),
                        )
                    record_item(rel, target_rel, item["size"], "pending", "待上传")
                    pending += 1
                    continue
                conn.execute(
                    "INSERT INTO jobs(rel_path,target_cid,target_path,state,size,action,method,created_at,updated_at) "
                    "VALUES(?,?,?,'pending',?,'','',?,?) ON CONFLICT(rel_path,target_cid) DO UPDATE SET "
                    "target_path=excluded.target_path,state='pending',size=excluded.size,action='',method='',attempts=0,progress=0,last_error='',updated_at=excluded.updated_at",
                    (rel, target_cid, target_path, item["size"], now(), now()),
                )
                record_item(rel, target_rel, item["size"], "pending", "待上传")
                pending += 1
            delete_paths: list[str] = []
            cloud_extra = 0
            protected = {
                (item["rel_path"] if preserve else PurePosixPath(item["rel_path"]).name)
                for item in local
            } | matched_cloud
            for cloud_rel in sorted(cloud_files):
                if incremental_scope or cloud_rel in protected:
                    continue
                cloud_extra += 1
                if config["policies"]["remote_delete"]:
                    delete_paths.append(join_target_path(target_path, cloud_rel))
                    detail = "云端多出，待删除"
                else:
                    detail = "云端多出（未开启删除策略，仅忽略，不下载）"
                conn.execute(
                    "INSERT INTO compare_items(rel_path,target_rel,size,status,detail,updated_at) VALUES(?,?,?,?,?,?)",
                    (cloud_rel, cloud_rel, int(cloud_files[cloud_rel][0]), "cloud_extra", detail, timestamp),
                )
        return pending, skipped, conflicts, delete_paths, cloud_extra, len(matches), actions

    async def ensure_directories(self, jobs: list[dict[str, Any]], target_path: str) -> None:
        if not self.db.get_config()["storage"]["preserve_tree"]:
            return
        paths: set[str] = set()
        for job in jobs:
            self._check_control()
            parent = PurePosixPath(job["rel_path"]).parent
            if parent.as_posix() == ".":
                continue
            current: list[str] = []
            for part in parent.parts:
                current.append(part)
                paths.add(join_target_path(target_path, "/".join(current)))
        if paths:
            await self.storage.ensure_directories(sorted(paths))

    async def _set_job(self, job_id: int, **values: Any) -> None:
        keys = {"state", "attempts", "progress", "cloud_fid", "rclone_job_id", "action", "method", "last_error", "updated_at"}
        sets = ",".join(f"{key}=?" for key in values if key in keys)
        params = [values[key] for key in values if key in keys]
        if sets:
            with self.db.transaction() as conn:
                conn.execute(f"UPDATE jobs SET {sets} WHERE id=?", [*params, job_id])

    async def _poll_upload(self, job: dict[str, Any], remote_id: str, started: float) -> dict[str, Any]:
        while True:
            self._check_control()
            await asyncio.sleep(max(1.0, min(5.0, self.monitor.suggested_interval())))
            status = await self.storage.job_status(remote_id)
            transferred = status.get("bytes")
            if isinstance(transferred, (int, float)) and transferred > 0:
                await self._set_job(job["id"], progress=min(95, max(job.get("progress", 0) or 0, float(transferred) / max(1, job["size"]) * 100)), updated_at=now())
            if status.get("finished"):
                if status.get("success"):
                    return status
                raise CloudError(str(status.get("error") or "storage 上传任务失败"))
            if time.monotonic() - started > 24 * 3600:
                raise CloudError("storage 上传任务等待超过 24 小时")

    async def upload_job(self, job: dict[str, Any]) -> None:
        config = self.db.get_config()
        target_path = normalize_target_path(job.get("target_path") or "/")
        target_rel = job["rel_path"] if config["storage"]["preserve_tree"] else PurePosixPath(job["rel_path"]).name
        remote_path = join_target_path(target_path, target_rel)
        action = str(job.get("action") or "")
        await self._set_job(job["id"], state="uploading", progress=5, last_error="", updated_at=now())
        if action == "replace":
            try:
                deleted = await self.storage.delete_paths([remote_path])
                self.db.log("INFO", f"覆盖上传：已删除云端同名文件 {deleted} 个（任务 ID {job['id']}）")
            except (AuthRequired, RateLimited):
                raise
            except CloudError as exc:
                self.db.log("WARNING", f"覆盖上传删除旧文件失败，任务 ID {job['id']}：{self.storage.sanitize(exc)}")
                raise CloudError("覆盖上传前删除云端同名文件失败") from exc
        remote_id = await self.storage.upload(
            job["rel_path"],
            remote_path,
            stage=config["advanced"]["stage_before_upload"],
            part_size_mb=config["advanced"]["part_size_mb"],
            source_subdir=str(config["storage"].get("local_root") or "/"),
        )
        if not remote_id:
            raise CloudError("storage 上传响应缺少 job_id")
        self._active_job = {"id": job["id"], "rclone_job_id": remote_id}
        self.active_job_id = job["id"]
        final_status: dict[str, Any] = {}
        try:
            await self._set_job(job["id"], rclone_job_id=remote_id, progress=5, updated_at=now())
            final_status = await self._poll_upload(job, remote_id, time.monotonic())
        except (asyncio.CancelledError, CloudError) as exc:
            if (self.stop_requested or isinstance(exc, asyncio.CancelledError)) and self._active_job is not None:
                try:
                    await self.storage.cancel_upload(remote_id)
                except CloudError as cancel_error:
                    self.db.log("WARNING", f"取消 storage 上传任务失败：{self.storage.sanitize(cancel_error)}")
            raise
        finally:
            self._active_job = None
            self.active_job_id = None
        if final_status.get("rapid"):
            method = "秒传"
        elif final_status.get("resumed"):
            method = "断点续传"
        else:
            method = "上传"
        if action == "replace":
            method = "覆盖·" + method
        await self._set_job(job["id"], state="done", progress=100, cloud_fid="", action="", method=method, last_error="", updated_at=now())
        self.db.increment_uploads()
        self.db.log("INFO", f"上传完成（{method}）：任务 ID {job['id']}")

    async def run_cycle(self, *, manual: bool = False, only_rel: str | None = None, reserved: bool = False) -> None:
        if self.busy and not reserved:
            return
        self.busy = True
        run_id: int | None = None
        done = skipped = failed = conflicts = todo = 0
        message = ""
        auth_failure = False
        deferred = False
        try:
            await self._wait_for_resume()
            config = self.db.get_config()
            schedule = config["schedule"]
            limits = config["limits"]
            target_path = normalize_target_path(config["storage"]["target_path"])
            jobs = self.db.next_jobs(target_path, only_rel=only_rel)
            if not jobs:
                return
            counts = self.db.job_counts()
            todo = len(jobs)
            conflicts = counts.get("conflict", 0)
            try:
                await self.monitor.wait_ready()
                account = await self.storage.account()
            except (AuthRequired, RateLimited, CloudError) as exc:
                error_text = self.storage.sanitize(exc)
                self.db.log("WARNING", f"同步前检查未通过：{error_text}")
                return
            if not account.get("configured") or not account.get("connected"):
                self.db.log("WARNING", "同步前检查未通过：115 账号未授权或未连接")
                return
            run_id = self.db.create_run()
            self.run_id = run_id
            self.db.update_run(run_id, scanned=self.db.total_files(), todo=todo, skipped=skipped, cloud_count=0)
            if only_rel:
                self.db.log("INFO", f"立即同步指定文件：{PurePosixPath(only_rel).name}")
            if not config["advanced"]["dry_run"]:
                await self.ensure_directories(jobs, target_path)
            max_run = int(limits.get("max_uploads_per_run") or 0)
            max_day = int(limits.get("max_uploads_per_day") or 0)
            for job in jobs:
                self._check_control()
                if max_run and done >= max_run:
                    message = f"已达到单轮上传上限 {max_run}"
                    deferred = True
                    break
                if max_day and self.db.uploads_today() >= max_day:
                    message = f"已达到每日上传上限 {max_day}"
                    deferred = True
                    break
                budget_wait = self.monitor.budget.wait_seconds()
                if budget_wait > 0:
                    message = f"已达到统一请求预算，约 {int(budget_wait)} 秒后继续上传"
                    deferred = True
                    break
                if self._next_upload_at > 0 and not only_rel:
                    remaining_wait = self._next_upload_at - time.monotonic()
                    if remaining_wait > 0:
                        self.db.log("INFO", f"等待 {remaining_wait:.1f} 秒后上传下一个文件（遵守接口调用间隔）")
                        await self._wait(remaining_wait)
                    self._next_upload_at = 0
                try:
                    await self.monitor.wait_ready()
                except CloudError as exc:
                    message = f"暂停上传：{self.storage.sanitize(exc)}"
                    deferred = True
                    self.db.log("WARNING", f"本轮暂停上传：{self.storage.sanitize(exc)}")
                    break
                if config["advanced"]["dry_run"]:
                    await self._set_job(job["id"], state="done", progress=100, last_error="演练模式，未实际上传", updated_at=now())
                    done += 1
                else:
                    success = False
                    for attempt in range(limits["retry_max"] + 1):
                        await self._wait_for_resume()
                        await self._set_job(job["id"], state="uploading", attempts=attempt + 1, updated_at=now())
                        try:
                            await self.monitor.wait_ready()
                            await self.upload_job(job)
                            self.storage.invalidate_snapshot()
                            success = True
                            done += 1
                            break
                        except (AuthRequired, RateLimited):
                            raise
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:
                            error_text = self.storage.sanitize(exc)
                            self.db.log("WARNING", f"上传失败（{attempt + 1}/{limits['retry_max'] + 1}），任务 ID {job['id']}：{error_text}")
                            await self._set_job(job["id"], last_error=error_text, updated_at=now())
                            if attempt < limits["retry_max"]:
                                await self._wait(2 ** attempt)
                    if not success:
                        failed += 1
                        await self._set_job(job["id"], state="failed", progress=0, last_error="超过最大重试次数", updated_at=now())
                if run_id is not None:
                    self.db.update_run(run_id, done=done, failed=failed)
                if only_rel:
                    self._next_upload_at = 0.0
                else:
                    self._next_upload_at = time.monotonic() + self._upload_wait_seconds(schedule, limits)
            if not message:
                message = "同步完成"
        except asyncio.CancelledError:
            if run_id is not None:
                self.db.update_run(run_id, status="cancelled", finished_at=now(), done=done, failed=failed, message="服务停止")
            raise
        except BudgetExceeded as exc:
            message = str(exc)
            deferred = True
            self.db.log("INFO", message)
        except (AuthRequired, RateLimited) as exc:
            failed += 1
            message = str(exc)
            if isinstance(exc, AuthRequired):
                auth_failure = True
            if isinstance(exc, RateLimited):
                self.monitor.penalize(message, classified=True)
            self.db.log("ERROR", message)
        except Exception as exc:
            message = str(exc)
            if "停止" in message or "暂停" in message:
                if run_id is not None:
                    self.db.update_run(run_id, status="cancelled" if "停止" in message else "paused", finished_at=now(), done=done, failed=failed, message=message)
                message = ""
            else:
                failed += 1
                self.db.log("ERROR", f"同步失败：{exc}")
        finally:
            if run_id is not None and message:
                status = "failed" if failed else "completed"
                self.db.update_run(run_id, status=status, finished_at=now(), done=done, failed=failed, message=message)
                if not deferred or failed:
                    self._notify_run(status, todo, done, failed, skipped, conflicts, message, auth_failure)
            self.run_id = None
            self.active_job_id = None
            self.busy = False

    def _notify_run(self, status: str, todo: int, done: int, failed: int, skipped: int, conflicts: int, message: str, auth_failure: bool) -> None:
        try:
            summary = f"待处理 {todo}，完成 {done}，失败 {failed}，跳过 {skipped}，冲突 {conflicts}；{message}"
            if status == "completed":
                event, title = "success", "115 本地文件同步器 同步完成"
            elif auth_failure:
                event, title = "auth_expired", "115 本地文件同步器 授权失效，请重新扫码"
            else:
                event, title = "failure", "115 本地文件同步器 同步失败"
            task = asyncio.create_task(notify.send(self.db, event, title, summary))
            self._cancel_tasks.add(task)
            task.add_done_callback(self._cancel_tasks.discard)
        except RuntimeError:
            pass

    def stats(self) -> dict[str, Any]:
        counts = self.db.job_counts()
        last_run = self.db.last_run()
        if last_run:
            last_run["message"] = re.sub(r"(?:[A-Za-z]:[\\/]|/)[^\s，。；：、\"'<>]+", "[路径]", str(last_run.get("message") or ""))
        last_compare = self.db.last_compare_task()
        if last_compare:
            last_compare["message"] = re.sub(r"(?:[A-Za-z]:[\\/]|/)[^\s，。；：、\"'<>]+", "[路径]", str(last_compare.get("message") or ""))
        if self._compare_progress and last_compare and self._compare_progress.get("task_id") == last_compare.get("id"):
            last_compare.update(self._compare_progress)
        return {
            "running": self.busy, "paused": self.paused, "run_id": self.run_id,
            "total_files": self.db.total_files(),
            "pending": counts.get("pending", 0), "uploading": counts.get("uploading", 0),
            "done": counts.get("done", 0), "failed": counts.get("failed", 0),
            "conflict": counts.get("conflict", 0), "uploaded_today": self.db.uploads_today(),
            "last_run": last_run, "disk": self.storage.disk,
            "compare_running": self.compare_busy, "compare_queued": self.compare_queued,
            "compare": {
                "running": self.compare_busy, "queued": self.compare_queued,
                "task_id": self.compare_task_id, "last": last_compare,
            },
        }
