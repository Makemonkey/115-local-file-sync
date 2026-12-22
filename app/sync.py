from __future__ import annotations

import asyncio
import random
import re
import time
import unicodedata
from datetime import datetime, timedelta
from pathlib import PurePosixPath
from typing import Any

from . import ai_assistant, notify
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
        self._last_full_scan_at = float(self.db.get_meta("last_full_scan_at", 0) or 0)
        self._watcher_ready = False
        self.compare_trigger = asyncio.Event()
        self.compare_busy = False
        self.compare_queued = False
        self.compare_task_id: int | None = None
        self.compare_worker: asyncio.Task | None = None
        self._compare_progress: dict[str, Any] | None = None
        self._next_upload_at = 0.0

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

    async def request_compare(self) -> dict[str, Any]:
        if self.busy or self.compare_busy:
            self.compare_queued = True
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
                schedule = config["schedule"]
                manual = False
                if self.trigger.is_set():
                    self.trigger.clear()
                    manual = True
                if not schedule.get("enabled"):
                    if not manual:
                        await self.trigger.wait()
                        continue
                    while self.compare_busy:
                        await asyncio.sleep(0.5)
                    await self.run_cycle(manual=True)
                    continue
                if not manual:
                    allowed, wait_seconds = self._window_allowed(schedule)
                    if not allowed:
                        try:
                            await asyncio.wait_for(self.trigger.wait(), timeout=max(1.0, min(wait_seconds, 3600.0)))
                            self.trigger.clear()
                            manual = True
                        except asyncio.TimeoutError:
                            continue
                while self.compare_busy and not self.stop_requested:
                    await asyncio.sleep(0.5)
                if self.stop_requested:
                    continue
                await self.run_cycle(manual=manual)
                if self.stop_requested:
                    continue
                schedule = self.db.get_config()["schedule"]
                if schedule.get("enabled"):
                    allowed, _ = self._window_allowed(schedule)
                    if allowed:
                        try:
                            await asyncio.wait_for(self.trigger.wait(), timeout=5.0)
                            self.trigger.clear()
                        except asyncio.TimeoutError:
                            pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.db.log("ERROR", f"同步调度器异常：{self.storage.sanitize(exc)}")
                await asyncio.sleep(max(10, self.monitor.suggested_interval()))

    async def _compare_loop(self) -> None:
        while True:
            try:
                config = self.db.get_config()
                schedule = config["schedule"]
                manual = False
                if self.compare_trigger.is_set():
                    self.compare_trigger.clear()
                    manual = True
                if not manual:
                    if not schedule.get("compare_enabled"):
                        await self.compare_trigger.wait()
                        continue
                    allowed, wait_seconds = self._compare_window_allowed(schedule)
                    if not allowed:
                        try:
                            await asyncio.wait_for(
                                self.compare_trigger.wait(),
                                timeout=max(1.0, min(wait_seconds, 3600.0)),
                            )
                        except asyncio.TimeoutError:
                            pass
                        continue
                while self.busy:
                    self.compare_queued = True
                    await asyncio.sleep(0.5)
                self.compare_queued = False
                await self.run_compare(manual=manual)
                if self.compare_trigger.is_set():
                    continue
                schedule = self.db.get_config()["schedule"]
                if schedule.get("compare_enabled"):
                    allowed, _ = self._compare_window_allowed(schedule)
                    if allowed:
                        poll_seconds = max(5, int(schedule.get("scan_poll_seconds") or 30))
                        try:
                            await asyncio.wait_for(self.compare_trigger.wait(), timeout=float(poll_seconds))
                        except asyncio.TimeoutError:
                            pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.db.log("ERROR", f"比对调度器异常：{self.storage.sanitize(exc)}")
                await asyncio.sleep(max(10, self.monitor.suggested_interval()))

    @staticmethod
    def _parse_clock(value: Any, fallback: tuple[int, int]) -> tuple[int, int]:
        try:
            hour_text, minute_text = str(value).split(":", 1)
            hour, minute = int(hour_text), int(minute_text)
            if 0 <= hour <= 23 and 0 <= minute <= 59:
                return hour, minute
        except (ValueError, AttributeError, TypeError):
            pass
        return fallback

    @classmethod
    def _window_allowed_for(cls, schedule: dict[str, Any], prefix: str = "", current: datetime | None = None) -> tuple[bool, float]:
        if not schedule.get(prefix + "window_enabled"):
            return True, 0.0
        start_hour, start_minute = cls._parse_clock(schedule.get(prefix + "window_start"), (1, 0))
        end_hour, end_minute = cls._parse_clock(schedule.get(prefix + "window_end"), (7, 0))
        start_total = start_hour * 60 + start_minute
        end_total = end_hour * 60 + end_minute
        if start_total == end_total:
            return True, 0.0
        now = current or datetime.now().astimezone()
        now_total = now.hour * 60 + now.minute + now.second / 60.0 + now.microsecond / 60000000.0
        if start_total < end_total:
            if start_total <= now_total < end_total:
                return True, 0.0
            wait_minutes = (start_total - now_total) if now_total < start_total else (24 * 60 - now_total + start_total)
        else:
            if now_total >= start_total or now_total < end_total:
                return True, 0.0
            wait_minutes = start_total - now_total
        return False, max(1.0, wait_minutes * 60.0)

    @classmethod
    def _window_allowed(cls, schedule: dict[str, Any], current: datetime | None = None) -> tuple[bool, float]:
        return cls._window_allowed_for(schedule, "", current)

    @classmethod
    def _compare_window_allowed(cls, schedule: dict[str, Any], current: datetime | None = None) -> tuple[bool, float]:
        return cls._window_allowed_for(schedule, "compare_", current)

    @classmethod
    def _window_remaining_seconds(cls, schedule: dict[str, Any], current: datetime | None = None) -> float:
        if not schedule.get("window_enabled"):
            return 86400.0
        allowed, _ = cls._window_allowed(schedule, current)
        if not allowed:
            return 0.0
        start_hour, start_minute = cls._parse_clock(schedule.get("window_start"), (1, 0))
        end_hour, end_minute = cls._parse_clock(schedule.get("window_end"), (7, 0))
        start_total = start_hour * 60 + start_minute
        end_total = end_hour * 60 + end_minute
        if start_total == end_total:
            return 86400.0
        now = current or datetime.now().astimezone()
        now_total = now.hour * 60 + now.minute + now.second / 60.0 + now.microsecond / 60000000.0
        if start_total < end_total:
            return max(1.0, (end_total - now_total) * 60.0)
        if now_total >= start_total:
            return max(1.0, (24 * 60 - now_total + end_total) * 60.0)
        return max(1.0, (end_total - now_total) * 60.0)

    @staticmethod
    def _upload_wait_seconds(schedule: dict[str, Any], limits: dict[str, Any]) -> float:
        base = max(1.0, float(schedule.get("interval_minutes") or 60) * 60.0)
        percent = max(0.0, min(1.0, float(schedule.get("jitter_percent") or 0) / 100.0))
        low = base * (1.0 - percent)
        high = base * (1.0 + percent)
        delay = random.uniform(low, high)
        return max(delay, float(limits.get("min_interval_seconds") or 0))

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

    async def run_compare(self, *, manual: bool = False) -> dict[str, Any]:
        if self.compare_busy:
            return {"changed": False, "plan_needed": False, "deferred": ""}
        config = self.db.get_config()
        filters = config["filters"]
        schedule = config["schedule"]
        target_path = normalize_target_path(config["storage"]["target_path"])
        target_cid = config["storage"]["target_cid"]
        incremental_enabled = bool(config["storage"].get("incremental_enabled", True))
        full_scan_hours = int(schedule.get("full_scan_hours") or 0)
        force_full = manual or not incremental_enabled or self._last_full_scan_at <= 0 or (
            full_scan_hours > 0 and time.time() - self._last_full_scan_at >= full_scan_hours * 3600
        )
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
        try:
            result = await self.storage.scan(
                filters["exclude_extensions"],
                filters["exclude_dir_keywords"],
                str(config["storage"].get("local_root") or "/"),
                include_extensions=filters.get("include_extensions") or [],
                incremental=not force_full,
            )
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
        is_full = bool(result.get("full", True))
        scan_directories: set[str] = set()
        if is_full and isinstance(result.get("directories"), list):
            for item in result["directories"]:
                raw = item.get("rel_path") if isinstance(item, dict) else item
                rel = normalize_path(str(raw or ""))
                if rel in {"", "."} or rel.startswith("/") or ".." in PurePosixPath(rel).parts:
                    continue
                scan_directories.add(rel)
        changed_files = self._normalize_scan_files(result.get("files"))
        raw_deleted = result.get("deleted") if isinstance(result.get("deleted"), list) else []
        deleted_paths = [normalize_path(str(item)) for item in raw_deleted if str(item).strip()] if not is_full else []
        local_changed = False
        deleted_present: list[str] = []
        if is_full:
            local_changed = self.db.replace_files(changed_files, target_path)
            if force_full:
                self._last_full_scan_at = time.time()
                self.db.set_meta("last_full_scan_at", self._last_full_scan_at)
            plan_needed = bool(force_full or local_changed)
            scanned_count = len(changed_files)
        else:
            local_changed, deleted_present = self.db.apply_file_changes(changed_files, deleted_paths, target_path)
            if deleted_present:
                with self.db.transaction() as conn:
                    conn.executemany("DELETE FROM compare_items WHERE rel_path=?", [(rel,) for rel in deleted_present])
            plan_needed = bool(changed_files)
            scanned_count = self.db.total_files()
            if changed_files:
                self.db.log("INFO", f"增量扫描发现变化：新增或修改 {len(changed_files)} 个，本地删除 {len(deleted_present)} 个")
            elif deleted_present:
                self.db.log("INFO", f"增量扫描发现本地删除：{len(deleted_present)} 个文件已从待上传队列移除")
        record_needed = bool(force_full or manual or local_changed)
        if not record_needed:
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
            "task_id": task_id, "progress": 35.0, "progress_done": 0,
            "progress_total": 0, "phase": "读取云端目录",
        }
        self.db.update_compare_progress(task_id, 35, "读取云端目录")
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
            if deleted_present and not plan_needed and config["policies"]["remote_delete"] and not config["advanced"]["dry_run"]:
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
            if not plan_needed:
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
            local = self.db.all_files()
            snapshot = await self.storage.snapshot(target_path, max_directories=config["storage"]["max_cloud_folders"])
            raw_files = snapshot.get("files")
            raw_directories = snapshot.get("directories")
            if not isinstance(raw_files, list) or not isinstance(raw_directories, list):
                raise CloudError("storage 云端快照响应格式异常")
            cloud_files: dict[str, tuple[int, str]] = {}
            for item in raw_files:
                if not isinstance(item, dict):
                    continue
                rel = normalize_path(str(item.get("path") or ""))
                if rel in {"", "."}:
                    continue
                raw_path = str(item.get("path") or "").replace("\\", "/")
                prefix = target_path.rstrip("/")
                if prefix and (raw_path == prefix or raw_path.startswith(prefix + "/")):
                    rel = raw_path[len(prefix):].lstrip("/")
                elif target_path == "/":
                    rel = raw_path.lstrip("/")
                elif not raw_path.startswith("/") and raw_path.startswith(target_path.lstrip("/").rstrip("/") + "/"):
                    rel = raw_path[len(target_path.lstrip("/").rstrip("/")) + 1:]
                rel = normalize_path(rel)
                if rel in {"", "."} or rel.startswith("/") or ".." in PurePosixPath(rel).parts:
                    continue
                cloud_files[rel] = (int(item.get("size") or 0), str(item.get("sha1") or ""))
            cloud_directories: set[str] = set()
            for item in raw_directories:
                if not isinstance(item, dict):
                    continue
                raw_path = str(item.get("path") or "").replace("\\", "/")
                prefix = target_path.rstrip("/")
                if prefix and (raw_path == prefix or raw_path.startswith(prefix + "/")):
                    rel = raw_path[len(prefix):].lstrip("/")
                elif target_path == "/":
                    rel = raw_path.lstrip("/")
                elif not raw_path.startswith("/") and raw_path.startswith(target_path.lstrip("/").rstrip("/") + "/"):
                    rel = raw_path[len(target_path.lstrip("/").rstrip("/")) + 1:]
                rel = normalize_path(rel)
                if rel in {"", "."} or rel.startswith("/") or ".." in PurePosixPath(rel).parts:
                    continue
                cloud_directories.add(rel)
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
            todo, skipped, conflicts, delete_paths, cloud_extra, duplicates = await self.plan(
                local, cloud_files, target_cid, target_path, task_id=task_id,
                local_directories=local_directories, cloud_directories=cloud_directories,
            )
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
            message = f"{mode_label}与云端比对完成：本地 {len(local)} 个，云端 {len(cloud_files)} 个，待上传 {todo}，已存在或过滤 {skipped}，冲突 {conflicts}"
            if duplicates:
                message += f"（其中跨目录/改名识别 {duplicates} 个）"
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
                "scanned": len(local),
                "cloud_count": len(cloud_files),
                "todo": todo,
                "skipped": skipped,
                "conflicts": conflicts,
                "full_scan": is_full,
            })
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
            )
            self.db.log("ERROR", f"目录比对失败：{message}")
            compare_result["deferred"] = message
            return compare_result
        except Exception as exc:
            message = self.storage.sanitize(exc)
            self.db.update_compare_task(
                task_id, status="failed", finished_at=now(), scanned=scanned_count,
                changed_files=len(changed_files), deleted=len(deleted_present), message=message,
            )
            self.db.log("ERROR", f"目录比对失败：{message}")
            compare_result["deferred"] = message
            return compare_result
        finally:
            self.compare_busy = False
            self.compare_task_id = None
            self._compare_progress = None

    async def _match_cloud_duplicates(
        self,
        items: list[dict[str, Any]],
        cloud_files: dict[str, tuple[int, str]],
        exact_cloud: set[str],
        config: dict[str, Any],
    ) -> tuple[dict[str, tuple[str, str]], dict[str, int]]:
        matches: dict[str, tuple[str, str]] = {}
        stats = {"rule": 0, "ai": 0, "ai_skipped": 0, "ai_failed": 0}
        if not items:
            return matches, stats
        cloud_by_size: dict[int, list[str]] = {}
        for cloud_rel, (size, _sha1) in cloud_files.items():
            if cloud_rel in exact_cloud:
                continue
            cloud_by_size.setdefault(int(size), []).append(cloud_rel)
        for pool in cloud_by_size.values():
            pool.sort()
        used_cloud: set[str] = set()
        ai_groups: list[dict[str, Any]] = []
        for item in sorted(items, key=lambda value: str(value.get("rel_path") or "")):
            rel = str(item["rel_path"])
            pool = [cloud_rel for cloud_rel in cloud_by_size.get(int(item["size"]), []) if cloud_rel not in used_cloud]
            if not pool:
                continue
            local_name = PurePosixPath(rel).name
            exact = [cloud_rel for cloud_rel in pool if PurePosixPath(cloud_rel).name == local_name]
            picked = ""
            kind = ""
            if len(exact) == 1:
                picked, kind = exact[0], "文件名与大小相同，仅目录不同"
            else:
                local_norm, local_ext = _normalized_stem_key(rel)
                normalized: list[str] = []
                if local_norm:
                    for cloud_rel in pool:
                        cloud_norm, cloud_ext = _normalized_stem_key(cloud_rel)
                        if cloud_norm == local_norm and cloud_ext == local_ext:
                            normalized.append(cloud_rel)
                if len(normalized) == 1:
                    picked, kind = normalized[0], "目录或文件名格式不同，大小相同"
                else:
                    candidates = exact if len(exact) > 1 else (normalized if len(normalized) > 1 else pool)
                    ai_groups.append({"rel": rel, "size": int(item["size"]), "candidates": candidates[:8]})
                    continue
            used_cloud.add(picked)
            matches[rel] = (picked, f"云端已有相同文件（{kind}）：{picked}")
            stats["rule"] += 1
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
                        if rel in matches or cloud_rel in used_cloud:
                            continue
                        used_cloud.add(cloud_rel)
                        matches[rel] = (cloud_rel, f"AI 识别云端已有相同文件：{cloud_rel}")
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
    ) -> tuple[int, int, int, list[str], int, int]:
        config = self.db.get_config()
        preserve = config["storage"]["preserve_tree"]
        overwrite_policy = config["policies"]["overwrite_policy"]
        selected, filtered_out = self._select_files(local, config)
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
        directory_rows = [
            (rel, "local_only", "本地目录，云端不存在", timestamp)
            for rel in sorted(local_directories - cloud_directories)
        ] + [
            (rel, "cloud_only", "云端目录，本地不存在", timestamp)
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
        matches, _match_stats = await self._match_cloud_duplicates(match_candidates, cloud_files, exact_cloud, config)
        matched_cloud = {cloud_rel for cloud_rel, _detail in matches.values()}
        with self.db.transaction() as conn:
            conn.execute("DELETE FROM compare_items")
            conn.execute("DELETE FROM compare_directories")
            conn.executemany(
                "INSERT INTO compare_directories(rel_path,status,detail,updated_at) VALUES(?,?,?,?)",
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
                if target_rel not in target_owner or target_owner[target_rel] == rel:
                    target_owner[target_rel] = rel
                changed_reason = ""
                if target_rel in cloud_files and not conflict_reason:
                    cloud_size, cloud_sha1 = cloud_files[target_rel]
                    local_sha1 = str(item.get("sha1") or "")
                    if cloud_size != item["size"]:
                        changed_reason = "云端同名文件大小不同"
                    elif cloud_sha1 and local_sha1 and cloud_sha1.upper() != local_sha1.upper():
                        changed_reason = "云端同名文件内容哈希不同"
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
                    if done and done["state"] in {"pending", "failed", "conflict"}:
                        conn.execute(
                            "UPDATE jobs SET state='done',progress=100,action='',last_error='',updated_at=? "
                            "WHERE rel_path=? AND target_cid=? AND target_path=?",
                            (now(), rel, target_cid, target_path),
                        )
                    record_item(rel, target_rel, item["size"], "skipped", detail)
                    skipped += 1
                    continue
                if target_rel in cloud_files:
                    skipped += 1
                    if done and done["state"] in {"pending", "failed", "conflict"}:
                        conn.execute(
                            "UPDATE jobs SET state='done',progress=100,action='',last_error='',updated_at=? "
                            "WHERE rel_path=? AND target_cid=? AND target_path=?",
                            (now(), rel, target_cid, target_path),
                        )
                    record_item(rel, target_rel, item["size"], "skipped", "云端已存在")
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
                if cloud_rel in protected:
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
        return pending, skipped, conflicts, delete_paths, cloud_extra, len(matches)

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
                if not manual and schedule.get("enabled") and schedule.get("window_enabled"):
                    allowed, _ = self._window_allowed(schedule)
                    if not allowed:
                        message = "已离开运行时间窗，剩余任务等待下次开启"
                        deferred = True
                        break
                if max_run and done >= max_run:
                    message = f"已达到单轮上传上限 {max_run}"
                    deferred = True
                    break
                if max_day and self.db.uploads_today() >= max_day:
                    message = f"已达到每日上传上限 {max_day}"
                    deferred = True
                    break
                if self._next_upload_at > 0 and not only_rel:
                    remaining_wait = self._next_upload_at - time.monotonic()
                    if remaining_wait > 0:
                        if not manual and schedule.get("enabled") and schedule.get("window_enabled"):
                            remaining_window = self._window_remaining_seconds(schedule)
                            if remaining_window <= remaining_wait:
                                message = "已到达运行时间窗末尾，剩余任务等待下次开启"
                                deferred = True
                                break
                        minutes = max(1, int(round(remaining_wait / 60.0)))
                        self.db.log("INFO", f"等待约 {minutes} 分钟后上传下一个文件（间隔 {schedule.get('interval_minutes')} 分钟，随机浮动 ±{schedule.get('jitter_percent')}%）")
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
