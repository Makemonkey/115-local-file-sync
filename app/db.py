from __future__ import annotations

import json
import os
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .config import DEFAULT_CONFIG, AppConfig, data_dir, validate_config


def now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


class Database:
    def __init__(self, path: str | None = None):
        directory = Path(path or data_dir())
        directory.mkdir(parents=True, exist_ok=True)
        self.path = str(directory / "sync115.db")
        self._lock = threading.RLock()
        if Path(self.path).exists():
            os.chmod(self.path, 0o600)
        with self.connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS auth (
                    id INTEGER PRIMARY KEY CHECK(id=1), client_id TEXT NOT NULL,
                    access_token TEXT NOT NULL, refresh_token TEXT NOT NULL,
                    expires_at REAL NOT NULL, kicked INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS files (
                    rel_path TEXT PRIMARY KEY, size INTEGER NOT NULL,
                    mtime REAL NOT NULL, sha1 TEXT NOT NULL DEFAULT '',
                    preid TEXT NOT NULL DEFAULT ''
                );
                CREATE TABLE IF NOT EXISTS cloud_files (
                    target_path TEXT NOT NULL, target_cid TEXT NOT NULL, rel_path TEXT NOT NULL,
                    size INTEGER NOT NULL, sha1 TEXT NOT NULL DEFAULT '', file_id TEXT NOT NULL DEFAULT '', snapshot_path TEXT NOT NULL DEFAULT '/',
                    PRIMARY KEY(target_path,target_cid,rel_path)
                );
                CREATE TABLE IF NOT EXISTS cloud_directories (
                    target_path TEXT NOT NULL, target_cid TEXT NOT NULL, rel_path TEXT NOT NULL,
                    cloud_id TEXT NOT NULL DEFAULT '', PRIMARY KEY(target_path,target_cid,rel_path)
                );
                CREATE TABLE IF NOT EXISTS jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    rel_path TEXT NOT NULL, target_cid TEXT NOT NULL,
                    target_path TEXT NOT NULL DEFAULT '',
                    state TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                    progress REAL NOT NULL DEFAULT 0, cloud_fid TEXT NOT NULL DEFAULT '',
                    rclone_job_id TEXT NOT NULL DEFAULT '',
                    action TEXT NOT NULL DEFAULT '', method TEXT NOT NULL DEFAULT '',
                    last_error TEXT NOT NULL DEFAULT '', size INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                    UNIQUE(rel_path, target_cid)
                );
                CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state, id);
                CREATE TABLE IF NOT EXISTS runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, status TEXT NOT NULL,
                    started_at TEXT NOT NULL, finished_at TEXT NOT NULL DEFAULT '',
                    scanned INTEGER NOT NULL DEFAULT 0, cloud_count INTEGER NOT NULL DEFAULT 0,
                    todo INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0,
                    skipped INTEGER NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0,
                    message TEXT NOT NULL DEFAULT ''
                );
                CREATE TABLE IF NOT EXISTS logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, time TEXT NOT NULL,
                    level TEXT NOT NULL, message TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS counters (
                    day TEXT PRIMARY KEY, uploads INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS compare_tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, status TEXT NOT NULL,
                    mode TEXT NOT NULL DEFAULT '', started_at TEXT NOT NULL,
                    finished_at TEXT NOT NULL DEFAULT '', scanned INTEGER NOT NULL DEFAULT 0,
                    changed_files INTEGER NOT NULL DEFAULT 0, deleted INTEGER NOT NULL DEFAULT 0,
                    cloud_count INTEGER NOT NULL DEFAULT 0, todo INTEGER NOT NULL DEFAULT 0,
                    skipped INTEGER NOT NULL DEFAULT 0, conflicts INTEGER NOT NULL DEFAULT 0,
                    delete_cloud INTEGER NOT NULL DEFAULT 0, message TEXT NOT NULL DEFAULT '',
                    progress REAL NOT NULL DEFAULT 0, progress_done INTEGER NOT NULL DEFAULT 0,
                    progress_total INTEGER NOT NULL DEFAULT 0, phase TEXT NOT NULL DEFAULT ''
                );
                CREATE TABLE IF NOT EXISTS compare_items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, rel_path TEXT NOT NULL,
                    target_rel TEXT NOT NULL DEFAULT '', size INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT '', detail TEXT NOT NULL DEFAULT '',
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_compare_items_status ON compare_items(status, rel_path);
                CREATE TABLE IF NOT EXISTS compare_directories (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, rel_path TEXT NOT NULL,
                    status TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '',
                    updated_at TEXT NOT NULL,
                    local_exists INTEGER NOT NULL DEFAULT 0, cloud_exists INTEGER NOT NULL DEFAULT 0,
                    cloud_id TEXT NOT NULL DEFAULT '', local_files INTEGER NOT NULL DEFAULT 0,
                    cloud_files INTEGER NOT NULL DEFAULT 0, cloud_subdirs INTEGER NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS idx_compare_directories_status ON compare_directories(status, rel_path);
                """
            )
            cloud_columns = {row["name"] for row in conn.execute("PRAGMA table_info(cloud_files)")}
            if "snapshot_path" not in cloud_columns:
                conn.execute("ALTER TABLE cloud_files ADD COLUMN snapshot_path TEXT NOT NULL DEFAULT '/'")
            columns = {row["name"] for row in conn.execute("PRAGMA table_info(jobs)")}
            if "target_path" not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN target_path TEXT NOT NULL DEFAULT ''")
            if "rclone_job_id" not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN rclone_job_id TEXT NOT NULL DEFAULT ''")
            if "action" not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN action TEXT NOT NULL DEFAULT ''")
            if "method" not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN method TEXT NOT NULL DEFAULT ''")
            compare_columns = {row["name"] for row in conn.execute("PRAGMA table_info(compare_tasks)")}
            if "progress" not in compare_columns:
                conn.execute("ALTER TABLE compare_tasks ADD COLUMN progress REAL NOT NULL DEFAULT 0")
            if "progress_done" not in compare_columns:
                conn.execute("ALTER TABLE compare_tasks ADD COLUMN progress_done INTEGER NOT NULL DEFAULT 0")
            if "progress_total" not in compare_columns:
                conn.execute("ALTER TABLE compare_tasks ADD COLUMN progress_total INTEGER NOT NULL DEFAULT 0")
            if "phase" not in compare_columns:
                conn.execute("ALTER TABLE compare_tasks ADD COLUMN phase TEXT NOT NULL DEFAULT ''")
            directory_columns = {row["name"] for row in conn.execute("PRAGMA table_info(compare_directories)")}
            for name, definition in (
                ("local_exists", "INTEGER NOT NULL DEFAULT 0"),
                ("cloud_exists", "INTEGER NOT NULL DEFAULT 0"),
                ("cloud_id", "TEXT NOT NULL DEFAULT ''"),
                ("local_files", "INTEGER NOT NULL DEFAULT 0"),
                ("cloud_files", "INTEGER NOT NULL DEFAULT 0"),
                ("cloud_subdirs", "INTEGER NOT NULL DEFAULT 0"),
            ):
                if name not in directory_columns:
                    conn.execute(f"ALTER TABLE compare_directories ADD COLUMN {name} {definition}")
            conn.execute("UPDATE jobs SET target_path='/' WHERE target_path=''")
            row = conn.execute("SELECT value FROM meta WHERE key='config'").fetchone()
            if row:
                raw = json.loads(row["value"])
                storage = raw.setdefault("storage", {})
                if "target_path" not in storage:
                    storage["target_path"] = DEFAULT_CONFIG["storage"]["target_path"]
                if "incremental_enabled" not in storage:
                    storage["incremental_enabled"] = DEFAULT_CONFIG["storage"]["incremental_enabled"]
                if not conn.execute("SELECT 1 FROM meta WHERE key='migrated_video_filter'").fetchone():
                    filters = raw.setdefault("filters", {})
                    if not filters.get("include_extensions"):
                        filters["include_extensions"] = list(DEFAULT_CONFIG["filters"]["include_extensions"])
                    conn.execute("INSERT INTO meta(key,value) VALUES('migrated_video_filter','1')")
                if not conn.execute("SELECT 1 FROM meta WHERE key='migrated_full_scan_default_v0121'").fetchone():
                    schedule = raw.setdefault("schedule", {})
                    if int(schedule.get("full_scan_hours", 0) or 0) == 24:
                        schedule["full_scan_hours"] = 0
                    conn.execute("INSERT INTO meta(key,value) VALUES('migrated_full_scan_default_v0121','1')")
                clean = validate_config(raw)
                conn.execute(
                    "UPDATE meta SET value=? WHERE key='config'",
                    (json.dumps(clean, ensure_ascii=False),),
                )
            else:
                conn.execute(
                    "INSERT INTO meta(key,value) VALUES('config',?)",
                    (json.dumps(AppConfig().to_dict(), ensure_ascii=False),),
                )

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA foreign_keys=ON")
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock, self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise

    def get_meta(self, key: str, default: Any = None) -> Any:
        with self._lock, self.connect() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else default

    def set_meta(self, key: str, value: Any) -> None:
        with self.transaction() as conn:
            conn.execute(
                "INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, json.dumps(value, ensure_ascii=False)),
            )

    def get_config(self) -> dict[str, Any]:
        with self._lock, self.connect() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key='config'").fetchone()
        return validate_config(json.loads(row["value"]))

    def save_config(self, config: dict[str, Any]) -> dict[str, Any]:
        clean = validate_config(config)
        with self.transaction() as conn:
            conn.execute(
                "INSERT INTO meta(key,value) VALUES('config',?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (json.dumps(clean, ensure_ascii=False),),
            )
        return clean

    def get_auth(self) -> dict[str, Any] | None:
        with self._lock, self.connect() as conn:
            row = conn.execute("SELECT * FROM auth WHERE id=1").fetchone()
        return dict(row) if row else None

    def save_auth(self, auth: dict[str, Any]) -> None:
        with self.transaction() as conn:
            conn.execute(
                "INSERT INTO auth(id,client_id,access_token,refresh_token,expires_at,kicked,updated_at) "
                "VALUES(1,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET "
                "client_id=excluded.client_id,access_token=excluded.access_token,"
                "refresh_token=excluded.refresh_token,expires_at=excluded.expires_at,"
                "kicked=excluded.kicked,updated_at=excluded.updated_at",
                (
                    auth["client_id"], auth["access_token"], auth["refresh_token"],
                    float(auth["expires_at"]), int(auth.get("kicked", False)), now(),
                ),
            )

    def clear_auth(self) -> None:
        with self.transaction() as conn:
            conn.execute("DELETE FROM auth WHERE id=1")

    def log(self, level: str, message: str) -> None:
        with self.transaction() as conn:
            conn.execute("INSERT INTO logs(time,level,message) VALUES(?,?,?)", (now(), level, message[:4000]))
            conn.execute("DELETE FROM logs WHERE id NOT IN (SELECT id FROM logs ORDER BY id DESC LIMIT 5000)")

    def logs(self, limit: int = 200) -> list[dict[str, Any]]:
        with self._lock, self.connect() as conn:
            rows = conn.execute("SELECT * FROM logs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [dict(row) for row in rows]

    def create_run(self) -> int:
        with self.transaction() as conn:
            cur = conn.execute("INSERT INTO runs(status,started_at) VALUES('running',?)", (now(),))
            return int(cur.lastrowid)

    def update_run(self, run_id: int, **values: Any) -> None:
        allowed = {"status", "finished_at", "scanned", "cloud_count", "todo", "done", "skipped", "failed", "message"}
        assignments = ",".join(f"{key}=?" for key in values if key in allowed)
        params = [values[key] for key in values if key in allowed]
        if assignments:
            with self.transaction() as conn:
                conn.execute(f"UPDATE runs SET {assignments} WHERE id=?", [*params, run_id])

    def last_run(self) -> dict[str, Any] | None:
        with self._lock, self.connect() as conn:
            row = conn.execute("SELECT * FROM runs ORDER BY id DESC LIMIT 1").fetchone()
        return dict(row) if row else None

    def create_compare_task(self, mode: str = "") -> int:
        with self.transaction() as conn:
            cur = conn.execute(
                "INSERT INTO compare_tasks(status,mode,started_at) VALUES('running',?,?)", (mode, now())
            )
            return int(cur.lastrowid)

    def update_compare_task(self, task_id: int, **values: Any) -> None:
        allowed = {
            "status", "mode", "finished_at", "scanned", "changed_files", "deleted",
            "cloud_count", "todo", "skipped", "conflicts", "delete_cloud", "message",
            "progress", "progress_done", "progress_total", "phase",
        }
        assignments = ",".join(f"{key}=?" for key in values if key in allowed)
        params = [values[key] for key in values if key in allowed]
        if assignments:
            with self.transaction() as conn:
                conn.execute(f"UPDATE compare_tasks SET {assignments} WHERE id=?", [*params, task_id])

    def update_compare_progress(
        self, task_id: int, progress: float, phase: str = "", done: int = 0, total: int = 0,
    ) -> None:
        self.update_compare_task(
            task_id, progress=max(0.0, min(100.0, float(progress))), phase=phase,
            progress_done=int(done), progress_total=int(total),
        )

    def last_compare_task(self) -> dict[str, Any] | None:
        with self._lock, self.connect() as conn:
            row = conn.execute("SELECT * FROM compare_tasks ORDER BY id DESC LIMIT 1").fetchone()
        return dict(row) if row else None

    def compare_tasks(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock, self.connect() as conn:
            rows = conn.execute("SELECT * FROM compare_tasks ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [dict(row) for row in rows]

    def compare_result_items(self, target_path: str, target_cid: str, limit: int = 2000) -> list[dict[str, Any]]:
        order = (
            "CASE COALESCE(j.state, ci.status) WHEN 'uploading' THEN 0 WHEN 'pending' THEN 1 "
            "WHEN 'conflict' THEN 2 WHEN 'failed' THEN 3 WHEN 'cloud_extra' THEN 4 "
            "WHEN 'completed' THEN 5 ELSE 6 END, ci.rel_path"
        )
        with self._lock, self.connect() as conn:
            rows = conn.execute(
                "SELECT ci.rel_path,ci.target_rel,ci.size,ci.status AS compare_status,ci.detail,"
                "ci.updated_at AS compared_at,j.state AS job_state,j.progress,j.last_error,"
                "j.method,j.updated_at AS job_updated_at "
                "FROM compare_items ci LEFT JOIN jobs j ON j.rel_path=ci.rel_path "
                "AND j.target_path=? AND j.target_cid=? "
                f"ORDER BY {order} LIMIT ?",
                (target_path, target_cid, limit),
            ).fetchall()
        return [dict(row) for row in rows]

    def compare_result_counts(self) -> dict[str, int]:
        with self._lock, self.connect() as conn:
            rows = conn.execute("SELECT status,COUNT(*) AS count FROM compare_items GROUP BY status").fetchall()
        return {row["status"]: int(row["count"]) for row in rows}

    def compare_directory_items(self, limit: int = 20000) -> list[dict[str, Any]]:
        with self._lock, self.connect() as conn:
            rows = conn.execute(
                "SELECT rel_path,status,detail,updated_at,local_exists,cloud_exists,cloud_id,"
                "local_files,cloud_files,cloud_subdirs FROM compare_directories "
                "ORDER BY CASE status WHEN 'local_only' THEN 0 ELSE 1 END,rel_path LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(row) for row in rows]

    def compare_directory_counts(self) -> dict[str, int]:
        with self._lock, self.connect() as conn:
            rows = conn.execute("SELECT status,COUNT(*) AS count FROM compare_directories GROUP BY status").fetchall()
        return {row["status"]: int(row["count"]) for row in rows}

    def delete_compare_directories(self, rel_paths: list[str]) -> int:
        if not rel_paths:
            return 0
        removed = 0
        with self.transaction() as conn:
            for rel_path in rel_paths:
                cur = conn.execute("DELETE FROM compare_directories WHERE rel_path=?", (rel_path,))
                removed += int(cur.rowcount)
        return removed

    def remove_compare_item(self, rel_path: str, target_path: str, target_cid: str) -> dict[str, int]:
        with self.transaction() as conn:
            job = conn.execute(
                "SELECT id,state FROM jobs WHERE rel_path=? AND target_cid=? AND target_path=?",
                (rel_path, target_cid, target_path),
            ).fetchone()
            if job and job["state"] == "uploading":
                raise ValueError("该文件正在上传中，暂时不能移除")
            item_cur = conn.execute("DELETE FROM compare_items WHERE rel_path=?", (rel_path,))
            job_cur = conn.execute(
                "DELETE FROM jobs WHERE rel_path=? AND target_cid=? AND target_path=? "
                "AND state IN ('pending','conflict','failed')",
                (rel_path, target_cid, target_path),
            )
            rows = conn.execute("SELECT status,COUNT(*) AS count FROM compare_items GROUP BY status").fetchall()
            counts = {row["status"]: int(row["count"]) for row in rows}
            task = conn.execute("SELECT id FROM compare_tasks ORDER BY id DESC LIMIT 1").fetchone()
            if task:
                conn.execute(
                    "UPDATE compare_tasks SET todo=?,skipped=?,conflicts=?,delete_cloud=? WHERE id=?",
                    (counts.get("pending", 0), counts.get("skipped", 0), counts.get("conflict", 0), counts.get("cloud_extra", 0), task["id"]),
                )
        return {"removed_items": int(item_cur.rowcount), "removed_jobs": int(job_cur.rowcount)}

    def clear_compare_results(self) -> dict[str, int]:
        with self.transaction() as conn:
            item_cur = conn.execute("DELETE FROM compare_items")
            directory_cur = conn.execute("DELETE FROM compare_directories")
            job_cur = conn.execute(
                "DELETE FROM jobs WHERE state IN ('pending','conflict','failed')"
            )
            conn.execute(
                "UPDATE compare_tasks SET todo=0,skipped=0,conflicts=0,delete_cloud=0"
            )
        return {
            "removed_items": int(item_cur.rowcount),
            "removed_directories": int(directory_cur.rowcount),
            "removed_jobs": int(job_cur.rowcount),
        }

    def get_job(self, rel_path: str, target_path: str, target_cid: str) -> dict[str, Any] | None:
        with self._lock, self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM jobs WHERE rel_path=? AND target_cid=? AND target_path=?",
                (rel_path, target_cid, target_path),
            ).fetchone()
        return dict(row) if row else None

    def reset_job(self, job_id: int) -> None:
        with self.transaction() as conn:
            conn.execute(
                "UPDATE jobs SET state='pending',attempts=0,progress=0,rclone_job_id='',action='',method='',last_error='',updated_at=? "
                "WHERE id=? AND state IN ('failed','pending')",
                (now(), job_id),
            )

    def pending_job_count(self, target_path: str) -> int:
        with self._lock, self.connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM jobs WHERE target_path=? AND state='pending'", (target_path,)
            ).fetchone()
        return int(row[0]) if row else 0

    def jobs(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock, self.connect() as conn:
            rows = conn.execute("SELECT * FROM jobs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [dict(row) for row in rows]

    def job_counts(self) -> dict[str, int]:
        with self._lock, self.connect() as conn:
            rows = conn.execute("SELECT state,COUNT(*) AS count FROM jobs GROUP BY state").fetchall()
        return {row["state"]: row["count"] for row in rows}

    def total_files(self) -> int:
        with self._lock, self.connect() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM files").fetchone()[0])

    def increment_uploads(self, count: int = 1) -> None:
        day = datetime.now().astimezone().date().isoformat()
        with self.transaction() as conn:
            conn.execute("INSERT INTO counters(day,uploads) VALUES(?,?) ON CONFLICT(day) DO UPDATE SET uploads=uploads+?", (day, count, count))

    def uploads_today(self) -> int:
        day = datetime.now().astimezone().date().isoformat()
        with self._lock, self.connect() as conn:
            row = conn.execute("SELECT uploads FROM counters WHERE day=?", (day,)).fetchone()
        return int(row["uploads"]) if row else 0

    def cloud_baseline_ready(self, target_path: str, target_cid: str) -> bool:
        key = f"cloud_baseline:{target_path}:{target_cid}"
        with self._lock, self.connect() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        if row and row["value"] == "1":
            return True
        with self._lock, self.connect() as conn:
            legacy = conn.execute("SELECT 1 FROM cloud_directories WHERE target_path=? AND target_cid=? LIMIT 1", (target_path, target_cid)).fetchone()
            files = conn.execute("SELECT 1 FROM cloud_files WHERE target_path=? AND target_cid=? LIMIT 1", (target_path, target_cid)).fetchone()
        return legacy is not None or files is not None

    @staticmethod
    def _cloud_rel(snapshot_path: str, item: dict[str, Any]) -> str:
        from pathlib import PurePosixPath

        base = PurePosixPath(snapshot_path.strip("/"))
        rel = PurePosixPath(str(item.get("path") or item.get("rel_path") or "").strip("/"))
        return (base / rel).as_posix() if str(base) != "." else rel.as_posix()

    def replace_cloud_baseline(self, target_path: str, target_cid: str, snapshot_path: str, files: list[dict[str, Any]], directories: list[dict[str, Any]]) -> None:
        with self.transaction() as conn:
            conn.execute("DELETE FROM cloud_files WHERE target_path=? AND target_cid=?", (target_path, target_cid))
            conn.execute("DELETE FROM cloud_directories WHERE target_path=? AND target_cid=?", (target_path, target_cid))
            conn.executemany("INSERT INTO cloud_files(target_path,target_cid,rel_path,size,sha1,file_id,snapshot_path) VALUES(?,?,?,?,?,?,?)", [(target_path, target_cid, self._cloud_rel("", item), int(item.get("size") or 0), str(item.get("sha1") or ""), str(item.get("file_id") or item.get("fid") or ""), snapshot_path) for item in files])
            conn.executemany("INSERT INTO cloud_directories(target_path,target_cid,rel_path,cloud_id) VALUES(?,?,?,?)", [(target_path, target_cid, self._cloud_rel("", item), str(item.get("cid") or item.get("id") or "")) for item in directories])
            conn.execute("INSERT INTO meta(key,value) VALUES(?, '1') ON CONFLICT(key) DO UPDATE SET value='1'", (f"cloud_baseline:{target_path}:{target_cid}",))

    def apply_cloud_directory(self, target_path: str, target_cid: str, snapshot_path: str, files: list[dict[str, Any]], directories: list[dict[str, Any]]) -> None:
        from pathlib import PurePosixPath

        scope_rel = PurePosixPath(snapshot_path.strip("/"))
        prefix = "" if str(scope_rel) == "." else scope_rel.as_posix()
        with self.transaction() as conn:
            old_dirs = conn.execute("SELECT rel_path FROM cloud_directories WHERE target_path=? AND target_cid=?", (target_path, target_cid)).fetchall()
            for row in old_dirs:
                rel = str(row["rel_path"])
                if (not prefix and rel) or rel == prefix or rel.startswith(prefix + "/"):
                    conn.execute("DELETE FROM cloud_directories WHERE target_path=? AND target_cid=? AND rel_path=?", (target_path, target_cid, rel))
            old_files = conn.execute("SELECT rel_path FROM cloud_files WHERE target_path=? AND target_cid=?", (target_path, target_cid)).fetchall()
            for row in old_files:
                rel = str(row["rel_path"])
                if not prefix or rel == prefix or rel.startswith(prefix + "/"):
                    conn.execute("DELETE FROM cloud_files WHERE target_path=? AND target_cid=? AND rel_path=?", (target_path, target_cid, rel))
            conn.executemany("INSERT INTO cloud_files(target_path,target_cid,rel_path,size,sha1,file_id,snapshot_path) VALUES(?,?,?,?,?,?,?)", [(target_path, target_cid, self._cloud_rel(prefix, item), int(item.get("size") or 0), str(item.get("sha1") or ""), str(item.get("file_id") or item.get("fid") or ""), snapshot_path) for item in files])
            if prefix:
                conn.execute("INSERT OR REPLACE INTO cloud_directories(target_path,target_cid,rel_path,cloud_id) VALUES(?,?,?,?)", (target_path, target_cid, prefix, ""))
            conn.executemany("INSERT INTO cloud_directories(target_path,target_cid,rel_path,cloud_id) VALUES(?,?,?,?)", [(target_path, target_cid, self._cloud_rel(prefix, item), str(item.get("cid") or item.get("id") or "")) for item in directories])
            conn.execute("INSERT INTO meta(key,value) VALUES(?, '1') ON CONFLICT(key) DO UPDATE SET value='1'", (f"cloud_baseline:{target_path}:{target_cid}",))

    def all_files(self) -> list[dict[str, Any]]:
        with self._lock, self.connect() as conn:
            rows = conn.execute("SELECT rel_path,size,mtime,sha1,preid FROM files ORDER BY rel_path").fetchall()
        return [dict(row) for row in rows]

    def replace_files(self, files: list[dict[str, Any]], target_path: str) -> bool:
        new_map = {item["rel_path"]: (int(item["size"]), float(item["mtime"]), str(item.get("sha1") or "")) for item in files}
        with self.transaction() as conn:
            old_rows = conn.execute("SELECT rel_path,size,mtime,sha1 FROM files").fetchall()
            old_map = {row["rel_path"]: (int(row["size"]), float(row["mtime"]), str(row["sha1"] or "")) for row in old_rows}
            conn.execute("DELETE FROM files")
            conn.executemany(
                "INSERT INTO files(rel_path,size,mtime,sha1,preid) VALUES(:rel_path,:size,:mtime,:sha1,:preid)",
                files,
            )
            conn.execute(
                "DELETE FROM jobs WHERE target_path=? AND state IN ('pending','conflict') "
                "AND rel_path NOT IN (SELECT rel_path FROM files)", (target_path,),
            )
        return new_map != old_map

    def apply_file_changes(self, changed: list[dict[str, Any]], deleted: list[str], target_path: str) -> tuple[bool, list[str]]:
        changed_any = False
        deleted_present: list[str] = []
        with self.transaction() as conn:
            for item in changed:
                old = conn.execute("SELECT size,mtime,sha1 FROM files WHERE rel_path=?", (item["rel_path"],)).fetchone()
                new_tuple = (int(item["size"]), float(item["mtime"]), str(item.get("sha1") or ""))
                if old is None or (int(old["size"]), float(old["mtime"]), str(old["sha1"] or "")) != new_tuple:
                    changed_any = True
                conn.execute(
                    "INSERT INTO files(rel_path,size,mtime,sha1,preid) VALUES(:rel_path,:size,:mtime,:sha1,:preid) "
                    "ON CONFLICT(rel_path) DO UPDATE SET size=excluded.size,mtime=excluded.mtime,sha1=excluded.sha1,preid=excluded.preid",
                    item,
                )
            for rel_path in deleted:
                row = conn.execute("SELECT 1 FROM files WHERE rel_path=?", (rel_path,)).fetchone()
                if row:
                    deleted_present.append(rel_path)
                    changed_any = True
                conn.execute("DELETE FROM files WHERE rel_path=?", (rel_path,))
                conn.execute(
                    "DELETE FROM jobs WHERE rel_path=? AND target_path=? AND state IN ('pending','failed','conflict')",
                    (rel_path, target_path),
                )
        return changed_any, deleted_present

    def get_file_hash(self, rel_path: str, size: int, mtime: float) -> str:
        with self._lock, self.connect() as conn:
            row = conn.execute("SELECT size,mtime,sha1 FROM files WHERE rel_path=?", (rel_path,)).fetchone()
        if not row or not row["sha1"] or int(row["size"]) != int(size):
            return ""
        if mtime and abs(float(row["mtime"]) - float(mtime)) > 1.0:
            return ""
        return str(row["sha1"])

    def upsert_file_hash(self, rel_path: str, sha1: str, preid: str = "") -> None:
        with self.transaction() as conn:
            conn.execute("UPDATE files SET sha1=?,preid=? WHERE rel_path=?", (sha1, preid, rel_path))

    def next_jobs(self, target_path: str, only_rel: str | None = None) -> list[dict[str, Any]]:
        with self._lock, self.connect() as conn:
            if only_rel:
                rows = conn.execute(
                    "SELECT j.*,f.mtime FROM jobs j LEFT JOIN files f ON f.rel_path=j.rel_path "
                    "WHERE j.target_path=? AND j.state='pending' AND j.rel_path=? LIMIT 1",
                    (target_path, only_rel),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT j.*,f.mtime FROM jobs j LEFT JOIN files f ON f.rel_path=j.rel_path "
                    "WHERE j.target_path=? AND j.state='pending' ORDER BY j.id LIMIT 1000", (target_path,)
                ).fetchall()
        return [dict(row) for row in rows]

    def retry_jobs(self) -> int:
        with self.transaction() as conn:
            cur = conn.execute(
                "UPDATE jobs SET state='pending',attempts=0,progress=0,method='',last_error='',updated_at=? "
                "WHERE state IN ('failed','conflict')", (now(),),
            )
            return int(cur.rowcount)

    def clear_jobs(self, state: str = "done") -> int:
        if state not in {"done", "failed", "conflict", "all"}:
            raise ValueError("无效的任务状态")
        with self.transaction() as conn:
            if state == "all":
                cur = conn.execute("DELETE FROM jobs WHERE state != 'uploading'")
            else:
                cur = conn.execute("DELETE FROM jobs WHERE state=?", (state,))
            return int(cur.rowcount)
