import asyncio
import tempfile
import time
import unittest
from unittest.mock import AsyncMock

from app.config import validate_config
from app.db import Database
from app.sync import SyncService


class FakeMonitor:
    def __init__(self):
        self.budget = type("Budget", (), {"wait_seconds": lambda self: 0})()

    async def wait_ready(self):
        return None

    def suggested_interval(self):
        return 1


class EventStorage:
    def __init__(self):
        self.scan_result = {"files": [], "deleted": [], "disk": {}, "full": False, "watcher_ready": True}
        self.snapshots = {}
        self.snapshot_calls = []
        self.delete_calls = []
        self.watch_result = {"version": 1, "paths": [], "full_required": False, "watcher_ready": True}

    def sanitize(self, value):
        return str(value)

    async def scan(self, *args, **kwargs):
        return self.scan_result

    async def snapshot(self, path, **kwargs):
        self.snapshot_calls.append(path)
        return self.snapshots.get(path, {"files": [], "directories": []})

    async def delete_paths(self, paths):
        self.delete_calls.append(paths)
        return len(paths)

    async def hash_file(self, rel_path):
        return {"size": 3, "sha1": "abc"}

    def invalidate_snapshot(self):
        pass

    async def watch(self, **kwargs):
        return self.watch_result


class EventSyncTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Database(self.tmp.name)
        self.storage = EventStorage()
        self.service = SyncService(self.db, self.storage, FakeMonitor())
        self.service._last_full_scan_at = time.time()

    def tearDown(self):
        self.tmp.cleanup()

    async def test_incremental_reads_only_changed_parent(self):
        self.storage.scan_result["files"] = [{"rel_path": "show/a.mp4", "size": 3, "mtime": 1, "sha1": "abc"}]
        self.storage.snapshots["/show"] = {"files": [{"path": "a.mp4", "size": 3, "sha1": "abc"}], "directories": []}
        result = await self.service.run_compare()
        self.assertEqual(self.storage.snapshot_calls, ["/show"])
        self.assertEqual(result["todo"], 0)
        self.assertEqual(self.db.next_jobs("/"), [])

    async def test_incremental_duplicate_waits_for_full_calibration(self):
        self.storage.scan_result["files"] = [{"rel_path": "show/a.mp4", "size": 3, "mtime": 1, "sha1": "abc"}]
        self.storage.snapshots["/show"] = {"files": [{"path": "b.mp4", "size": 3, "sha1": "abc", "file_id": "9"}], "directories": []}
        result = await self.service.run_compare()
        self.assertEqual(result["conflicts"], 1)
        self.assertEqual(self.db.get_job("show/a.mp4", "/", "0")["state"], "conflict")
        self.assertEqual(self.db.next_jobs("/"), [])

    async def test_filtered_change_never_reads_cloud(self):
        config = self.db.get_config()
        config["filters"]["include_paths"] = ["allowed"]
        self.db.save_config(config)
        self.storage.scan_result["files"] = [{"rel_path": "ignored/a.mp4", "size": 3, "mtime": 1, "sha1": "abc"}]
        result = await self.service.run_compare()
        self.assertEqual(self.storage.snapshot_calls, [])
        self.assertEqual(result["changed"], False)
        self.assertEqual(self.db.next_jobs("/"), [])

    async def test_local_delete_keeps_cloud_by_default(self):
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO files(rel_path,size,mtime,sha1,preid) VALUES('a.mp4',3,1,'abc','')")
            conn.execute("INSERT INTO jobs(rel_path,target_cid,target_path,state,size,created_at,updated_at) VALUES('a.mp4','0','/','pending',3,'now','now')")
        self.storage.scan_result["deleted"] = ["a.mp4"]
        result = await self.service.run_compare()
        self.assertEqual(self.storage.delete_calls, [])
        self.assertEqual(self.storage.snapshot_calls, [])
        self.assertEqual(result["changed"], True)
        self.assertIsNone(self.db.get_job("a.mp4", "/", "0"))

    async def test_remote_delete_requires_opt_in(self):
        config = self.db.get_config()
        config["policies"]["remote_delete"] = True
        self.db.save_config(config)
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO files(rel_path,size,mtime,sha1,preid) VALUES('a.mp4',3,1,'abc','')")
        self.storage.scan_result["deleted"] = ["a.mp4"]
        await self.service.run_compare()
        self.assertEqual(self.storage.delete_calls, [["/a.mp4"]])

    async def test_auto_upload_off_does_not_consume_queue(self):
        config = self.db.get_config()
        config["schedule"]["auto_upload"] = False
        self.db.save_config(config)
        self.service.run_cycle = AsyncMock()
        await self.service.start()
        self.service.trigger.set()
        await asyncio.sleep(0.05)
        self.service.run_cycle.assert_not_awaited()
        await self.service.close()

    async def test_idle_waits_on_watch_instead_of_scanning(self):
        config = self.db.get_config()
        config["schedule"]["auto_upload"] = False
        self.db.save_config(config)
        self.service._pending_full = False
        self.service.run_compare = AsyncMock()
        async def waiting_watch(**kwargs):
            await asyncio.sleep(30)

        watch = AsyncMock(side_effect=waiting_watch)
        self.storage.watch = watch

        await self.service.start()
        await asyncio.sleep(0.1)
        watch.assert_awaited()
        self.assertEqual(watch.await_args.kwargs["timeout"], 25)
        self.service.run_compare.assert_not_awaited()
        await self.service.close()

    async def test_snapshot_streams_cloud_progress(self):
        polls = 0
        seen_phase = []

        async def snapshot(path, **kwargs):
            await asyncio.sleep(1.05)
            return {"files": [], "directories": []}

        async def snapshot_progress(progress_id):
            nonlocal polls
            polls += 1
            return {
                "directories": polls, "files": polls * 2, "pending": 3, "running": True,
                "live_paths": [{"kind": "云端文件", "path": f"/Video/test-{polls}.mp4"}],
            }

        original_update = self.db.update_compare_progress

        def capture(task_id, progress, phase):
            seen_phase.append((progress, phase))
            return original_update(task_id, progress, phase)

        self.storage.snapshot = snapshot
        self.storage.snapshot_progress = snapshot_progress
        self.db.update_compare_progress = capture
        result = await self.service._snapshot_with_progress(1, "/", 100, use_cache=False)
        self.assertEqual(result["files"], [])
        self.assertGreaterEqual(polls, 1)
        self.assertTrue(any("读取云端目录" in phase for _, phase in seen_phase))
        self.assertTrue(self.service._compare_progress["current_path"].startswith("/Video/test-"))
        self.assertEqual(self.service._compare_progress["live_paths"][0]["kind"], "云端文件")

    async def test_idle_upload_worker_yields_with_empty_queue(self):
        self.service._pending_full = False
        self.service.run_cycle = AsyncMock()

        async def waiting_watch(**kwargs):
            await asyncio.sleep(30)

        self.storage.watch = AsyncMock(side_effect=waiting_watch)
        await self.service.start()
        await asyncio.wait_for(asyncio.sleep(0), timeout=0.5)
        await self.service.close()

    async def test_manual_upload_still_runs_when_auto_off(self):
        config = self.db.get_config()
        config["schedule"]["auto_upload"] = False
        self.db.save_config(config)
        self.service.run_cycle = AsyncMock()
        await self.service.start()
        await self.service.start_now()
        for _ in range(20):
            if self.service.run_cycle.await_count:
                break
            await asyncio.sleep(0.01)
        self.service.run_cycle.assert_awaited_once()
        self.assertTrue(self.service.run_cycle.await_args.kwargs["manual"])
        await self.service.close()

    async def test_startup_requires_full_calibration(self):
        self.assertTrue(self.service._pending_full)
        self.service._pending_full = False
        self.service._last_full_scan_at = 0
        config = self.db.get_config()
        config["schedule"]["full_scan_hours"] = 0
        self.assertFalse(self.service._full_scan_due(config["schedule"]))

    def test_legacy_schedule_is_removed_and_upload_choice_preserved(self):
        config = self.db.get_config()
        config["schedule"].update({"enabled": True, "mode": "daily", "daily_time": "03:30", "scan_poll_seconds": 30, "auto_upload": False})
        clean = validate_config(config)
        self.assertEqual(set(clean["schedule"]), {"watch_enabled", "auto_reconcile", "auto_upload", "full_scan_hours", "event_debounce_seconds"})
        self.assertFalse(clean["schedule"]["auto_upload"])
        missing = dict(config)
        missing["schedule"] = {"watch_enabled": True}
        self.assertTrue(validate_config(missing)["schedule"]["auto_upload"])


if __name__ == "__main__":
    unittest.main()
