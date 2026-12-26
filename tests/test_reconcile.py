import tempfile
import unittest
from unittest.mock import patch

from app.access_budget import AccessBudget, BudgetExceeded
from app.cloud115 import CloudError
from app.db import Database
from app.sync import SyncService


class FakeStorage:
    def __init__(self):
        self.hashes = {"a.mp4": ("abc", 3)}
        self.actions = []
        self.fail_rename = False
        self.invalidated = 0

    def sanitize(self, value):
        return str(value)

    async def hash_file(self, rel_path):
        size, sha1 = self.hashes[rel_path]
        return {"size": size, "sha1": sha1}

    async def ensure_directories(self, paths):
        self.actions.append(("mkdir", paths))

    async def rename_file(self, file_id, target_path):
        self.actions.append(("rename", file_id, target_path))
        if self.fail_rename:
            raise CloudError("mock rename failed")
        return {"ok": True}

    async def move_file(self, file_id, target_path):
        self.actions.append(("move", file_id, target_path))
        return {"ok": True}

    def invalidate_snapshot(self):
        self.invalidated += 1


class FakeMonitor:
    async def wait_ready(self):
        return None


class ReconcileTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Database(self.tmp.name)
        self.storage = FakeStorage()
        self.service = SyncService(self.db, self.storage, FakeMonitor())
        self.local = [{"rel_path": "a.mp4", "target_cid": "0", "size": 3, "sha1": "abc", "mtime": 0}]

    def tearDown(self):
        self.tmp.cleanup()

    async def plan(self, cloud, local=None):
        return await self.service.plan(
            self.local if local is None else local, cloud, "0", "/",
            cloud_ids={"old/a.mp4": "123", "old/b.mp4": "124", "b.mp4": "125"},
        )

    async def test_same_path_hash_match_skips(self):
        pending, skipped, conflicts, _deletes, _extra, _dups, actions = await self.plan({"a.mp4": (3, "abc")})
        self.assertEqual((pending, skipped, conflicts), (0, 1, 0))
        self.assertEqual(actions, [])
        self.assertEqual(self.db.next_jobs("/"), [])

    async def test_different_name_same_hash_plans_rename(self):
        pending, skipped, conflicts, _deletes, _extra, _dups, actions = await self.plan({"b.mp4": (3, "abc")})
        self.assertEqual((pending, skipped, conflicts), (0, 1, 0))
        self.assertEqual(actions[0]["action"], "rename")
        self.assertEqual(actions[0]["file_id"], "125")

    async def test_different_dir_same_name_plans_move(self):
        _pending, _skipped, _conflicts, _deletes, _extra, _dups, actions = await self.plan({"old/a.mp4": (3, "abc")})
        self.assertEqual(actions[0]["action"], "move")
        self.assertEqual(actions[0]["file_id"], "123")

    async def test_hash_mismatch_never_matches(self):
        pending, skipped, conflicts, _deletes, _extra, _dups, actions = await self.plan({"a.mp4": (3, "def")})
        self.assertEqual((pending, skipped, conflicts), (0, 0, 1))
        self.assertEqual(actions, [])

    async def test_missing_hash_never_matches(self):
        self.local[0]["sha1"] = ""
        self.storage.hashes["a.mp4"] = ("", 3)
        pending, skipped, conflicts, _deletes, _extra, _dups, actions = await self.plan({"a.mp4": (3, "abc")})
        self.assertEqual((pending, skipped, conflicts), (0, 0, 1))
        self.assertEqual(actions, [])

    async def test_multiple_same_content_cloud_files_conflict(self):
        pending, skipped, conflicts, _deletes, _extra, _dups, actions = await self.plan(
            {"old/a.mp4": (3, "abc"), "old/b.mp4": (3, "abc")}
        )
        self.assertEqual((pending, skipped, conflicts), (0, 0, 1))
        self.assertEqual(actions, [])

    async def test_ai_cannot_override_hash(self):
        config = self.db.get_config()
        config["ai"].update({"enabled": True, "compare_match": True, "base_url": "http://example", "model": "m", "api_key": "k"})
        self.db.save_config(config)

        async def fake_match(_ai, items):
            return {int(item["id"]): 0 for item in items}

        with patch("app.sync.ai_assistant.match_duplicates", fake_match):
            pending, skipped, conflicts, _deletes, _extra, _dups, actions = await self.plan({"old/a.mp4": (3, "def")})
        self.assertEqual((pending, skipped, conflicts), (1, 0, 0))
        self.assertEqual(actions, [])

    async def test_rename_success_invalidates_and_marks_done(self):
        _pending, _skipped, _conflicts, _deletes, _extra, _dups, actions = await self.plan({"b.mp4": (3, "abc")})
        applied, failed = await self.service._apply_reconcile_actions(actions, "0", "/")
        self.assertEqual((applied, failed), (1, 0))
        self.assertIn(("rename", "125", "/a.mp4"), self.storage.actions)
        self.assertGreater(self.storage.invalidated, 0)

    async def test_rename_failure_blocks_duplicate_upload(self):
        self.storage.fail_rename = True
        _pending, _skipped, _conflicts, _deletes, _extra, _dups, actions = await self.plan({"b.mp4": (3, "abc")})
        applied, failed = await self.service._apply_reconcile_actions(actions, "0", "/")
        self.assertEqual((applied, failed), (0, 1))
        self.assertEqual(self.db.get_job("a.mp4", "/", "0")["state"], "conflict")

    async def test_same_path_skip_deletes_stale_job_instead_of_fake_done(self):
        with self.db.transaction() as conn:
            conn.execute(
                "INSERT INTO jobs(rel_path,target_cid,target_path,state,size,created_at,updated_at) "
                "VALUES('a.mp4','0','/','pending',3,'now','now')"
            )
        pending, skipped, conflicts, *_ = await self.plan({"a.mp4": (3, "abc")})
        self.assertEqual((pending, skipped, conflicts), (0, 1, 0))
        self.assertIsNone(self.db.get_job("a.mp4", "/", "0"))
        self.assertEqual(self.db.job_counts().get("done", 0), 0)

    async def test_duplicate_skip_deletes_stale_job_instead_of_fake_done(self):
        with self.db.transaction() as conn:
            conn.execute(
                "INSERT INTO jobs(rel_path,target_cid,target_path,state,size,created_at,updated_at) "
                "VALUES('a.mp4','0','/','pending',3,'now','now')"
            )
        _pending, skipped, _conflicts, _deletes, _extra, _dups, actions = await self.plan({"b.mp4": (3, "abc")})
        self.assertEqual(skipped, 1)
        self.assertTrue(actions)
        self.assertIsNone(self.db.get_job("a.mp4", "/", "0"))
        self.assertEqual(self.db.job_counts().get("done", 0), 0)

    async def test_directory_rows_carry_local_cloud_compare_fields(self):
        await self.service.plan(
            [], {}, "0", "/",
            local_directories={"localdir"},
            cloud_directories={"clouddir", "clouddir/sub"},
            cloud_directory_ids={"clouddir": "42", "clouddir/sub": "43"},
        )
        rows = {row["rel_path"]: row for row in self.db.compare_directory_items()}
        self.assertEqual(rows["localdir"]["local_exists"], 1)
        self.assertEqual(rows["localdir"]["cloud_exists"], 0)
        self.assertEqual(rows["clouddir"]["cloud_exists"], 1)
        self.assertEqual(rows["clouddir"]["cloud_id"], "42")
        self.assertEqual(rows["clouddir"]["cloud_subdirs"], 1)



class AccessBudgetTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Database(self.tmp.name)
        self.budget = AccessBudget(self.db)
        config = self.db.get_config()
        config["health"]["request_budget_per_hour"] = 2
        config["health"]["request_budget_per_day"] = 3
        self.db.save_config(config)

    def tearDown(self):
        self.tmp.cleanup()

    def test_shared_hourly_limit_includes_pending_reservations(self):
        config = self.db.get_config()
        config["health"]["request_budget_per_hour"] = 2
        config["health"]["request_budget_per_day"] = 3
        self.db.save_config(config)
        first = self.budget.reserve_request("/v1/scan", now=10000)
        second = self.budget.reserve_request("/v1/upload", now=10001)
        with self.assertRaises(BudgetExceeded) as raised:
            self.budget.reserve_request("/v1/cloud-list", now=10002)
        self.assertAlmostEqual(raised.exception.wait_seconds, 3598)
        self.assertEqual(self.budget.wait_seconds(now=10002), 3598)
        self.assertIsNotNone(first)
        self.assertIsNotNone(second)

    def test_completed_and_reserved_requests_share_daily_limit(self):
        config = self.db.get_config()
        config["health"]["request_budget_per_hour"] = 3
        config["health"]["request_budget_per_day"] = 3
        self.db.save_config(config)
        self.budget.record("success", "/v1/account")
        self.budget.reserve_request("/v1/scan")
        self.budget.reserve_request("/v1/upload")
        with self.assertRaises(BudgetExceeded):
            self.budget.reserve_request("/v1/cloud-list")

    def test_local_scan_events_do_not_consume_budget(self):
        self.db.set_meta("access_budget", {"events": [
            {"t": 10000, "outcome": "success", "operation": "/v1/scan"},
            {"t": 10001, "outcome": "success", "operation": "/v1/cloud-list"},
        ]})
        budget = AccessBudget(self.db)
        result = budget.snapshot(self.db.get_config(), now=10002)
        self.assertEqual(result["hourly_used"], 1)

    def test_settled_reservation_counts_once(self):
        reservation_id = self.budget.reserve_request("/v1/upload", now=30000)
        self.budget.settle_reservation(reservation_id, outcome="success")
        self.assertEqual(self.budget.snapshot(self.db.get_config())["hourly_used"], 1)
        config = self.db.get_config()
        config["health"]["request_budget_per_hour"] = 1
        config["health"]["request_budget_per_day"] = 1
        self.db.save_config(config)
        with self.assertRaises(BudgetExceeded):
            self.budget.reserve_request("/v1/scan")


class CompareResultTests(unittest.TestCase):
    def test_clear_results_preserves_completed_jobs(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Database(tmp)
            with db.transaction() as conn:
                conn.execute("INSERT INTO compare_items(rel_path,status,updated_at) VALUES('a.mp4','pending','now')")
                conn.execute("INSERT INTO compare_directories(rel_path,status,updated_at) VALUES('a','local_only','now')")
                conn.execute("INSERT INTO jobs(rel_path,target_cid,target_path,state,created_at,updated_at) VALUES('a.mp4','0','/','pending','now','now')")
                conn.execute("INSERT INTO jobs(rel_path,target_cid,target_path,state,created_at,updated_at) VALUES('b.mp4','0','/','done','now','now')")
            result = db.clear_compare_results()
            self.assertEqual(result, {"removed_items": 1, "removed_directories": 1, "removed_jobs": 1})
            self.assertEqual(db.compare_result_items("/", "0"), [])
            self.assertEqual(db.compare_directory_items(), [])
            self.assertEqual(db.get_job("b.mp4", "/", "0")["state"], "done")


if __name__ == "__main__":
    unittest.main()
