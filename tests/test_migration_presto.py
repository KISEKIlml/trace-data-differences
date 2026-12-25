"""Exercise the migration transport with no live CLI or network requests."""

import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from trace_onesql import OneSQL
from trace_presto import MigrationPresto
from trace_queue import Ready, TraceQueue


HOST = "presto.example.invalid"
CLUSTER = f"https://{HOST}:443"
QID = "20300101_000000_00001_demo1"
OLD = "7" * 32


def response(rows=(), token=None, error=None, qid=QID):
    page = {"id": qid, "stats": {"state": "RUNNING" if token else "FINISHED"},
            "columns": [{"name": "x"}], "data": [[v] for v in rows]}
    if token:
        page["nextUri"] = f"http://node.example.invalid/v1/statement/executing/{qid}/{token}?slug=private"
    if error:
        page["error"] = {"errorName": error, "message": "rejected"}
    return Mock(status=200, read=Mock(return_value=json.dumps(page).encode()))


class MigrationPrestoTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = patch.object(Path, "home", return_value=Path(tmp.name))
        home.start()
        self.addCleanup(home.stop)
        self.root = Path.home() / "example/batch"
        self.root.mkdir(parents=True)
        cfg = patch.dict(os.environ, TRACE_PRESTO_ROOT=str(self.root.parent), TRACE_PRESTO_HOST=HOST)
        cfg.start()
        self.addCleanup(cfg.stop)
        self.driver = OneSQL(sys.executable)
        user = patch.object(MigrationPresto, "_user", return_value="local.reader")
        user.start()
        self.addCleanup(user.stop)
        self.driver.quota_root = self.root / "slots"
        self.driver._run = Mock(side_effect=AssertionError("unexpected OneSQL fallback"))
        network = patch("trace_presto.http.client.HTTPSConnection")
        self.connect = network.start()
        self.addCleanup(network.stop)
        self.conn = self.connect.return_value
        self.request = Ready("direct", "alpha", "SELECT 1 AS x", "p", "v1")
        self.key = ("alpha", "direct")

    def queue(self):
        return TraceQueue(self.root, self.driver, poll=0.005)

    def test_pages_and_resume_without_second_post(self):
        self.conn.getresponse.side_effect = [
            response([1], 1), response([None, True], 2), TimeoutError(), response(["3.00"])]
        paused = self.queue().dispatch([self.request])[self.key]
        self.assertEqual((paused["phase"], paused["queryId"]), ("paused", QID))
        self.assertFalse((self.root / "sql/direct.alpha.json").exists())
        queue = self.queue()
        receipt = queue.resume()[self.key]
        self.assertEqual((receipt["engine"], receipt["cluster"], receipt["queryId"]), ("PRESTO", CLUSTER, QID))
        self.assertEqual(queue.rows(receipt), [{"x": s} for s in ("1", "", "true", "3.00")])
        calls = [c.args for c in self.conn.request.call_args_list]
        self.assertEqual([c[0] for c in calls], ["POST", "GET", "GET", "GET"])
        self.assertEqual(calls[2], calls[3])
        self.assertTrue(all(c.args[:2] == (HOST, 443) for c in self.connect.call_args_list))
        self.assertTrue(all(c[3]["X-Presto-User"] == "local.reader" for c in calls))
        self.assertTrue(all(c[1].startswith("/v1/statement") for c in calls))
        self.assertFalse(self.driver._run.called)

    def test_lost_submit_response_is_not_replayed(self):
        self.conn.getresponse.side_effect = TimeoutError()
        self.assertEqual(self.queue().dispatch([self.request])[self.key]["phase"], "unknown")
        self.assertEqual(self.queue().resume()[self.key]["phase"], "unknown")
        self.assertEqual(self.conn.request.call_count, 1)

    def test_nested_numbers_preserve_numeric_type_and_scalar_precision(self):
        page = response([[1.25, None, "1.25"], {"k": 1.25}, 0.125])
        page.read.return_value = page.read.return_value.replace(b"0.125", b"0.12500000000000000001")
        self.conn.getresponse.return_value = page
        queue = self.queue()
        receipt = queue.dispatch([self.request])[self.key]
        self.assertEqual(queue.rows(receipt), [
            {"x": '[1.25,null,"1.25"]'}, {"x": '{"k":1.25}'}, {"x": "0.12500000000000000001"}])

    def test_terminal_remote_failure_retains_native_id(self):
        self.conn.getresponse.side_effect = [response([1], 1), response(error="PERMISSION_DENIED")]
        receipt = self.queue().dispatch([self.request])[self.key]
        self.assertFalse(receipt["success"])
        self.assertEqual(receipt["queryId"], QID)
        self.assertIn("PERMISSION_DENIED", receipt["error"])
        self.assertFalse((self.root / "sql/direct.alpha.json").exists())

    def test_wrong_page_is_never_published(self):
        self.conn.getresponse.side_effect = [response([1], 1), response([2], qid=QID[:-1]+"9")]
        receipt = self.queue().dispatch([self.request])[self.key]
        self.assertEqual(receipt["phase"], "paused")
        self.assertFalse((self.root / "sql/direct.alpha.json").exists())

    def test_old_gateway_id_and_three_other_lanes_use_cli(self):
        def gateway(args, out, err, lease):
            out.write_text(json.dumps({"queryId": OLD} if "--detach" in args else [{"x": "1"}]))
            err.write_text("")
            return 0
        self.driver._run.side_effect = gateway
        queue = self.queue()
        queue.enqueue([self.request])
        with queue._db(write=True) as db:
            plan = queue._next_plan(db, "alpha", "PRESTO", None)
            db.execute("INSERT INTO batches(id,env,engine,slot,phase,plan) VALUES(1,'alpha','PRESTO',0,'sending',?)",
                       (json.dumps(plan),))
            db.execute("UPDATE jobs SET batch=1,phase='active'")
            db.execute("INSERT INTO attempts VALUES(1,1)")
        old = queue.state / "runs/1"
        old.mkdir()
        (old / "submit-01.out").write_text(json.dumps({"queryId": OLD}))
        old_receipt = queue.resume()[self.key]
        self.assertTrue(old_receipt["success"])
        self.assertEqual(old_receipt["queryId"], OLD)
        self.assertNotIn("cluster", old_receipt)
        self.assertEqual(self.driver._run.call_args.args[0][1:3], ["fetch", OLD])
        requests = [Ready(engine, env, "SELECT 1 AS x", engine=engine) for env, engine in
                    [("alpha", "SPARK"), ("beta", "SPARK"), ("beta", "PRESTO")]]
        replies = self.queue().dispatch(requests)
        self.assertTrue(all(r["success"] and r["queryId"] == OLD and "cluster" not in r for r in replies.values()))
        self.assertEqual(self.driver._run.call_count, 7)
        self.assertFalse(self.connect.called)

    def test_old_cache_and_completed_jobs_remain_distinct(self):
        old = OneSQL(sys.executable)
        old.quota_root = self.driver.quota_root
        old.submit = Mock(return_value=OLD)
        old.fetch = Mock(return_value=[{"x": "old"}])
        before = TraceQueue(self.root, old)
        before.presto = None
        previous = before.dispatch([self.request])[self.key]
        self.assertEqual(self.queue().dispatch([self.request])[self.key], previous)
        self.conn.getresponse.return_value = response([1])
        other = Ready("new", "alpha", self.request.sql, "p", "v1")
        current = self.queue().dispatch([other])["alpha", "new"]
        self.assertEqual(current["queryId"], QID)
        self.assertEqual(self.conn.request.call_count, 1)

    def test_direct_route_requires_explicit_workspace_and_host(self):
        with patch.dict(os.environ, TRACE_PRESTO_ROOT=""):
            self.assertIsNone(self.queue().presto)
        for host in ("", "https://not-a-host.invalid", "reader@host.invalid"):
            with patch.dict(os.environ, TRACE_PRESTO_HOST=host), self.assertRaises(ValueError):
                self.queue()
        self.assertFalse(self.connect.called)

    def test_other_project_is_not_rerouted(self):
        self.driver.submit = Mock(return_value=OLD)
        self.driver.fetch = Mock(return_value=[{"x": "1"}])
        queue = TraceQueue(self.root.parent.with_name("other"), self.driver)
        self.assertEqual(queue.dispatch([self.request])[self.key]["queryId"], OLD)
        self.assertFalse(self.connect.called)
