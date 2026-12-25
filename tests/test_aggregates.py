"""Physical submission counts and branch-level equivalence, without a live gateway."""

from dataclasses import asdict, replace
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

SKILL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SKILL / "scripts"))
from dispatch import Fixture, estimate, ready_requests, sqlite_rows, summary
from trace_onesql import Pending
from trace_queue import Ready, TraceQueue
from trace_sql import bundle_shape, repeatable, split_rows, validate_read


def grouped(i, **options):
    sql = (f"SELECT appname, granularity_type, date_type, COUNT(*) AS n FROM db.t{i} "
           "WHERE ds='A' GROUP BY appname, granularity_type, date_type")
    return replace(Ready(f"slice-{i}", "a", sql, engine="PRESTO", lightweight=True), **options)


def scalar(i, **options):
    sql = (f"SELECT COUNT(*) AS n, SUM(v) AS total, COUNT(CASE WHEN v <> 0 THEN 1 END) AS nz "
           f"FROM db.t{i} WHERE ds='A'")
    return replace(Ready(f"total-{i}", "a", sql, engine="SPARK"), **options)


class AggregateTest(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.path = self.root / "fixture.json"
        self.tables = {}
        for i in range(17):
            row = dict(ds="A", appname=f"app-{i}", granularity_type="daily", date_type="", v=i)
            self.tables[f"db.t{i}"] = [dict(row, ds="B")] if i == 3 else [
                row, row, dict(row, appname=None, v=None), dict(row, ds="B", v=-9)]
        self.path.write_text(json.dumps({"rows": {"a": self.tables, "b": self.tables}}))
        self.driver = Fixture(self.path)
        self.q = TraceQueue(self.root, self.driver)

    def equivalent(self, requests, receipts):
        for job in requests:
            receipt = receipts[job.env, job.name]
            self.assertTrue(receipt["success"], receipt)
            expected = sqlite_rows(job.sql, self.tables, {})
            values = [{k: str(v) if v is not None else None for k, v in row.items()} for row in expected]
            self.assertCountEqual(self.q.rows(receipt), values)

    def test_seventeen_small_grouped_reads_become_five_physical_queries(self):
        requests = [grouped(i) for i in range(17)]
        self.assertEqual(estimate(requests, None)["summary"]["estimated_executions"], 5)
        receipts = self.q.dispatch(requests, workers=1)
        self.equivalent(requests, receipts)
        self.assertEqual(summary(receipts, self.q)["executions"], 5)
        self.assertEqual(len({r["queryId"] for r in receipts.values()}), 5)
        self.assertEqual(self.q.rows(receipts["a", "slice-3"]), [])
        self.assertEqual(self.q.dispatch(requests), receipts)
        self.assertEqual(len(self.q.started), 5)
        with self.q._db() as db:
            for row in db.execute("SELECT plan FROM batches"):
                plan = json.loads(row[0])
                self.assertLessEqual(len(plan["branches"]), 4)
                validate_read(plan["sql"], "PRESTO")
            self.assertEqual(db.execute("SELECT COUNT(signature) FROM jobs").fetchone()[0], 0)

    def test_scalar_and_grouped_results_never_share_a_plan(self):
        requests = [scalar(0), grouped(1, engine="SPARK"), scalar(3), grouped(2, engine="SPARK")]
        receipts = self.q.dispatch(requests, workers=1)
        self.equivalent(requests, receipts)
        self.assertEqual(len(self.q.started), 2)
        self.assertEqual(self.q.rows(receipts["a", "total-3"]), [{"n":"0", "total":None, "nz":"0"}])
        with self.q._db() as db:
            plan = json.loads(db.execute("SELECT plan FROM batches WHERE id=1").fetchone()[0])
        self.assertIn("single_row", plan["branches"]["1"])
        with self.assertRaises(ValueError):
            split_rows(plan, [])

    def test_same_table_retains_filters_and_typed_nulls(self):
        for engine in ("PRESTO", "SPARK"):
            a = scalar(1, name=engine+"1", engine=engine,
                       output_types={"n":"bigint","total":"bigint","nz":"bigint"})
            b = replace(a, name=engine+"2", sql=a.sql.replace("ds='A'", "ds='missing'"))
            out = self.q.dispatch([a, b], workers=1)
            self.assertEqual(len({r["queryId"] for r in out.values()}), 1)
            self.assertEqual(self.q.rows(out["a",a.name]), [{"n":3,"total":2,"nz":2}])
            self.assertEqual(self.q.rows(out["a",b.name]), [{"n":0,"total":None,"nz":0}])

    def test_partial_typed_projection_does_not_block_the_queue(self):
        partial = scalar(0, output_types={"n":"bigint"})
        full = scalar(1, output_types={"n":"bigint","total":"bigint","nz":"bigint"})
        requests = [partial, full, replace(partial, name="next"), replace(full, name="last")]
        result = self.q.dispatch(requests, workers=1)
        for name in (partial.name, "next"):
            self.assertEqual(result["a",name]["kind"], "single")
            self.assertEqual(self.q.rows(result["a",name]), [{"n":3}])
        self.assertEqual(result["a",full.name]["queryId"], result["a","last"]["queryId"])
        self.assertTrue(self.q.dispatch([scalar(2)])["a","total-2"]["success"])

    def test_dry_run_uses_fresh_queue_and_cannot_submit(self):
        requests = [grouped(i) for i in range(5)]
        data = json.dumps({"requests":[asdict(r) for r in requests]}).encode()
        cmd = [str(SKILL/"trace"), "dispatch", "-", "--dry-run", "--cli", str(self.root/"missing")]
        before = set(self.root.rglob("*"))
        for extra in ([], ["--work", str(self.root)]):
            result = json.loads(subprocess.check_output(cmd + extra, input=data, timeout=25))
            self.assertTrue(result["dry_run"] and result["offline"])
            self.assertEqual(result["summary"]["estimated_executions"], 2)
            self.assertEqual(result["summary"]["new_executions"], 0)
            self.assertEqual([len(p["jobs"]) for p in result["plans"]], [3, 2])
            self.assertNotIn("SELECT", json.dumps(result))
        self.assertEqual(set(self.root.rglob("*")), before)
        with self.q._db() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 0)
        self.q.dispatch(requests)
        self.assertEqual(len(self.q.started), result["summary"]["estimated_executions"])

    def test_solo_review_is_separate_and_never_replans_fresh_or_long(self):
        requests = [scalar(i, solo=True) for i in range(4)] + [
            scalar(4, solo=True, fresh=True), scalar(5, solo=True, long=True)]
        stats = estimate(requests, None, workers=1)
        self.assertEqual(stats["summary"]["estimated_executions"], 6)
        self.assertEqual(stats["summary"]["standalone"], {"solo":4, "fresh":1, "long":1})
        self.assertEqual(stats["solo_review"]["estimated_executions"], 3)
        self.assertEqual(stats["solo_review"]["groups"][0]["jobs"], [r.name for r in requests[:4]])
        self.assertTrue(all(r.solo for r in requests))
        receipts = self.q.dispatch(requests)
        self.assertEqual(len({r["queryId"] for r in receipts.values()}), 6)

    def test_dated_samples_and_groups_preserve_duplicates_nulls_and_key_bounds(self):
        meta = {"partitionKeys":["ds"], "sampleKeys":["v"], "columns":[]}
        for engine in ("PRESTO","SPARK"):
            sql = "SELECT appname, v FROM db.t1 WHERE (ds='A' AND (v IN (1, 2) AND v<>4))"
            a = Ready(engine+"a", "a", sql, engine=engine, schema=meta)
            b = replace(a, name=engine+"b", sql=sql.replace("1, 2", "0"))
            c = grouped(2, name=engine+"c", engine=engine, schema=meta, lightweight=False)
            d = replace(c, name=engine+"d", sql=c.sql.split("GROUP BY")[0]+"GROUP BY 1,2,3")
            requests = [a,b,c,d]
            receipts = self.q.dispatch(requests, workers=1)
            self.equivalent(requests, receipts)
            self.assertEqual(len({r["queryId"] for r in receipts.values()}), 1)
            self.assertEqual([r["rows"] for r in receipts.values()], [2,0,2,2])
            self.assertEqual([r["branch"]["read_kind"] for r in receipts.values()],
                             ["sample","sample","group","group"])

    def test_time_and_high_cardinality_guard_from_disk_and_inline(self):
        for expr in ("unix_timestamp()", "to_unix_timestamp()", "unix_timestamp('now')",
                     "cast('today' AS timestamp)", "current_timestamp", "localtimestamp", "localtime"):
            sql = f"SELECT {expr} AS value FROM db.t1 WHERE ds='20301212' AND id=1"
            self.assertFalse(repeatable(sql, "SPARK"))
            self.assertIsNone(bundle_shape(sql, "SPARK", True))
        self.assertFalse(repeatable("SELECT LOCALTIME AS t", "PRESTO"))
        for key in ["id","1","k","(k)","(1)"]:
            sql = f"SELECT id AS k, SUM(v) AS n FROM db.t1 WHERE ds='20301212' GROUP BY {key}"
            self.assertIsNone(bundle_shape(sql, "SPARK", False))
        meta = {"partitionKeys":["ds"], "sampleKeys":["v"], "columns":[]}
        (self.root/"meta").mkdir()
        (self.root/"meta/db.t1.json").write_text(json.dumps(meta))
        sql = "SELECT v,COUNT(*) n FROM db.t1 WHERE ds='20301212' GROUP BY v"
        for schema in (None,meta):
            jobs = [Ready(n,"a",sql,engine="PRESTO",schema=schema) for n in ("left","right")]
            self.assertEqual(estimate(jobs, self.root)["summary"]["estimated_executions"], 2)

    def test_only_overflowing_branch_retries_and_restart_preserves_both_ids(self):
        requests = [grouped(i) for i in (1, 2, 3)]
        self.tables["db.t2"].append(dict(self.tables["db.t2"][0],appname="third"))
        self.path.write_text(json.dumps({"rows":{"a":self.tables}}))
        driver = Fixture(self.path)
        fetch = driver.fetch
        def pause_retry(work, *args):
            if work.name != "1":
                raise Pending("pause standalone read")
            return fetch(work, *args)
        with patch("trace_sql.MAX_BRANCH_ROWS", 2), patch.object(driver, "fetch", side_effect=pause_retry):
            first = TraceQueue(self.root, driver).dispatch(requests, workers=1)
        pending = first["a","slice-2"]
        self.assertIsNone(pending["success"])
        self.assertEqual(pending["attempts"][0]["phase"], "row_limit")
        self.assertFalse((self.root/"sql/slice-2.a.json").exists())
        with patch.object(driver, "submit", side_effect=AssertionError("unexpected resubmit")):
            resumed = TraceQueue(self.root, driver).resume()
        self.assertEqual(list(resumed), [("a","slice-2")])
        receipt = resumed["a","slice-2"]
        self.assertEqual(receipt["queryId"], pending["queryId"])
        self.assertEqual(receipt["attempts"][0]["queryId"],first["a","slice-1"]["queryId"])
        self.assertEqual([a["phase"] for a in receipt["attempts"]], ["row_limit","done"])
        self.assertEqual(receipt["rows"],3)
        self.equivalent(requests, {**first,**resumed})

    def test_sample_boundaries_and_dialect_specific_hash(self):
        base = "SELECT id, v FROM db.t WHERE ds='2030-12-12' AND "
        for n in (512,513):
            sql = base + "roleid IN (" + ",".join(map(str,range(n))) + ")"
            self.assertEqual(bundle_shape(sql,"PRESTO",False) is not None, n == 512)
        for condition in ("(roleid=1 OR v=1)", "roleid>1", "appid=3", "id IN (SELECT id FROM db.u)"):
            self.assertIsNone(bundle_shape(base+condition,"PRESTO", False))
        for engine,expr in (("SPARK","SUM(hash(v))"), ("PRESTO","to_hex(checksum(row(id,v)))")):
            sql = f"SELECT COUNT(*) AS n, {expr} AS digest FROM db.t WHERE ds='2030-12-12'"
            self.assertEqual(bundle_shape(sql,engine,False).kind, "scalar")
            self.assertIsNone(bundle_shape(sql.replace("hash(", "custom(").replace("checksum(", "custom("),
                                           engine,False))

    def test_isolation_and_no_cross_submission_cache(self):
        requests = [grouped(0), grouped(1, solo=True), grouped(2, fresh=True), grouped(3, long=True),
                    grouped(4, lightweight=False), grouped(5, engine="SPARK"), grouped(6, env="b"),
                    grouped(7, permission="one", snapshot="v1"), grouped(8, permission="two", snapshot="v1"),
                    grouped(9, permission="one", snapshot="v2"), grouped(10, snapshot="v1")]
        ids = self.q.enqueue(requests) + self.q.enqueue([grouped(11)])
        receipts = TraceQueue(self.root, self.driver).wait(ids)
        self.assertEqual(len({r["queryId"] for r in receipts.values()}), len(ids))
        repeat = self.q.dispatch([grouped(0, name="again")])["a","again"]
        self.assertNotEqual(receipts["a","slice-0"]["queryId"], repeat["queryId"])
        self.assertIsNone(repeat["snapshot"])
        self.assertIsNone(repeat["permission"])

    def test_backlog_only_combines_waiting_rows_from_the_same_task(self):
        # Fill both slots with single arrivals and hold the fixture's responses.
        # A later group of producers queues one statement at a time.
        running = [threading.Event(), threading.Event()]
        release = threading.Event()
        original = self.driver.fetch
        def fetch(work, *args):
            if work.name in ("1", "2"):
                running[int(work.name)-1].set()
                self.assertTrue(release.wait(10))
            return original(work, *args)
        def queue(group):
            return TraceQueue(self.root, self.driver, poll=0.01, queue_group=group)
        rows = [scalar(i) for i in range(6)]
        with patch.object(self.driver, "fetch", side_effect=fetch), ThreadPoolExecutor(2) as pool:
            workers = []
            tickets = []
            try:
                for i in range(2):
                    workers.append(pool.submit(queue("task-a").dispatch, [rows[i]]))
                    self.assertTrue(running[i].wait(3), "free worker waited for a later arrival")
                for job in rows[2:]:
                    tickets.extend(queue("task-a").enqueue([job]))
                tickets.extend(queue("task-b").enqueue([scalar(6)]))
                tickets.extend(queue(None).enqueue([scalar(7)]))
                tickets.extend(queue("task-b").enqueue([scalar(8,solo=True)]))
                tickets.extend(queue(None).enqueue([scalar(9,fresh=True)]))
                with self.q._db() as db:
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 2)
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM jobs WHERE phase='waiting'").fetchone()[0], 8)
            finally:
                release.set()
            for worker in workers:
                worker.result(timeout=10)
        # Another worker may drain the backlog before resume() snapshots it.
        # Wait by ticket to include both finished and still waiting reads.
        receipts = self.q.wait(tickets)
        for worker in workers:
            receipts.update(worker.result())
        self.equivalent(rows + [scalar(i) for i in range(6,10)], receipts)
        ids = [receipts["a",f"total-{i}"]["queryId"] for i in range(10)]
        self.assertEqual(len(set(ids[2:6])), 1)
        self.assertEqual(len(set(ids)), 7)
        again = queue("task-a").dispatch([scalar(2, name="new")])["a","new"]
        self.assertNotIn(again["queryId"], ids)
        self.assertIsNone(again["permission"])
        self.assertIsNone(again["snapshot"])

    def test_queue_group_preserves_authorization_cache_and_isolation_boundaries(self):
        def queue(group):
            return TraceQueue(self.root, self.driver, queue_group=group)
        def job(i, **kw):
            return replace(scalar(i, permission="reader", snapshot="v1"), **kw)
        items = [job(0),job(1, permission="other"),job(2, snapshot="v2"),
                 job(3,solo=True),job(4,fresh=True),job(5,long=True),job(6)]
        for item in items:
            queue("shared").enqueue([item])
        queue("other").enqueue([replace(items[0], name="other-group")])
        result = self.q.resume()
        self.assertEqual(result["a","total-0"]["queryId"], result["a","total-6"]["queryId"])
        self.assertEqual(len({r["queryId"] for r in result.values()}), 7)
        self.assertFalse(any(r["mode"] in ("inflight", "exact-cache") for r in result.values()))
        for group in ("other", None):
            with self.assertRaisesRegex(ValueError, "队列分组"):
                queue(group).dispatch([items[0]])
        self.assertEqual(queue("shared").dispatch([items[0]])["a","total-0"], result["a","total-0"])
        for group in ("", 5, "two tasks", "x"*129):
            with self.assertRaises(ValueError):
                queue(group)

    def test_queue_group_cli_arrivals_wait_only_for_slots(self):
        queue = TraceQueue(self.root, self.driver, queue_group="run-a")
        queue.enqueue([scalar(1)])
        args = [str(SKILL/"trace"), "dispatch", "-", "--work", str(self.root),
                "--fixture",str(self.path),"--queue-group","run-a","--workers","1"]
        payload = json.dumps({"requests":[asdict(scalar(2))]}).encode()
        output = json.loads(subprocess.check_output(args, input=payload, timeout=20))
        second = output["receipts"][0]
        first = queue.dispatch([scalar(1)])["a","total-1"]
        self.assertEqual(first["queryId"],second["queryId"])
        self.assertEqual(second["mode"],"batched")
        self.assertEqual(estimate([scalar(1)], None)["arrival_model"],"all_ready_together")

    def test_bindings_and_overrides_on_public_dispatch(self):
        specs = [dict(env="a", name=str(i), engine="PRESTO", sql=scalar(i).sql) for i in range(2)]
        scopes = {"a": {"permission":"reader-a", "snapshot":"run-1"}}
        f = self.root / "bindings.json"
        f.write_text(json.dumps(scopes))
        with patch.dict(os.environ, TRACE_SCOPES=str(f)):
            command = [str(SKILL/"trace"), "dispatch", "-", "--work", str(self.root/"cli"),
                       "--fixture", str(self.path), "--workers", "1"]
            def run(items):
                data = json.dumps({"requests":items}).encode()
                return json.loads(subprocess.check_output(command, input=data, timeout=25))
            first = run(specs)
            self.assertEqual(first["summary"]["new_executions"], 1)
            self.assertEqual(first["receipts"][0]["permission"], "reader-a")
            cached = run([dict(specs[0], name="copy")])
            self.assertEqual(cached["summary"]["modes"], {"exact-cache":1})
            override = ready_requests({"requests":[dict(specs[0], permission="other")]}, "AUTO")[0]
            self.assertIsNone(override.snapshot)
            self.assertEqual(override.permission, "other")
            self.assertIsNone(ready_requests({"requests":specs, "scopes":{}}, "AUTO")[0].permission)

    def test_unstable_ambiguous_and_unbounded_statements_stay_independent(self):
        for sql in ("SELECT COUNT(*) n FROM db.t1",
                    "SELECT SUM(random()) n FROM db.t1 WHERE ds='A'",
                    "SELECT SUM(custom(v)) n FROM db.t1 WHERE ds='A'",
                    "SELECT COUNT(*) n FROM db.t1 WHERE ds='A' LIMIT 1",
                    "SELECT COUNT(*) n FROM db.t1 WHERE ds='A' ORDER BY n",
                    "SELECT COUNT(*) n, SUM(v) n FROM db.t1 WHERE ds='A'",
                    "SELECT COUNT(*) n FROM db.t1 WHERE v IN (SELECT v FROM db.t2)",
                    "SELECT SUM(v) OVER () AS n FROM db.t1 WHERE ds='A'",
                    "SELECT SUM(v) FROM db.t1 WHERE ds='A'",
                    "SELECT COUNT(*) n FROM db.t1 JOIN db.t2 ON 1=1 WHERE t1.ds='A'"):
            with self.subTest(sql=sql):
                self.assertIsNone(bundle_shape(sql, "PRESTO", True))

    def test_damaged_result_falls_back_once_and_preserves_original_attempt(self):
        original = self.driver.fetch
        def truncate(work, *args):
            rows = original(work, *args)
            return rows[:-1] if work.name == "1" else rows
        self.driver.fetch = truncate
        requests = [grouped(0), grouped(1)]
        result = self.q.dispatch(requests, workers=1)
        self.equivalent(requests, result)
        self.assertEqual(len(self.q.started), 3)
        for receipt in result.values():
            self.assertEqual([a["phase"] for a in receipt["attempts"]], ["failed", "done"])
            self.assertEqual(receipt["kind"], "single")

    def test_paused_union_resumes_original_id(self):
        requests = [scalar(1), scalar(2)]
        with patch.object(self.driver, "fetch", side_effect=Pending("paused")):
            first = self.q.dispatch(requests, workers=1)
        self.assertEqual(len(self.q.started), 1)
        with patch.object(self.driver, "submit", side_effect=AssertionError("unexpected resubmit")):
            done = TraceQueue(self.root, self.driver).resume()
        self.equivalent(requests, done)
        for key, r in done.items():
            self.assertEqual(r["queryId"], first[key]["queryId"])
            self.assertEqual(r["mode"], "batched")
