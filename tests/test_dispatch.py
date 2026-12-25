"""Concurrency, semantic equivalence and fail-closed reuse, all offline."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest

SKILL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SKILL / "scripts"))
from dispatch import Fixture, sqlite_rows
from trace_onesql import Pending, Terminal
from trace_queue import Ready, TraceQueue
from trace_sql import describe, split_pack, split_rows, validate_read


META = {
    "partitionKeys": ["ds"],
    "sampleKeys": ["roleid", "zoneid"],
    "columns": [{"name": k, "type": t} for k, t in {
        "roleid": "decimal(20,0)", "zoneid": "bigint", "v": "int", "extra": "string", "ds": "string"
    }.items()],
}
ROWS = [
    {"ds": "A", "roleid": 1, "zoneid": 1, "v": 7, "extra": "a"},
    {"ds": "A", "roleid": 1, "zoneid": 1, "v": 7, "extra": "a"},
    {"ds": "A", "roleid": 1, "zoneid": 2, "v": 100, "extra": "cross"},
    {"ds": "A", "roleid": 2, "zoneid": 1, "v": 101, "extra": "cross"},
    {"ds": "A", "roleid": 2, "zoneid": 2, "v": None, "extra": ""},
    {"ds": "B", "roleid": 1, "zoneid": 1, "v": 9, "extra": "new"},
]
A = "roleid=1 AND zoneid=1"
B = "roleid=2 AND zoneid=2"
BOTH = f"(({A}) OR ({B}))"
EMPTY = "roleid=404 AND zoneid=404"


def job(name, predicate=A, fields="roleid,zoneid,v", table="db.events", **options):
    sql = f"SELECT {fields} FROM {table} WHERE ds='A' AND {predicate}"
    return replace(Ready(name, "a", sql, permission="reader1", snapshot="v1", schema=META), **options)


def bag(rows):
    return Counter(json.dumps(r, sort_keys=True) for r in rows)


class TestDispatch(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.fixture = self.root / "rows.json"
        self.tables = {"db.events": ROWS, "db.dim": ROWS, "db.empty": []}
        self.fixture.write_text(json.dumps({"rows": {"a": self.tables, "b": self.tables},
                                            "schemas": {"db.empty": {k: "string" for k in ROWS[0]}}}))
        self.driver = Fixture(self.fixture)
        self.queue = TraceQueue(self.root, self.driver, poll=0.01)

    def execute(self, *requests, workers=2):
        results = self.queue.dispatch(requests, workers=workers)
        for request in requests:
            receipt = results[request.env, request.name]
            self.assertTrue(receipt["success"], receipt)
            tables = {k: rows for k, rows in self.tables.items() if k in request.sql}
            expected = sqlite_rows(request.sql, tables, {"db.empty": {k: "string" for k in ROWS[0]}})
            expected = [{k: str(v) if v is not None else None for k, v in row.items()} for row in expected]
            self.assertEqual(bag(self.queue.rows(receipt)), bag(expected))
        return list(results.values())

    def calls(self):
        with self.queue._db() as db:
            return [dict(r) for r in db.execute("SELECT * FROM batches ORDER BY id")]

    def test_overlapping_and_empty_samples_and_projection_equivalence(self):
        a, b, both, empty = self.execute(job("a"), job("b", B, "v value,extra"), job("both", BOTH),
                                          job("empty", EMPTY, "roleid,extra"))
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual([r["rows"] for r in (a, b, both, empty)], [2, 1, 3, 0])
        plan = json.loads(self.calls()[0]["plan"])
        self.assertEqual(plan["sql"].count("FROM "), 1)
        self.assertEqual(len({r["queryId"] for r in (a, b, both, empty)}), 1)
        self.assertEqual(len({r["branch"]["flag"] for r in (a, b, both, empty)}), 4)
        self.assertEqual(self.queue.rows(b), [{"value": None, "extra": ""}])
        with self.assertRaises(ValueError):
            split_rows(plan, [{"trace_total": 10}])

    def test_counts_keep_empty_duplicates_and_nonmatching_rows(self):
        calls = self.execute(*(job(str(i), predicate, "COUNT(*) AS n") for i, predicate in enumerate([A, BOTH, EMPTY])))
        self.assertEqual([self.queue.rows(r)[0]["n"] for r in calls], ["2", "3", "0"])
        self.assertEqual(len(self.calls()), 1)

    def test_different_tables_use_tags_and_never_coerce_values(self):
        a, other, empty = self.execute(job("a", lightweight=True), job("b", B, "extra", "db.dim", lightweight=True),
                                       job("c", EMPTY, "extra", "db.empty", lightweight=True), workers=1)
        self.assertEqual({r["kind"] for r in (a, other, empty)}, {"union"})
        self.assertEqual([r["branch"]["tag"] for r in (a, other, empty)], ["0", "1", "2"])
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(json.loads(self.calls()[0]["plan"])["sql"].count("UNION ALL"), 2)

    def test_same_scan_has_priority_and_retains_next_fifo_anchor(self):
        self.execute(job("a", lightweight=True), job("b", B, "v", "db.dim", lightweight=True),
                     job("c", B, "roleid", lightweight=True), job("d", EMPTY, solo=True))
        plans = [json.loads(call["plan"]) for call in self.calls()]
        self.assertEqual([list(p["branches"]) for p in plans], [["1", "3"], ["2"], ["4"]])

    def test_union_does_not_split_a_later_same_table_pair(self):
        head, second, third = self.execute(job("head", lightweight=True), job("b", A, "v", "db.dim", lightweight=True),
                                           job("c", B, "extra", "db.dim", lightweight=True))
        self.assertEqual(second["queryId"], third["queryId"])
        self.assertNotEqual(head["queryId"], second["queryId"])
        self.assertEqual(second["kind"], "scan")

    def test_non_deterministic_request_is_not_shared(self):
        random = replace(job("r1"), sql="SELECT RAND() AS r")
        self.queue.enqueue([random, replace(random, name="r2")])
        with self.queue._db() as db:
            self.assertEqual([r[0] for r in db.execute("SELECT phase FROM jobs")], ["waiting", "waiting"])

    def test_a_calendar_date_alone_is_not_a_version(self):
        for day in ("2030-12-02", "20301202"):
            first = job("prior-" + day, snapshot=day)
            self.execute(first)
            repeated = self.execute(replace(first, name="now-" + day))[0]
            self.assertEqual(repeated["mode"], "executed")

    def test_request_flags_are_booleans_and_members_are_whole_names(self):
        for options in ({"lightweight": "no"}, {"solo": 1}, {"fresh": "false"}, {"members": "abc"}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.queue.enqueue([job("bad", **options)])

    def test_dispatch_example_runs_against_the_public_fixture(self):
        def example(name):
            return subprocess.check_output([str(SKILL / "trace"), "example", name])
        fixture = self.root / "public.json"
        fixture.write_bytes(example("rows"))
        report = json.loads(subprocess.check_output(
            [str(SKILL / "trace"), "dispatch", "-", "--fixture", str(fixture), "--work", str(self.root / "new")],
            input=example("dispatch")))
        self.assertTrue(all(r["success"] for r in report["receipts"]))
        self.assertEqual(report["summary"]["new_executions"], 1)
        self.assertEqual(report["summary"]["modes"], {"batched": 2})

    def test_reuse_restart_stricter_keys_alias_projection_count_and_empty(self):
        source = self.execute(job("source", f"({BOTH} OR ({EMPTY}))", "roleid,zoneid,v,extra"))[0]
        self.queue = TraceQueue(self.root, self.driver)
        results = self.execute(job("equal", f"({BOTH} OR ({EMPTY}))", "roleid,zoneid,v,extra"),
                               job("alias", B, "v AS answer"), job("count", A, "count(*) n"),
                               job("missing", EMPTY, "extra"))
        self.assertEqual([r["mode"] for r in results], ["exact-cache", "detail-cache", "detail-cache", "detail-cache"])
        self.assertTrue(all(r["source"]["job"] == "source" and r["queryId"] == source["queryId"] for r in results))
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.queue.rows(results[-1]), [])

    def test_reuse_combined_coverage_does_not_duplicate_overlapping_keys(self):
        self.execute(job("left", f"(({A}) OR ({EMPTY}))"), job("right", f"(({B}) OR ({EMPTY}))"))
        projections = self.execute(job("both", BOTH, "v AS result"), job("count", BOTH, "count(*) n"))
        self.assertEqual(len(self.calls()), 1)
        for result in projections:
            self.assertEqual(result["mode"], "detail-cache")
            self.assertEqual(len(result["source"]["branches"]), 2)

    def test_merging_overlapping_nonempty_branches_keeps_bag_semantics(self):
        self.execute(job("first", BOTH), job("next", f"(({A}) OR (roleid=1 AND zoneid=2))"))
        combined = self.execute(job("all", f"({BOTH} OR (roleid=1 AND zoneid=2))", "v"))[0]
        self.assertEqual(combined["mode"], "detail-cache")
        self.assertEqual(combined["rows"], 4)
        self.assertEqual(len(self.calls()), 1)

    def test_refreshed_fixture_never_supplies_old_rows(self):
        self.execute(job("before"))
        data = json.loads(self.fixture.read_bytes())
        data["rows"]["a"]["db.events"][0]["v"] = 45
        self.fixture.write_text(json.dumps(data))
        self.queue = TraceQueue(self.root, Fixture(self.fixture))
        result = self.queue.dispatch([job("after", snapshot="v2")])["a", "after"]
        self.assertEqual(result["mode"], "executed")
        self.assertIn("45", {r["v"] for r in self.queue.rows(result)})

    def test_isolation_invalidation_missing_keys_fields_and_unsafe_sql(self):
        first = job("base", BOTH)
        self.execute(first)
        candidates = [
            replace(first, name="region", env="b"), replace(first, name="grant", permission="reader2"),
            replace(first, name="version", snapshot="v2"), replace(first, name="no-version", snapshot=None),
            replace(first, name="no-auth", permission=None), replace(first, name="fresh", fresh=True),
            replace(first, name="day", sql=first.sql.replace("ds='A'", "ds='B'")),
            job("uncovered", "roleid=1 AND zoneid=2"), job("more", BOTH, "extra"),
            job("aggregate", BOTH, "SUM(v) AS total"),
        ]
        for current in candidates:
            with self.subTest(name=current.name):
                receipt = self.execute(current)[0]
                self.assertEqual(receipt["mode"], "executed")
        self.assertEqual(len(self.calls()), 1 + len(candidates))
        for expr in ("DISTINCT v", "count(v) n", "v + 1 AS v", "random() AS v"):
            self.assertIsNone(describe(job("unsupported", fields=expr).sql, META))
        with self.assertRaises(ValueError):
            validate_read("SELECT 1; DELETE FROM db.events")
        with self.assertRaises(ValueError):
            self.queue.enqueue([replace(first, sql=first.sql + " ")])
        with self.assertRaises(ValueError):
            self.queue.enqueue([replace(first, fresh=True)])

    def test_damaged_result_and_missing_projection_cannot_supply_stricter_filter(self):
        request = job("one", BOTH, "v")
        self.execute(request)
        self.assertEqual(self.execute(job("two", B, "v"))[0]["mode"], "executed")
        (self.root / "sql/one.a.json").write_text("[]")
        self.assertEqual(self.execute(replace(request, name="three"))[0]["mode"], "executed")

    def test_immediate_launch_later_arrival_and_inflight_share(self):
        start, release = threading.Event(), threading.Event()
        old_fetch = self.driver.fetch
        def gate(*args):
            start.set()
            if not release.wait(5):
                raise AssertionError("release timed out")
            return old_fetch(*args)
        self.driver.fetch = gate
        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(self.queue.dispatch, [job("head")])
            self.assertTrue(start.wait(2), "an idle queue waited for future work")
            second = pool.submit(self.queue.dispatch, [job("later")])
            try:
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    with self.queue._db() as db:
                        if db.execute("SELECT 1 FROM jobs WHERE name='later' AND phase='linked'").fetchone():
                            break
                    time.sleep(0.01)
                else:
                    self.fail("late arrival did not attach to running request")
            finally:
                release.set()
            a, b = first.result()["a", "head"], second.result()["a", "later"]
        self.assertEqual(b["mode"], "inflight")
        self.assertEqual(a["queryId"], b["queryId"])
        self.assertEqual(len(self.calls()), 1)

    def test_dynamic_compatible_arrivals_during_saturation(self):
        gates = [self.queue._slot("a", "PRESTO", i) for i in range(2)]
        for gate in gates:
            self.assertTrue(gate.__enter__())
        try:
            a = self.queue.enqueue([job("a")])
            b = self.queue.enqueue([job("b", B, "extra")])
            self.assertEqual(len(self.calls()), 0)
        finally:
            for gate in gates:
                gate.__exit__(None, None, None)
        out = self.queue.wait(a + b)
        self.assertEqual(len({r["queryId"] for r in out.values()}), 1)

    def test_second_layer_follows_actual_values_while_unrelated_job_is_busy(self):
        release, second_layer = threading.Event(), threading.Event()
        old_fetch = self.driver.fetch
        def fetch(work, env, qid, lease, engine):
            text = (work / "query.sql").read_text()
            if "slow" in text:
                if not release.wait(5):
                    raise AssertionError("dependency barrier")
            if "chosen" in text:
                second_layer.set()
                release.set()
            return old_fetch(work, env, qid, lease, engine)
        self.driver.fetch = fetch
        def follow():
            ready = yield [job("trigger", solo=True)]
            amount = self.queue.rows(ready["a", "trigger"])[0]["v"]
            self.assertEqual(amount, "7")
            return (yield [job("follow", B if amount == "7" else EMPTY, "v AS chosen", solo=True)])
        def slow():
            return (yield [job("slow", fields="v AS slow", solo=True)])
        out = self.queue.drive([follow(), slow()])
        self.assertTrue(second_layer.is_set())
        self.assertEqual(out[0]["a", "follow"]["rows"], 1)

    def test_failed_group_retries_original_statements_and_preserves_first_qid(self):
        old_fetch = self.driver.fetch
        def fail_once(work, *args):
            if work.name == "1":
                raise Terminal("query failed: rejected generated projection")
            return old_fetch(work, *args)
        self.driver.fetch = fail_once
        results = self.execute(job("one"), job("two", B))
        self.assertEqual(len(self.calls()), 3)
        for item in results:
            self.assertEqual([a["phase"] for a in item["attempts"]], ["failed", "done"])
            self.assertEqual(item["attempts"][0]["queryId"], self.calls()[0]["qid"])

    def test_interrupted_fallback_counts_the_failed_batch_once_before_resume(self):
        from dispatch import summary
        from trace_decisions import preview

        def interrupt(work, *args):
            if work.name == "1":
                raise Terminal("query failed: rejected projection")
            raise Pending("temporary fetch outage")

        original = self.driver.fetch
        self.driver.fetch = interrupt
        pending = self.queue.dispatch([job("first"), job("second", B)], workers=1)
        data = {"receipts": [dict(r, env=env, job=name) for (env, name), r in pending.items()]}
        self.assertEqual(preview(data), {"actions": {"fetch": 2}, "physical_attempts": 3})
        self.assertEqual(summary(pending, self.queue)["executions"], 3)
        for r in pending.values():
            self.assertEqual([a["phase"] for a in r["attempts"]], ["failed", "paused"])
            self.assertEqual(r["attempts"][0]["queryId"], self.calls()[0]["qid"])
        self.driver.fetch = original
        resumed = TraceQueue(self.root, self.driver)
        self.assertTrue(all(r["success"] for r in resumed.resume().values()))
        self.assertFalse(resumed.started)
        self.assertEqual(len(self.calls()), 3)

    def test_partial_publication_restores_without_another_submit(self):
        original = self.queue._publish
        def crash(*args, **kwargs):
            result = original(*args, **kwargs)
            raise OSError("power loss after file publication")
        self.queue._publish = crash
        with self.assertRaises(OSError):
            self.queue.dispatch([job("one")], workers=1)
        self.queue = TraceQueue(self.root, self.driver)
        results = self.queue.resume()
        self.assertTrue(results["a", "one"]["success"])
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.queue.started, set())

    def test_legacy_pack_payload_and_reserved_collision(self):
        payload = json.dumps({"amount": 1.25, "col": None}).encode().hex()
        self.assertEqual(split_pack(["v", "empty"], [{"job_key": "v", "payload": payload}]),
                         {"v": [{"amount": "1.25", "col": ""}], "empty": []})
        original = self.root / "sql/legacy.a.log"
        original.write_text("queryId: " + "a" * 32)
        with self.assertRaises(ValueError):
            self.queue.enqueue([job("legacy")])
        self.assertEqual(original.read_text(), "queryId: " + "a" * 32)
        self.queue.enqueue([job("manual", members=("child",))])
        with self.assertRaises(ValueError):
            self.queue.enqueue([job("child")])

    def test_unknown_or_active_receipts_never_trigger_an_unverified_retry(self):
        submitted = []
        def lost(*args, recovering):
            if not recovering:
                submitted.append("sent")
            raise Pending("queryId lost")
        self.driver.submit = lost
        result = self.queue.dispatch([job("unknown")])["a", "unknown"]
        self.assertIsNone(result["success"])
        self.assertEqual(result["phase"], "unknown")
        self.queue.resume()
        self.assertEqual(submitted, ["sent"])
        self.queue.reconcile(result["execution"], query_id="a" * 32)
        restored = self.queue.resume()["a", "unknown"]
        self.assertEqual(restored["queryId"], "a" * 32)
        self.assertEqual(submitted, ["sent"])

    def test_failed_input_not_cached_and_group_fallback_is_once(self):
        first = job("failed", solo=True)
        self.driver.data["errors"] = {"a": {"db.events": "PERMISSION_DENIED db.events"}}
        self.assertFalse(self.queue.dispatch([first])["a", "failed"]["success"])
        self.driver.data.pop("errors")
        self.assertEqual(self.execute(replace(first, name="retry"))[0]["mode"], "executed")

    def test_cross_process_claims_and_limits(self):
        requests = [job(f"{env}{i}", env=env, solo=True, sql=f"SELECT {i} AS answer")
                    for i in range(5) for env in ("a", "b")]
        config = self.root / "ready.json"
        config.write_text(json.dumps([asdict(r) for r in requests]))
        worker = SKILL / "tests" / "queue_worker.py"
        procs = [subprocess.Popen([sys.executable, "-B", str(worker), str(self.root), str(self.fixture)],
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(3)]
        try:
            for proc in procs:
                stdout, stderr = proc.communicate(timeout=20)
                self.assertEqual(proc.returncode, 0, stderr)
                self.assertEqual(json.loads(stdout), 10)
        finally:
            for proc in procs:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        current, peak, ids = Counter(), Counter(), set()
        for line in (self.root / "events").read_text().splitlines():
            env, qid, action = line.split()
            if action == "start":
                self.assertNotIn(qid, ids)
                ids.add(qid)
                current[env] += 1
                peak[env] = max(current[env], peak[env])
            else:
                current[env] -= 1
        self.assertEqual(len(ids), 10)
        self.assertEqual(dict(peak), {"a": 2, "b": 2})
        self.assertEqual(sum(current.values()), 0)
        self.assertEqual(len(self.calls()), 10)
