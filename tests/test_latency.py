"""Admission checks and real concurrent claims, with an offline SQLite fixture."""

from dataclasses import replace
import json
from pathlib import Path
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from dispatch import estimate, Fixture
from trace_queue import Ready, TraceQueue
from test_aggregates import grouped, scalar


class LatencyTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        data = {"rows": {"a": {f"db.t{i}": [dict(ds="A", id=i, v=i)] for i in range(17)}}}
        path = self.root / "data.json"
        path.write_text(json.dumps(data))
        self.driver = Fixture(path)

    def test_balanced_end_of_queue(self):
        for n, sizes in (
            (2, [1, 1]),
            (4, [2, 2]),
            (5, [3, 2]),
            (6, [3, 3]),
            (7, [4, 3]),
            (8, [4, 4]),
            (9, [4, 4, 1]),
            (12, [4, 4, 2, 2]),
            (17, [4, 4, 4, 4, 1]),
        ):
            with self.subTest(total=n):
                jobs = [scalar(i) for i in range(n)]
                forecast = estimate(jobs, None)
                self.assertEqual([len(p["jobs"]) for p in forecast["plans"]], sizes)
                self.assertEqual(
                    estimate(jobs, None, workers=1)["summary"]["estimated_executions"], (n + 3) // 4
                )

    def test_two_free_slots_both_start_before_either_returns(self):
        rendezvous = threading.Barrier(2, timeout=5)
        original = self.driver.fetch

        def fetch(*args):
            rendezvous.wait()
            return original(*args)

        self.driver.fetch = fetch
        for n in (2, 4, 5, 6, 7, 8):
            q = TraceQueue(self.root / str(n), self.driver, poll=0.005)
            jobs = [scalar(i) for i in range(n)]
            results = q.dispatch(jobs)
            with q._db() as db:
                actual = list(db.execute("SELECT slot,plan FROM batches ORDER BY id"))
            self.assertEqual({r["slot"] for r in actual}, {0, 1})
            self.assertEqual(
                [len(json.loads(r["plan"])["branches"]) for r in actual], [(n + 1) // 2, n // 2]
            )
            for i, r in enumerate(jobs):
                self.assertEqual(q.rows(results["a", r.name])[0]["total"], str(i))

    def test_forecast_at_lookahead_boundary(self):
        for n, tail in ((24, []), (25, [1]), (26, [1, 1]), (27, [1, 1, 1])):
            jobs = [
                Ready(f"s{i}", "a", f"SELECT v FROM db.t0 WHERE ds='20301201' AND id={i}", engine="SPARK")
                for i in range(n)
            ]
            self.assertEqual([len(p["jobs"]) for p in estimate(jobs, None)["plans"]], [4] * 6 + tail)

    def test_spark_width_and_scope_apply_to_head_and_candidates(self):
        for spec in (None, {"partitionKeys": ["ds", "day"], "sampleKeys": ["id"], "columns": []}):
            for predicate in (
                "ds BETWEEN '20300101' AND '20301231' AND logym='203001'",
                "ds IN ('20300101','20300102') AND dt='20300101'",
            ):
                sql = "SELECT id FROM db.t1 WHERE id=1 AND " + predicate
                jobs = [
                    Ready(f"s{i}", "a", sql, engine="SPARK", schema=spec, lightweight=True)
                    for i in range(4)
                ]
                self.assertEqual(estimate(jobs, None)["summary"]["estimated_executions"], 4)
        named = {"partitionKeys": ["day"], "sampleKeys": ["id"], "columns": []}
        sql = "SELECT id FROM db.t1 WHERE id=1 AND day BETWEEN '20300101' AND '20301231' AND ds='20300101'"
        self.assertEqual(
            estimate(
                [Ready(str(i), "a", sql, schema=named, engine="SPARK", lightweight=True) for i in range(4)],
                None,
            )["summary"]["estimated_executions"],
            4,
        )
        for permission in (None, "reader"):
            meta = {
                "partitionKeys": ["ds"],
                "sampleKeys": ["id"],
                "columns": [
                    {"name": k, "type": t} for k, t in (("ds", "string"), ("v", "int"), ("id", "int"))
                ],
            }

            def job(i, width):
                cols = ",".join(f"v AS c{k}" for k in range(width))
                return Ready(
                    str(i),
                    "a",
                    f"SELECT {cols} FROM db.t{i} WHERE ds='A' AND id={i}",
                    permission=permission,
                    schema=meta,
                    engine="SPARK",
                    lightweight=True,
                )

            plans = estimate([job(0, 17), job(1, 16), job(2, 23), job(3, 16)], None, workers=1)["plans"]
            self.assertEqual([p["jobs"] for p in plans], [["0"], ["1", "3"], ["2"]])
            self.assertEqual(
                estimate([job(i, 23) for i in range(4)], None)["summary"]["estimated_executions"], 4
            )

    def test_admission_spread_is_not_a_wait_timer(self):
        for gap, expected in ((1_000_000_000, 1), (1_000_000_001, 2)):
            q = TraceQueue(self.root / str(gap), self.driver, queue_group="stream")
            jobs = [
                grouped(i, engine="SPARK", sql=f"SELECT v FROM db.t{i} WHERE id={i} AND ds='A'")
                for i in range(2)
            ]
            for job in jobs:
                q.enqueue([job])
            with q._db(write=True) as db:
                db.execute("UPDATE jobs SET queued_ns=1000+(id-1)*?", (gap,))
            results = list(q.resume(workers=1).values())
            self.assertEqual(len({r["queryId"] for r in results}), expected)
            self.assertEqual([q.rows(r) for r in results], [[{"v": "0"}], [{"v": "1"}]])

    def test_same_scan_keeps_priority_without_history_reuse(self):
        meta = {
            "partitionKeys": ["ds"],
            "sampleKeys": ["id"],
            "columns": [{"name": k, "type": t} for k, t in (("ds", "string"), ("v", "int"), ("id", "int"))],
        }
        jobs = [
            Ready(
                str(i),
                "a",
                f"SELECT {expr} AS x FROM db.t1 WHERE ds='A' AND id={i}",
                engine="PRESTO",
                permission="reader",
                schema=meta,
                lightweight=True,
            )
            for i, expr in enumerate(["coalesce(v,0)", "v", "v", "coalesce(v,0)"])
        ]
        plans = estimate(jobs, None)["plans"]
        self.assertEqual(
            [(p["kind"], p["jobs"]) for p in plans], [("union", ["0", "3"]), ("scan", ["1", "2"])]
        )
        pair = [
            replace(j, sql=j.sql.replace("v AS x", "v AS x, v AS y"), output_types={"x": "bigint"})
            for j in jobs[1:3]
        ]
        q = TraceQueue(self.root, self.driver)
        answer = q.dispatch(pair, workers=1)
        self.assertEqual(q.rows(answer["a", "1"]), [{"x": 1}])
        self.assertEqual(q.rows(answer["a", "2"]), [])
