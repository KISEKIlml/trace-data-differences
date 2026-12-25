"""Regression tests for confirmed Spark edges and independent historical samples."""

import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from dashboard_lineage import migration_records, proof_edges


def stamp(x):
    return hashlib.sha256(json.dumps(x, sort_keys=True).encode()).hexdigest()[:16]


def put(path, data):
    path.write_text(json.dumps(data))


def aggregate(op="SortAggregate", function="max", day="2030-02-01"):
    return f"""(1) Scan hive other.clicks
Output [1]: [channel#8]
(2) Scan hive raw.clicks
Output [1]: [channel#4]
(3) {op}
Results [1]: [{function}(channel#4)#19 AS label#39]
(4) Project
Output [1]: [label#39 AS name#12]
(5) Execute InsertIntoHiveTable
Input [1]: [name#12]
Arguments: dm.tags, [logymd=Some({day}), appid=Some(game)]
"""


class FieldHistoryTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name) / "batches"
        self.batch = root / "2030-02-02"
        old = root / "2030-01-28"
        self.plans = self.batch / "evidence/plans"
        self.proof = self.batch / "evidence/proof/57.json"
        self.archive = old / "evidence/samples.proof.json"
        for path in (self.plans, self.proof.parent, self.archive.parent):
            path.mkdir(parents=True)
        current = dict(row="57", field="name", table="dm.out", part="logymd=2030-02-01",
                       status="✅ 已完成", firstDiffTarget="raw.clicks.channel")
        put(self.batch / "progress_state.json", [current])
        self.prev = dict(current, row="7", part="logymd=2030-01-27", sampleSummary="private",
                         receipts=["secret-receipt"])
        self.state = old / "work_state.json"
        put(self.state, {"7": self.prev})
        day = "2030-01-07"
        key = ["private-user", 123, "game"]
        values = ["private-left", "private-right"]
        self.old = dict(field="channel", attributionDay=day, key=key, originalValues=values,
                        detail=dict(candidates=values, rawMillis=[1700000000000, 1700000000999]))
        put(self.archive, {"other": [self.old]})
        self.ev = dict(prior=dict(file="../2030-01-28/work_state.json", row="7",
                                  receipts=self.prev["receipts"], reason=self.prev["sampleSummary"]),
                       historicalFile="../../2030-01-28/evidence/samples.proof.json", dates=[day],
                       samples=[dict(key=stamp(key[:2]), values=stamp(values), day=day, matchedParams=["a"])])
        self.p = dict(current, production=["base.plan.txt"], verdict=current["firstDiffTarget"],
                      evidence=self.ev)
        put(self.proof, self.p)
        (self.plans / "base.plan.txt").write_text(
            "(1) Scan hive dm.tags\nOutput [1]: [name#1]\n"
            "(2) Execute InsertIntoHiveTable\nInput [1]: [name#1]\nArguments: dm.out, serde\n")
        self.plan = self.plans / "middle.plan.txt"
        self.plan.write_text(aggregate())
        self.writer = dict(table="dm.tags", scheduled="2030-02-01", file=self.plan.name)
        put(self.plans / "writers.json", [self.writer])

    def read(self):
        warnings = []
        row, = migration_records(self.batch, [], warnings)
        self.assertEqual(warnings, [])
        return row

    def test_reference_is_not_verified_depth(self):
        row = self.read()
        self.assertEqual(row["fieldEdges"], [["dm.tags.name", "dm.out.name", [["plan", "projection"]]]])
        self.assertEqual(row["history"], dict(batch="2030-01-28", row="7", samples=1,
                                              days=["2030-01-07"], sameSecond=1))
        self.assertEqual(row["reference"], dict(day="2030-02-01", steps=[
            dict(source="raw.clicks.channel", target="dm.tags.name", roles=["max"], plan=self.plan.name)]))
        self.assertNotRegex(json.dumps(row), "private|secret|1700000000|"+self.ev["samples"][0]["key"])
        self.old["detail"]["rawMillis"][1] += 1
        put(self.archive, {"other": [self.old]})
        self.assertEqual(self.read()["history"]["sameSecond"], 0)
        self.p["production"].append(self.plan.name)
        put(self.proof, self.p)
        row = self.read()
        self.assertEqual(row["fieldEdges"][1], ["raw.clicks.channel", "dm.tags.name", [["plan", "max"]]])
        self.assertNotIn("reference", row)

    def test_reject_wrong_sample_or_receipt(self):
        for key, value in (("key", [0, 1]), ("attributionDay", "2030-01-08"),
                           ("field", "different"), ("originalValues", ["wrong", "values"])):
            with self.subTest(key=key):
                put(self.archive, {"other": [dict(self.old, **{key: value})]})
                row = self.read()
                self.assertNotIn("history", row)
                self.assertNotIn("reference", row)
                self.assertEqual(row["origin"], "raw.clicks.channel")
                self.assertEqual(len(row["fieldEdges"]), 1)
        put(self.archive, {"other": [self.old]})
        put(self.state, {"7": dict(self.prev, receipts=["other"])})
        self.assertNotIn("history", self.read())
        put(self.state, {"7": self.prev})
        original = self.archive.rename(self.archive.with_suffix(".copy"))
        self.archive.symlink_to(original)
        self.assertNotIn("history", self.read())
        self.ev["samples"] = 1
        put(self.proof, self.p)
        self.assertEqual(self.read()["extent"], "registered")

    def test_reference_rejects_ambiguous_routes_and_inconsistent_dates_or_app(self):
        for text in (aggregate(day="2030-01-10"), aggregate().replace("game", "other")):
            self.plan.write_text(text)
            self.assertNotIn("reference", self.read())
        self.plan.write_text(aggregate())
        index = self.plans / "writers.json"
        put(index, [dict(self.writer, scheduled="2030-01-10")])
        self.assertNotIn("reference", self.read())
        (self.plans / "second.plan.txt").write_text(aggregate(function="min"))
        put(index, [self.writer, dict(self.writer, file="second.plan.txt")])
        self.assertNotIn("reference", self.read())

    def test_expression_ids_and_aggregation(self):
        item = dict(table="dm.tags", field="name")
        for function in ("max", "min", "sum", "count", "avg"):
            self.plan.write_text(aggregate("HashAggregate", function))
            self.assertEqual(list(proof_edges(self.plans, [self.plan.name], item)),
                             [["raw.clicks.channel", "dm.tags.name", [["plan", function]]]])
        for sql in (aggregate(function="max_by"), "(0) Union\n"+aggregate(),
                    aggregate().replace("max(channel", "max(unrelated"),
                    aggregate().replace("#8", "#4"), aggregate().replace("label#39 AS", "name#12 AS")):
            self.plan.write_text(sql)
            self.assertFalse(list(proof_edges(self.plans, [self.plan.name], item)))

    def test_conditional_is_reference_only(self):
        text = aggregate().replace("(3) SortAggregate\nResults", "(3) Project\nOutput")
        self.plan.write_text("(0) Union\n"+text.replace("max(channel#4)#19", "coalesce(channel#4, unknown)"))
        self.assertEqual(self.read()["reference"]["steps"][0]["roles"], ["coalesce", "union"])
        self.assertFalse(list(proof_edges(self.plans, [self.plan.name], dict(table="dm.tags", field="name"))))
        self.plan.write_text(text.replace("max(channel#4)#19", "if (channel#4 = a) foo else channel#8"))
        self.assertNotIn("reference", self.read())
        self.plan.write_text(text.replace("max(channel#4)#19", "if (channel#8 = a) foo else channel#4"))
        self.assertEqual(self.read()["reference"]["steps"][0]["roles"], ["conditional"])
