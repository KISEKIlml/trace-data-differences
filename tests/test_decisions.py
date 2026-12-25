import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SKILL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SKILL / "scripts"))
from trace_decisions import field_action, query_ids, receipt_action, attempt_keys


class Decisions(unittest.TestCase):
    def test_scope_and_evidence_must_agree(self):
        for extent in ("selection", "partition"):
            proof = dict(extent=extent, first="db.table.price", evidence_branches=["root", "input"])
            row = dict(state="confirmed_" + extent, first=proof["first"], extent=extent, findings=[proof])
            self.assertEqual(field_action(row), extent)
            for bad in ([], [dict(proof, evidence_branches=[])], [dict(proof, evidence_branches=[" "])],
                        [proof, dict(proof, first="other.t.value")], [dict(proof, extent="unknown")], [None]):
                self.assertEqual(field_action(dict(row, findings=bad)), "review")
            for key in ("first", "extent", "findings"):
                self.assertEqual(field_action(dict(row, **{key: None})), "review")
            self.assertEqual(field_action(dict(row, blocked=["permission"])), "blocked")
            self.assertEqual(field_action(dict(row, blocked=["version"], handoff={"questions": ["x"]})), "review")

    def test_unconfirmed_and_stable_unique_receipts(self):
        for state in ("explained", "empty_partition", "upstream_observed", "unresolved"):
            self.assertEqual(field_action(dict(state=state, first="ignore")), "observed")
        for state, action in (("equal", "equal"), ("blocked", "blocked"), ("handoff", "review")):
            self.assertEqual(field_action({"state": state}), action)
        self.assertEqual(query_ids({"evidence": [
            {"query_ids": {"right": "r", "left": "l"}}, {"query_ids": {"left": "r", "right": ""}},
            {"query_ids": {"left": None, "right": "z"}}, {}]}), ["l", "r", "z"])
        self.assertEqual(query_ids({}), [])

    def test_physical_attempts_are_local_to_environment_and_survive_fallback(self):
        batch = dict(env="one", success=True, mode="batched", execution=2,
                     attempts=[{"execution": 1}, {"execution": 2}])
        self.assertEqual(receipt_action(batch), "done")
        self.assertEqual(attempt_keys(batch) | attempt_keys(dict(batch, env="two")) | attempt_keys(batch),
                         {("one", 1), ("one", 2), ("two", 1), ("two", 2)})
        for mode in ("inflight", "exact-cache", "detail-cache"):
            receipt = dict(batch, mode=mode, attempts=[])
            self.assertEqual(receipt_action(receipt), "reused")
            self.assertEqual(attempt_keys(receipt), set())
        self.assertEqual(receipt_action(dict(batch, success=False, queryId="failed")), "failed")

    def test_resume_never_resubmits_or_loses_a_reserved_slot(self):
        pending = dict(env="east", success=None, phase="unknown", execution=91)
        self.assertEqual(receipt_action(pending), "reconcile")
        self.assertEqual(receipt_action(dict(pending, phase="paused", queryId="original")), "fetch")
        self.assertEqual(attempt_keys(pending), {("east", 91)})
        waiting = dict(pending, execution=None, phase="waiting")
        self.assertEqual(receipt_action(waiting), "wait")
        self.assertEqual(attempt_keys(waiting), set())

    def test_preview_is_offline_and_reads_the_named_file(self):
        with tempfile.TemporaryDirectory() as d:
            for data, expected in (
                ({"fields": [{"state": "equal"}, {"state": "blocked", "error": "secret"}]},
                 {"actions": {"blocked": 1, "equal": 1}}),
                ({"receipts": [{"success": None, "phase": "unknown", "env": "x", "execution": 5},
                               {"success": True, "mode": "exact-cache", "env": "x", "execution": 9}]},
                 {"actions": {"reconcile": 1, "reused": 1}, "physical_attempts": 1}),
            ):
                Path(d, "handover.json").write_text(json.dumps(data))
                output = subprocess.check_output([str(SKILL/"trace"), "preview", "handover.json"],
                                                 input=b'{}', cwd=d, timeout=30)
                self.assertEqual(json.loads(output), expected)
            self.assertEqual([p.name for p in Path(d).iterdir()], ["handover.json"])
