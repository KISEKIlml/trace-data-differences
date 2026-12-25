import copy
import csv
from hashlib import sha256
import json
from pathlib import Path
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS))
from sample import metadata, packet, sql
from trace import bounded_queries, branch, cache, connect, describe, export, save


def sign(step):
    for side, text in bounded_queries(step["scope"]).items():
        step["pair"][side]["sql_sha256"] = sha256(text.encode()).hexdigest()


class TraceTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "ledger.sqlite"
        self.db = connect(self.path)
        self.addCleanup(self.db.close)

    def produced(self):
        p = packet()
        p["steps"][0]["producers"] = {
            side: cache(self.db, metadata(side), sql(side)) for side in ("left", "right")
        }
        return p

    def report(self):
        return describe(self.db, "demo-1")

    def test_null_write_boundary_needs_same_keys_and_as_run_versions(self):
        p = self.produced()
        save(self.db, p)
        self.assertEqual(self.report()["state"], "confirmed_partition")
        self.assertEqual(self.report()["first"], "ads.retention.retained")
        self.assertEqual(self.report()["steps"][0]["local_proof"], "producer_null_guarantee")

    def test_all_visible_rows_without_row_policy_proof_only_supports_the_selection(self):
        p = self.produced()
        del p["steps"][0]["pair"]["right"]["visibility"]
        save(self.db, p)
        self.assertEqual(self.report()["state"], "confirmed_selection")

    def test_current_snapshot_does_not_certify_historical_instance(self):
        p = self.produced()
        p["steps"][0]["pair"]["right"]["snapshot"] = "today"
        save(self.db, p)
        self.assertIsNone(self.report()["first"])

    def test_success_without_executed_query_binding_is_observation(self):
        p = self.produced()
        del p["steps"][0]["pair"]["left"]["sql_sha256"]
        save(self.db, p)
        self.assertIsNone(self.report()["first"])

    def test_column_name_alone_cannot_join_unrelated_field(self):
        p = packet()
        unrelated = copy.deepcopy(p["steps"][0])
        for item in [unrelated["scope"], *unrelated["pair"].values()]:
            item["table"] = "elsewhere.no_producer"
        p["steps"].append(unrelated)
        save(self.db, p)
        r = self.report()
        self.assertEqual(len(r["steps"]), 2)
        self.assertEqual(r["upstream_differences"], [])
        self.assertIsNone(r["first"])

    def test_known_delivery_difference_starts_at_upstream_without_target_data_query(self):
        p = self.produced()
        upstream = copy.deepcopy(p["steps"][0])
        del upstream["producers"]
        for item in [upstream["scope"], *upstream["pair"].values()]:
            item.update(table="dwd.activity", field="r2")
        for side in ("left", "right"):
            r = upstream["pair"][side]["rows"][0]
            r["r2"] = r.pop("retained")
        del p["steps"][0]["pair"]
        p["steps"].append(upstream)
        save(self.db, p)
        result = self.report()
        self.assertEqual(result["upstream_differences"], ["dwd.activity.r2"])
        self.assertEqual(result["state"], "upstream_observed")
        self.assertEqual(result["steps"][0]["comparison"]["status"], "no_readback")
        self.assertIsNone(result["first"])

    def delivery_and_upstream(self, bind_original=True):
        p = self.produced()
        origin = p["steps"][0]
        production = copy.deepcopy(origin)
        del production["pair"]
        production["scope"].update(table="dm.dashboard", field="metric")
        production["producers"] = {}
        p["field"].update(table="dm.dashboard", column="metric")
        if bind_original:
            p["field"]["output_versions"] = {s: "delivery-" + s for s in ("left", "right")}
        for side in ("left", "right"):
            m = metadata(side)
            m.update(
                table="dm.dashboard",
                instance="handover-" + side,
                output_version="delivery-" + side,
                input_versions={"ads.retention": "version-" + side},
                target_columns=["account", "metric"],
            )
            statement = (
                "INSERT OVERWRITE dm.dashboard PARTITION(ds='2030-12-02') "
                "SELECT s.account,s.retained FROM ads.retention s WHERE s.ds='2030-12-02'"
            )
            production["producers"][side] = cache(self.db, m, statement)
        p["steps"] = [production, origin]
        save(self.db, p)
        return self.report()

    def test_original_delivery_can_inherit_proved_upstream_without_delivery_query(self):
        report = self.delivery_and_upstream()
        self.assertEqual(report["state"], "confirmed_partition")
        self.assertEqual(report["first"], "ads.retention.retained")
        self.assertEqual(report["steps"][0]["comparison"]["status"], "no_readback")

    def test_missing_original_delivery_version_preserves_upstream_only(self):
        report = self.delivery_and_upstream(bind_original=False)
        self.assertEqual(report["state"], "upstream_observed")
        self.assertEqual(report["upstream_differences"], ["ads.retention.retained"])
        self.assertIsNone(report["first"])

    def test_partition_names_can_change_but_mapping_cannot_swap_dates(self):
        scope = packet()["steps"][0]["scope"]
        scope["physical"] = {
            "right": {
                "partition": {"day": "2030-12-01"},
                "source": "mapping",
                "mapping_evidence": {
                    "original_partition": scope["partition"],
                    "physical_partition": {"day": "2030-12-01"},
                },
            }
        }
        with self.assertRaisesRegex(ValueError, "authorized partition"):
            bounded_queries(scope)
        scope["physical"]["right"].update(partition={"day": "20301202"})
        scope["physical"]["right"]["mapping_evidence"]["physical_partition"] = {"day": "20301202"}
        self.assertIn("20301202", bounded_queries(scope)["right"])

    def test_empty_g_and_other_days(self):
        p = packet()
        p["field"]["partition"] = ""
        with self.assertRaisesRegex(ValueError, "frozen partition"):
            with self.db:
                save(self.db, p)
        p["steps"] = []
        save(self.db, p)
        self.assertEqual(self.report()["state"], "no_partition")
        self.assertEqual(bounded_queries({"partition": ""}), {"left": None, "right": None})

    def test_scope_cannot_broaden_to_same_month(self):
        p = packet()
        p["steps"][0]["scope"]["partition"] = {"ds": "2030-12-01"}
        with self.assertRaisesRegex(ValueError, "frozen partition"):
            save(self.db, p)

    def test_cache_conflict_and_unsuccessful_instance(self):
        m = metadata("left")
        key = cache(self.db, m, sql("left"))
        self.assertEqual(key, cache(self.db, m, sql("left")))
        with self.assertRaisesRegex(ValueError, "changed"):
            cache(self.db, m, sql("left") + " ")
        with self.assertRaisesRegex(ValueError, "successful"):
            cache(self.db, dict(m, status="failed"), sql("left"))

    def test_sample_and_full_observations_do_not_replace_one_another(self):
        p = self.produced()
        sample = copy.deepcopy(p["steps"][0])
        for item in [sample["scope"], *sample["pair"].values()]:
            item["selection"] = {"mode": "keys", "keys": [["role-1"]]}
        sign(sample)
        p["steps"] = [sample]
        save(self.db, p)
        self.assertEqual(self.report()["state"], "confirmed_selection")
        save(self.db, self.produced())
        r = self.report()
        self.assertEqual(len(r["steps"]), 2)
        self.assertEqual(len(r["findings"]), 2)
        self.assertEqual(r["state"], "confirmed_partition")

    def test_cache_reuse_and_observation_retry(self):
        p = self.produced()
        save(self.db, p)
        self.report()
        cached = self.db.execute("SELECT id,field,parser FROM ast_cache ORDER BY id,field").fetchall()
        self.assertEqual(len(cached), 4)  # value and account key for each writing instance
        self.report()
        self.assertEqual(
            self.db.execute("SELECT id,field,parser FROM ast_cache ORDER BY id,field").fetchall(), cached
        )
        save(self.db, p)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM steps").fetchone()[0], 1)
        step = p["steps"][0]
        step["pair"]["right"]["query_id"] = "new-receipt"
        with self.assertRaisesRegex(ValueError, "Stale"):
            save(self.db, p)
        p["replaces"] = {branch(step["scope"]): 1}
        save(self.db, p)
        self.assertEqual(self.report()["steps"][0]["revision"], 2)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM steps").fetchone()[0], 2)

    def test_compact_published_views_and_private_raw_recovery(self):
        p = self.produced()
        save(self.db, p)
        out = self.path.parent / "out"
        export(self.db, out)
        self.assertEqual(
            {f.name for f in out.iterdir()}, {"fields.csv", "steps.csv", "permissions.json", "lineage.json"}
        )
        report = (out / "lineage.json").read_text()
        self.assertNotIn("role-1", report)
        self.assertIn("key_hmac", report)
        self.assertIn("value_hmac", report)
        summary = list(csv.reader((out / "fields.csv").read_text().splitlines()))
        self.assertEqual(summary[1][3:7], ["已确认本分区首差", "ADS", "ads.retention", "retained"])
        self.assertEqual(self.path.stat().st_mode & 0o077, 0)
        self.assertIn("role-1", self.db.execute("SELECT payload FROM steps").fetchone()[0])

    def join_packet(self):
        p = packet()
        root = p["steps"][0]
        root["producers"] = {}
        for side, delta in (("left", 0), ("right", 1)):
            m = metadata(side)
            m["input_versions"] = {tab: tab + "-" + side for tab in ("dwd.activity", "dim.platform")}
            text = (
                "INSERT OVERWRITE ads.retention PARTITION(ds='2030-12-02') "
                f"SELECT a.account, a.r2 * b.weight + {delta} AS retained "
                "FROM dwd.activity a JOIN dim.platform b ON a.cid=b.cid "
                "WHERE a.ds='2030-12-02' AND b.ds='2030-12-02'"
            )
            root["producers"][side] = cache(self.db, m, text)
            root["pair"][side]["rows"][0]["retained"] = 20 + delta
        for tab, col, k, key, val in (
            ("dwd.activity", "r2", "account", "role-1", 10),
            ("dwd.activity", "cid", "account", "role-1", 9),
            ("dim.platform", "weight", "cid", 9, 2),
        ):
            scope = dict(root["scope"], table=tab, field=col, keys=[k])
            step = {"scope": scope, "pair": {}}
            for side in ("left", "right"):
                r = dict(
                    root["pair"][side],
                    table=tab,
                    field=col,
                    keys=[k],
                    rows=[{k: key, col: val}],
                    snapshot=tab + "-" + side,
                    query_id=col + "-" + side,
                )
                step["pair"][side] = r
            sign(step)
            p["steps"].append(step)
        return p

    def test_complete_join_key_and_value_evidence_can_identify_the_boundary(self):
        p = self.join_packet()
        save(self.db, p)
        report = self.report()
        self.assertEqual(report["first"], "ads.retention.retained")
        step = report["steps"][0]
        self.assertEqual(step["local_proof"], "all_as_run_inputs_equal")
        self.assertEqual(len(step["input_witnesses"]), 3)

    def test_missing_join_key_prevents_first_even_when_value_inputs_match(self):
        p = self.join_packet()
        p["steps"] = [s for s in p["steps"] if s["scope"]["field"] != "cid"]
        save(self.db, p)
        report = self.report()
        self.assertIsNone(report["first"])
        self.assertTrue(any(x["field"] == "cid" and "join" in x["roles"] for x in report["next_inputs"]))

    def test_monthly_source_range_remains_a_specific_blocker(self):
        p = self.produced()
        step = p["steps"][0]
        for side in ("left", "right"):
            m = dict(metadata(side), instance="monthly-" + side)
            text = (
                "INSERT OVERWRITE ads.retention PARTITION(ds='2030-12-02') "
                "SELECT a.account, SUM(a.r2) FROM dwd.activity a "
                "WHERE a.ds BETWEEN '2030-12-01' AND '2030-12-02' GROUP BY a.account"
            )
            step["producers"][side] = cache(self.db, m, text)
        save(self.db, p)
        report = self.report()
        self.assertIsNone(report["first"])
        self.assertEqual({r["table"] for r in report["range_blockers"]}, {"dwd.activity"})
        self.assertEqual({r["environment"] for r in report["range_blockers"]}, {"source", "target"})

    def test_permission_list_references_actual_denied_column(self):
        p = packet()
        q = p["steps"][0]["pair"]["right"]
        q.update(
            status="denied",
            error={
                "code": "PERMISSION_DENIED",
                "message": "read refused",
                "denial": {"table": q["table"], "scope": "column", "fields": ["retained"]},
            },
        )
        q.pop("rows")
        save(self.db, p)
        out = self.path.parent / "out"
        export(self.db, out)
        items = json.loads((out / "permissions.json").read_text())
        self.assertEqual(
            [(i["environment"], i["table"], i["fields"]) for i in items],
            [("target", "ads.retention", ["retained"])],
        )
        self.assertEqual(items[0]["evidence"][0]["receipt"], q["query_id"])
        self.assertIsNone(self.report()["first"])


if __name__ == "__main__":
    unittest.main()
