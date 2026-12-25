"""End-to-end rule fixtures. Expected outputs are supplied independently of the rule evaluators."""

from datetime import date, timedelta
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

SKILL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SKILL / "scripts"))
from auto_trace import automate
from dispatch import Fixture
from sample import automatic, fixture
from trace_queue import TraceQueue
from trace import connect, describe, plain


DAY = "2030-11-30"
PART = {"ds": DAY}
SIDES = ("left", "right")


def scenario(select, output, sources, sample=False):
    """sources are keyed by table and contain two independently supplied row sets."""
    config = {"fields": [dict(id="1", table="dm.output", column="value", partition=PART,
                              source="fixture:delivery", environments=dict(zip(SIDES, SIDES)),
                              selection={"mode": "keys", "keys": [[1]]} if sample else {"mode": "all"})],
              "reads": [], "tables": {}, "producers": []}
    data = {"rows": {s: {} for s in SIDES}}
    for table, rows in {"dm.output": output, **sources}.items():
        fields = sorted({k for pair in rows for row in pair for k in row} | {"ds"})
        columns = {k: "string" if k == "ds" else "bigint" for k in fields}
        keys = ["event"] if "event" in columns else ["id"]
        config["tables"][table] = dict(columns=columns, partition_keys=["ds"], keys=keys, lightweight=True)
        if table != "dm.output":
            config["tables"][table]["origin"] = "fixture:raw"
        days = {r.get("ds", DAY) for batch in rows for r in batch} or {DAY}
        for side, local in zip(SIDES, rows):
            data["rows"][side][table] = [dict(PART, **r) for r in local]
            for day in sorted(days):
                config["reads"].append(dict(environment=side, table=table, partition={"ds": day}, permission="reader-1",
                                            snapshot=table + "/" + side,
                                            visibility={"extent": "partition", "source": "fixture:full"}))
    data["schemas"] = {k: v["columns"] for k, v in config["tables"].items()}
    for i, side in enumerate(SIDES):
        meta = dict(environment=side, engine="SPARK", instance="output-" + side, source="fixture:instance",
                    status="succeeded", kind="as_run", table="dm.output", dialect="spark", partition=PART,
                    target_columns=["id", "value"], output_version="dm.output/" + side,
                    input_versions={t: t + "/" + side for t in sources})
        body = select[i] if isinstance(select, tuple) else select
        config["producers"].append({"metadata": meta, "sql": f"INSERT OVERWRITE dm.output PARTITION(ds='{DAY}') " + body})
    return config, data


def outputs(left, right):
    return tuple([dict(id=1, value=v)] for v in (left, right))


class TestAutomatic(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def run_case(self, config, data, attempt=None, name="run"):
        folder = self.root / name
        folder.mkdir(exist_ok=True)
        rows = folder / "fixture.json"
        rows.write_text(json.dumps(data))
        args = SimpleNamespace(db=folder / "trace.db", fixture=rows, workers=2, out=None, retry=attempt)
        queue = TraceQueue(folder, Fixture(rows), poll=0.005)
        result = automate(config, queue, args)
        self.summary = result["summary"]
        self.queue = queue
        return result["fields"][0]

    def known(self, config, data):
        field = self.run_case(config, data)
        self.assertIsNone(field["handoff"], field["handoff"] and field["handoff"]["questions"])
        self.assertFalse(field["blocked"])
        return field

    def test_public_cli_multi_layer_zero_model_and_resume(self):
        cmd = [str(SKILL / "trace")]
        for part in ("auto", "rows"):
            (self.root / part).write_bytes(subprocess.check_output([*cmd, "example", part]))
        command = [*cmd, "auto", "auto", "--fixture", "rows", "--work", "work",
                   "--db", "evidence.db", "--out", "export"]
        one, two = [json.loads(subprocess.check_output(command, cwd=self.root, timeout=30)) for _ in range(2)]
        self.assertEqual(one["summary"]["new_executions"], 6)
        self.assertEqual(two["summary"]["new_executions"], 0)
        self.assertEqual(one["fields"], two["fields"])
        field = one["fields"][0]
        self.assertEqual((field["state"], field["first"]), ("confirmed_selection", "ads.retention.active"))
        self.assertEqual([e["status"] for e in field["evidence"]], ["different", "different", "equal"])
        from trace_decisions import preview, query_ids
        self.assertEqual(preview(one), {"actions": {"selection": 1}})
        self.assertEqual(len(query_ids(field)), 6)
        self.assertIsNone(field["handoff"])
        self.assertTrue((self.root / "export/lineage.json").exists())
        from dashboard import snapshot
        ledger = self.root / "evidence.db"
        before = ledger.read_bytes()
        data = snapshot(self.root, ledger)
        self.assertEqual(before, ledger.read_bytes())
        trace, = data["traces"]
        self.assertEqual({j["traceRow"] for j in data["jobs"]}, {trace["row"]})
        self.assertNotIn("_ref", json.dumps(data))
        self.assertEqual((trace["first"],trace["extent"]),("ads.retention","selection"))
        self.assertEqual(len(trace["jobIds"]),6)
        self.assertEqual({f for j in data["jobs"] for f in j["fields"]},
                         {"ads.retention.active","dm.cohort.retained","dwd.activity.r2"})
        self.assertEqual({(a,b) for a,b,roles in trace["fieldEdges"] if ("left","value") in roles},
                         {("ads.retention.active","dm.cohort.retained"),("dwd.activity.r2","ads.retention.active")})
        self.assertEqual([v for _,_,v in trace["checks"]],["different","different","equal"])
        self.assertEqual({(a,b) for a,b,_ in data["edges"]},
                         {("ads.retention","dm.cohort"),("dwd.activity","ads.retention")})

    def test_dashboard_keeps_fields_on_one_table_separate(self):
        from dashboard import snapshot
        cfg, data = automatic(), fixture()
        cfg["fields"].append(dict(cfg["fields"][0],id="auto-2",column="paid"))
        cfg["tables"]["dm.cohort"]["columns"]["paid"] = "bigint"
        cfg["tables"]["ads.retention"]["columns"]["paid_today"] = "bigint"
        for tables in data["rows"].values():
            tables["dm.cohort"][0]["paid"] = 1
            tables["ads.retention"][0]["paid_today"] = 1
        for p in cfg["producers"]:
            if p["metadata"]["table"] == "dm.cohort":
                p["metadata"]["target_columns"].append("paid")
                p["sql"] = p["sql"].replace("s.active FROM", "s.active,s.paid_today FROM")
        self.run_case(cfg,data)
        snap = snapshot(self.root/"run")
        a,b = snap["traces"]
        self.assertEqual((a["origin"], b["first"]), ("ads.retention.active",None))
        self.assertEqual(b["checks"],[["dm.cohort","paid","equal"]])
        self.assertEqual((len(a["jobIds"]),len(b["jobIds"])), (6,2))
        self.assertTrue(set(a["jobIds"]).isdisjoint(b["jobIds"]))
        self.assertNotIn("paid_today",json.dumps(a["fieldEdges"]))
        self.assertNotIn("ads.retention.active",json.dumps(b["fieldEdges"]))
        for i in b["jobIds"]:
            self.assertEqual(snap["jobs"][i]["fields"],["dm.cohort.paid"])

    def test_known_rules_and_unresolved_handoff_use_no_external_process_or_socket(self):
        cfg, data = automatic(), fixture()
        with patch("socket.socket.connect", side_effect=AssertionError("network")) as network, \
                patch("subprocess.Popen", side_effect=AssertionError("model subprocess")) as launch:
            self.assertEqual(self.known(cfg, data)["state"], "confirmed_selection")
            cfg["producers"] = []
            self.assertEqual(self.run_case(cfg, data, name="unknown")["state"], "handoff")
        network.assert_not_called()
        launch.assert_not_called()

    def test_parser_rejection_is_not_a_permission_finding(self):
        cfg, data = automatic(), fixture()
        data["errors"] = {"target": {"dm.cohort": "No partition predicate found (PERMISSION_DENIED)"}}
        field = self.run_case(cfg, data)
        self.assertEqual(field["blocked"][0]["reason"], "execution_failed")
        self.assertIsNone(field["handoff"])

    def test_auto_rejects_unbound_dates_and_malformed_flags_before_reading(self):
        cfg, data = automatic(), fixture()
        cfg["reads"][0]["snapshot"] = "2030-12-02"
        result = self.run_case(cfg, data)
        self.assertEqual(result["blocked"][0]["reason"], "missing_version")
        self.assertEqual(self.summary["new_executions"], 0)
        cfg = automatic()
        cfg["tables"]["dm.cohort"]["lightweight"] = "false"
        with self.assertRaisesRegex(ValueError, "lightweight"):
            self.run_case(cfg, data, name="invalid")

    def test_two_independent_origins_and_one_unsupported_field_share_one_pair(self):
        cfg, data = automatic(), fixture()
        cfg["fields"].extend([dict(cfg["fields"][0], id="second"),
                              dict(cfg["fields"][0], id="unbound", row_scope={"app": 5})])
        rows = self.root / "data.json"
        rows.write_text(json.dumps(data))
        opts = SimpleNamespace(db=self.root / "trace.db", fixture=rows, workers=2, out=None, retry=None)
        result = automate(cfg, TraceQueue(self.root, Fixture(rows)), opts)
        self.assertEqual([r["state"] for r in result["fields"]], ["confirmed_selection", "confirmed_selection", "handoff"])
        self.assertEqual(result["summary"]["new_executions"], 6)
        modes = result["summary"]["modes"]
        self.assertGreaterEqual(modes["inflight"], 2)
        self.assertEqual(modes["inflight"] + modes.get("exact-cache", 0), 6)

    def test_partition_and_selection_boundaries_and_unneeded_producer(self):
        cfg, data = automatic(), fixture()
        cfg["fields"][0]["selection"] = {"mode": "all"}
        field = self.known(cfg, data)
        self.assertEqual(field["state"], "confirmed_partition")
        for read in cfg["reads"]:
            read.pop("visibility")
        field = self.run_case(cfg, data, name="hidden")
        self.assertEqual((field["state"], field["extent"]), ("confirmed_selection", "selection"))
        data["rows"]["target"]["dm.cohort"][0]["retained"] = 0
        field = self.run_case(cfg, data, name="equal")
        self.assertEqual(field["state"], "equal")
        self.assertEqual(self.summary["new_executions"], 2)

    def test_aggregates_keep_row_multiplicity_and_nulls(self):
        for func, values in [("SUM(a.amount)", (10, 5)), ("COUNT(*)", (3, 2)), ("COUNT(a.amount)", (2, 1))]:
            with self.subTest(func=func):
                records = [dict(event=1, id=1, amount=5), dict(event=2, id=1, amount=None)]
                cfg, data = scenario(f"SELECT a.id,{func} FROM raw.a a WHERE a.ds='{DAY}' GROUP BY a.id",
                                     outputs(*values), {"raw.a": (records + [dict(event=3, id=1, amount=5)], records)})
                field = self.run_case(cfg, data, name=func)
                self.assertIsNone(field["handoff"], field["handoff"] and field["handoff"]["questions"])
                self.assertIn(func.split("(")[0].lower(), field["rules"][0]["rules"])
                self.assertEqual(field["rules"][0]["evidence"]["left"]["input_rows"]["raw.a"], 3)

    def test_join_missing_and_duplicate_amplification(self):
        sql = ("SELECT a.id, SUM(COALESCE(b.amount,0)) FROM raw.a a LEFT JOIN raw.b b "
               f"ON a.id=b.owner AND b.ds='{DAY}' WHERE a.ds='{DAY}' GROUP BY a.id")
        a = [dict(id=1)]
        rows = [dict(owner=1, event=5, amount=4), dict(owner=1, event=6, amount=4)]
        field = self.known(*scenario(sql, outputs(8, 0), {"raw.a": (a, a), "raw.b": (rows, [dict(event=7, owner=2, amount=2)])}))
        self.assertTrue({"join_missing", "join_amplification", "sum", "null_default"} <= set(field["rules"][0]["rules"]))
        self.assertEqual(field["rules"][0]["evidence"]["right"]["unmatched_left"], 1)
        self.assertEqual(field["rules"][0]["evidence"]["left"]["extra_matches"], 1)

    def test_where_filter_uses_actual_condition(self):
        queries = tuple(f"SELECT a.id,a.amount FROM raw.a a WHERE a.ds='{DAY}' AND a.enabled={flag}" for flag in (1, 0))
        rows = [dict(id=1, amount=8, enabled=1)]
        field = self.known(*scenario(queries, ([dict(id=1, value=8)], []), {"raw.a": (rows, rows)}))
        self.assertEqual(field["rules"][0]["evidence"]["right"]["filtered_out"], 1)
        self.assertIn("where_filter", field["rules"][0]["rules"])

    def test_rolling_seven_and_thirty_days_and_missing_day(self):
        for width in (7, 30):
            start = date.fromisoformat(DAY) - timedelta(days=width - 1)
            rows = [dict(ds=str(start + timedelta(days=i)), id=1, amount=2) for i in range(width)]
            sql = f"SELECT a.id,SUM(a.amount) FROM raw.a a WHERE a.ds BETWEEN '{start}' AND '{DAY}' GROUP BY a.id"
            cfg, data = scenario(sql, outputs(2 * width, 2 * width - 2), {"raw.a": (rows, rows[1:])}, sample=True)
            field = self.run_case(cfg, data, name=f"w{width}")
            self.assertIsNone(field["handoff"], field["handoff"] and field["handoff"]["questions"])
            self.assertFalse(field["blocked"])
            self.assertEqual(field["rules"][0]["evidence"]["left"]["days"], width)
            self.assertEqual(len(field["evidence"]), width + 1)
            self.assertEqual(field["extent"], "selection")
            self.assertEqual([e["scope"]["partition"]["ds"] for e in field["evidence"][1:] if e["status"] == "different"], [str(start)])
            cfg["reads"] = [r for r in cfg["reads"] if not (r["table"] == "raw.a" and r["partition"]["ds"] == str(start))]
            field = self.run_case(cfg, data, name=f"gap{width}")
            self.assertEqual(field["state"], "blocked")
            self.assertIsNone(field["first"])
            self.assertEqual(self.summary["requests"], 2 * width)

    def test_cumulative_previous_day_and_increment(self):
        sql = (f"SELECT a.id, p.balance + a.delta FROM raw.today a JOIN raw.previous p "
               f"ON a.id=p.id AND p.ds='2030-11-29' WHERE a.ds='{DAY}'")
        old = [dict(id=1, ds="2030-11-29", balance=20)]
        field = self.known(*scenario(sql, outputs(23, 25),
                                     {"raw.previous": (old, old), "raw.today": ([dict(id=1, delta=3)], [dict(id=1, delta=5)])}))
        self.assertIn("cumulative_delta", field["rules"][0]["rules"])
        self.assertEqual(field["rules"][0]["input_partitions"]["raw.previous"], [{"ds": "2030-11-29"}])

    def test_ties_require_actual_top_candidates(self):
        queries = (
            f"SELECT a.id,MAX_BY(a.v,a.ts) FROM raw.a a WHERE a.ds='{DAY}' GROUP BY a.id",
            "SELECT r.id,r.v FROM (SELECT a.id,a.v,ROW_NUMBER() OVER(PARTITION BY a.id ORDER BY a.ts DESC) rn "
            f"FROM raw.a a WHERE a.ds='{DAY}') r WHERE r.rn=1",
        )
        rows = [dict(id=1, event=i, v=v, ts=t) for i, (v, t) in enumerate([(4, 3), (6, 3), (9, 2)])]
        for i, sql in enumerate(queries):
            cfg, data = scenario(sql, outputs(4, 6), {"raw.a": (rows, rows)})
            field = self.run_case(cfg, data, name=f"tie{i}")
            self.assertIsNone(field["handoff"], field["handoff"] and field["handoff"]["questions"])
            self.assertIn("ordering_tie", field["rules"][0]["rules"])
            self.assertEqual(field["rules"][0]["evidence"]["left"]["top_ties"][0]["candidates"], 2)
            data["rows"]["right"]["dm.output"][0]["value"] = 9
            field = self.run_case(cfg, data, name=f"nonwinner{i}")
            self.assertEqual(field["state"], "handoff")
            self.assertIsNone(field["first"])

    def test_permission_retry_and_independent_sibling(self):
        sql = (f"SELECT a.id,a.v FROM raw.a a JOIN raw.b b ON a.id=b.id AND b.ds='{DAY}' WHERE a.ds='{DAY}'")
        b = [dict(id=1)]
        cfg, data = scenario(sql, outputs(8, 5), {"raw.a": ([dict(id=1, v=8)], [dict(id=1, v=5)]), "raw.b": (b, b)})
        data["errors"] = {"right": {"raw.a": "PERMISSION_DENIED raw.a"}}
        field = self.run_case(cfg, data)
        self.assertEqual(field["state"], "blocked")
        self.assertEqual(field["blocked"][0]["reason"], "permission")
        self.assertIsNone(field["handoff"])
        self.assertTrue(any(e["scope"]["table"] == "raw.b" and e["status"] == "equal" for e in field["evidence"]))
        del data["errors"]
        field = self.run_case(cfg, data, attempt="after-grant")
        self.assertFalse(field["blocked"])
        self.assertIsNone(field["handoff"])
        self.assertEqual(self.summary["new_executions"], 1)
        resumed = self.run_case(cfg, data)
        self.assertEqual(resumed, field)
        self.assertEqual(self.summary["new_executions"], 0)

    def test_unknown_logic_version_conflict_and_cycle_handoff(self):
        for mode in ("no_lineage", "unknown", "conflict", "cycle"):
            cfg, data = automatic(), fixture()
            if mode == "no_lineage":
                cfg["producers"] = []
            for writer in cfg["producers"]:
                if writer["metadata"]["table"] != "dm.cohort":
                    continue
                if mode == "unknown":
                    writer["sql"] = writer["sql"].replace("s.active", "unbound_udf(s.active)")
                if mode == "conflict":
                    writer["metadata"]["input_versions"]["ads.retention"] = "stale"
                if mode == "cycle":
                    writer["sql"] = writer["sql"].replace("ads.retention", "dm.cohort").replace("s.active", "s.retained")
                    writer["metadata"]["input_versions"] = {"dm.cohort": writer["metadata"]["output_version"]}
            field = self.run_case(cfg, data, name=mode)
            self.assertEqual(field["state"], "handoff", mode)
            self.assertIsNone(field["first"])
            self.assertTrue(field["handoff"]["checked"][0]["query_ids"]["left"])
            self.assertEqual(self.summary["new_executions"], 2)
            self.assertTrue(field["handoff"]["questions"][0]["scope"]["partition"])

    def test_conflicting_replay_blocks_a_superficial_boundary(self):
        cfg, data = automatic(), fixture()
        data["rows"]["source"]["dm.cohort"][0]["retained"] = 14
        field = self.run_case(cfg, data)
        self.assertEqual(field["state"], "handoff")
        self.assertIsNone(field["first"])
        self.assertIn("conflict", field["handoff"]["questions"][0]["question"])
        self.assertEqual(self.run_case(cfg, data), field)
        self.assertEqual(self.summary["new_executions"], 0)

    def test_per_partition_versions_bare_columns_and_missing_binding(self):
        cfg, data = automatic(), fixture()
        for writer in cfg["producers"]:
            writer["metadata"]["input_versions"] = {
                t: {"2030-12-02": version} for t, version in writer["metadata"]["input_versions"].items()
            }
            for column in ("account", "active", "ds", "r2"):
                writer["sql"] = writer["sql"].replace("s." + column, column)
            writer["sql"] = writer["sql"].replace(" s WHERE", " WHERE")
        result = self.known(cfg, data)
        self.assertEqual(result["first"], "ads.retention.active")
        for field in ("snapshot", "permission"):
            value = cfg["reads"][0].pop(field)
            result = self.run_case(cfg, data, name=field)
            self.assertEqual(result["state"], "blocked")
            self.assertIsNone(result["handoff"])
            self.assertEqual(self.summary["new_executions"], 0)
            cfg["reads"][0][field] = value

    def test_null_shape_does_not_override_conflicting_literal(self):
        a = [dict(id=1)]
        statements = tuple(f"SELECT id,{value} FROM raw.a WHERE ds='{DAY}'" for value in ("CAST(NULL AS BIGINT)", "1"))
        cfg, data = scenario(statements, outputs(None, 999), {"raw.a": (a, a)})
        result = self.run_case(cfg, data)
        self.assertIsNone(result["first"])
        self.assertEqual(result["state"], "handoff")
        data["rows"]["right"]["dm.output"][0]["value"] = 1
        result = self.run_case(cfg, data, name="verified")
        self.assertEqual(result["first"], "dm.output.value")
        cfg["reads"] = [r for r in cfg["reads"] if r["table"] == "dm.output"]
        blocked = self.run_case(cfg, data, name="unreadable")
        self.assertEqual(blocked["state"], "blocked")
        db = connect(self.root / "unreadable/trace.db")
        self.addCleanup(db.close)
        self.assertIsNone(describe(db, "1")["first"])

    def test_sparse_rolling_input_only_counts_verified_absence(self):
        sql = f"SELECT id,SUM(amount) FROM raw.a WHERE ds BETWEEN '2030-11-24' AND '{DAY}' GROUP BY id"
        records = [dict(id=9, amount=5, ds=f"2030-11-{i}") for i in range(24, 30)]
        cfg, data = scenario(sql, outputs(2, 1), {"raw.a": (records + [dict(id=1, amount=2)],
                                                          records + [dict(id=1, amount=1)])}, sample=True)
        field = self.known(cfg, data)
        self.assertEqual(sum(e["status"] == "absent_inputs" for e in field["evidence"]), 6)
        self.assertEqual(field["extent"], "selection")
        for read in cfg["reads"]:
            read.pop("visibility")
        field = self.run_case(cfg, data, name="limited")
        self.assertEqual(field["state"], "blocked")

    def test_tampered_projection_cannot_certify_a_first_difference(self):
        cfg, data = automatic(), fixture()
        self.known(cfg, data)
        db = connect(self.root / "run/trace.db")
        self.addCleanup(db.close)
        rev, raw = db.execute("SELECT revision,payload FROM steps ORDER BY revision LIMIT 1").fetchone()
        step = json.loads(raw)
        step["pair"]["left"]["execution"]["job"] = "forged-mapping"
        db.execute("UPDATE steps SET payload=? WHERE revision=?", (plain(step), rev))
        self.assertIsNone(describe(db, "auto-1")["first"])
