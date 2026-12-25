"""Exercise full-input boundary decisions using offline receipt and SQL fixtures."""

import copy
from hashlib import sha256
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from boundary import equal_input_cut
from evidence import SIDES, build_query, compare
from production import lineage


DAY = "2030-12-03"
G = {"ds": DAY}
ENVIRONMENTS = {"left": "环境 A", "right": "环境 B"}
ENGINES = dict.fromkeys(SIDES, "SPARK")
SOURCES = ("dim.role", "dwd.payment")


def snapshots(table):
    return {side: f"{table}:snapshot:{side}" for side in SIDES}


def observed(table, column, key, left, right):
    identity = f"{table}.{column}"
    scope = {
        "table": table,
        "field": column,
        "keys": [key],
        "selection": {"mode": "all"},
        "partition": G,
        "environments": ENVIRONMENTS,
        "engines": ENGINES,
    }
    pair = {
        side: {
            "table": table,
            "field": column,
            "keys": [key],
            "partition": G,
            "selection": scope["selection"],
            "rows": [{key: k, column: v} for k, v in values],
            "environment": ENVIRONMENTS[side],
            "engine": ENGINES[side],
            "snapshot": snapshots(table)[side],
            "query_id": f"{identity}:{side}",
            "status": "success",
            "complete": True,
        }
        for side, values in (("left", left), ("right", right))
    }
    node = {"branch_id": identity, "scope": scope, "_step": {"pair": pair}}
    readback(node)
    return node


def readback(node):
    scope, pair = node["scope"], node["_step"]["pair"]
    for side in SIDES:
        pair[side]["sql_sha256"] = sha256(build_query(scope, side).encode()).hexdigest()
    node["comparison"] = compare(pair, scope)
    node["query_bound"] = True


def sql(default_fee, source_day=DAY, extra_join="", amount="o.amount"):
    return f"""
        INSERT OVERWRITE TABLE ads.role_revenue PARTITION(ds='{DAY}')
        SELECT r.role_id, SUM({amount} - COALESCE(o.fee,{default_fee})) AS received
        FROM dim.role r
        {extra_join}
        LEFT JOIN dwd.payment o ON r.role_id=o.owner_id AND o.ds='{source_day}'
        WHERE r.ds='{DAY}' AND r.enabled=1
        GROUP BY r.role_id, r.zone
        HAVING COUNT(o.payment_status)>0
    """


def profiles(node, side, statement, **options):
    table, column = node["scope"]["table"], node["scope"]["field"]
    meta = {
        "table": table,
        "partition": G,
        "dialect": "spark",
        "target_columns": [*node["scope"]["keys"], column],
        "output_version": snapshots(table)[side],
        "input_versions": {source: snapshots(source)[side] for source in SOURCES},
        **options,
    }
    node["_meta"][side] = meta
    node["lineage"][side] = lineage(statement, meta, column)
    node["key_lineage"][side] = {key: lineage(statement, meta, key) for key in node["scope"]["keys"]}


class EqualInputCutTests(unittest.TestCase):
    def setUp(self):
        self.target = observed(
            "ads.role_revenue", "received", "role_id", [(11, 10), (12, 12)], [(11, 9), (12, 11)]
        )
        self.target.update(as_run=True, lineage={}, key_lineage={}, _meta={})
        profiles(self.target, "left", sql(0))
        profiles(self.target, "right", sql(1))
        self.nodes = {self.target["branch_id"]: self.target}
        source_projections = (
            ("dim.role", "enabled", "role_id", [(11, 1), (12, 1)]),
            ("dim.role", "zone", "role_id", [(11, "A"), (12, "B")]),
            ("dwd.payment", "owner_id", "payment_id", [(501, 11), (502, 12)]),
            ("dwd.payment", "amount", "payment_id", [(501, 10), (502, 12)]),
            ("dwd.payment", "fee", "payment_id", [(501, None), (502, None)]),
            ("dwd.payment", "payment_status", "payment_id", [(501, "ok"), (502, "ok")]),
        )
        for table, column, key, values in source_projections:
            node = observed(table, column, key, values, list(reversed(values)))
            self.nodes[node["branch_id"]] = node

    def test_whole_join_input_proof_reuses_keys_and_original_partition_predicates(self):
        self.assertEqual(self.target["comparison"]["status"], "different")
        self.assertEqual(
            equal_input_cut(self.target, self.nodes), sorted(set(self.nodes) - {self.target["branch_id"]})
        )

    def test_missing_join_filter_group_or_value_projection_blocks_certificate(self):
        for branch in (
            "dwd.payment.owner_id",
            "dwd.payment.payment_status",
            "dim.role.enabled",
            "dim.role.zone",
            "dwd.payment.fee",
        ):
            with self.subTest(branch=branch):
                nodes = dict(self.nodes)
                del nodes[branch]
                self.assertIsNone(equal_input_cut(self.target, nodes))

    def test_unknown_snapshot_on_either_side_blocks_certificate(self):
        for side in SIDES:
            with self.subTest(side=side):
                nodes = copy.deepcopy(self.nodes)
                del nodes["dwd.payment.fee"]["_step"]["pair"][side]["snapshot"]
                self.assertIsNone(equal_input_cut(self.target, nodes))

    def test_stale_or_unbound_materialized_reads_block_certificate(self):
        for key, value in (("snapshot", "newer"), ("sql_sha256", None)):
            with self.subTest(key=key):
                nodes = copy.deepcopy(self.nodes)
                source = nodes["dwd.payment.fee"]
                source["_step"]["pair"]["left"][key] = value
                if key == "sql_sha256":
                    source["query_bound"] = False
                self.assertIsNone(equal_input_cut(self.target, nodes))
        self.target["as_run"] = False
        self.assertIsNone(equal_input_cut(self.target, self.nodes))

    def test_equal_columns_with_different_key_sets_cannot_be_joined(self):
        values = [(501, 10), (700, 12)]
        self.nodes["dwd.payment.amount"] = observed("dwd.payment", "amount", "payment_id", values, values)
        self.assertEqual(self.nodes["dwd.payment.amount"]["comparison"]["status"], "equal")
        self.assertIsNone(equal_input_cut(self.target, self.nodes))

    def test_equal_values_with_different_declared_grains_do_not_cover_joint_values(self):
        values = [(11, 10), (12, 12)]
        self.nodes["dwd.payment.amount"] = observed("dwd.payment", "amount", "owner_id", values, values)
        self.assertIsNone(equal_input_cut(self.target, self.nodes))

    def test_matching_multisets_with_duplicate_keys_do_not_prove_joint_values(self):
        values = [(501, 10), (501, 10), (502, 12)]
        self.nodes["dwd.payment.amount"] = observed("dwd.payment", "amount", "payment_id", values, values)
        self.assertEqual(self.nodes["dwd.payment.amount"]["comparison"]["status"], "equal")
        self.assertIsNone(equal_input_cut(self.target, self.nodes))

    def test_sample_and_row_scoped_readbacks_cannot_prove_boundary(self):
        scopes = (
            {"selection": {"mode": "keys", "keys": [[501], [502]]}},
            {"row_scope": {"currency": "USD"}},
        )
        for restriction in scopes:
            with self.subTest(restriction=restriction):
                nodes = copy.deepcopy(self.nodes)
                source = nodes["dwd.payment.fee"]
                source["scope"].update(restriction)
                for receipt in source["_step"]["pair"].values():
                    receipt.update(restriction)
                readback(source)
                self.assertEqual(source["comparison"]["status"], "equal")
                self.assertIsNone(equal_input_cut(self.target, nodes))

    def test_aggregate_equality_does_not_cover_input_rows(self):
        source = self.nodes["dwd.payment.amount"]
        source["scope"].update(observation="aggregate", keys=[])
        for receipt in source["_step"]["pair"].values():
            receipt.update(observation="aggregate", keys=[], rows=[{"amount": 22}])
        source["comparison"] = compare(source["_step"]["pair"], source["scope"])
        self.assertEqual(source["comparison"]["status"], "aggregate_equal")
        self.assertIsNone(equal_input_cut(self.target, self.nodes))

    def test_unknown_cross_day_and_nondeterministic_queries_block_certificate(self):
        statements = (
            sql(1, source_day="2030-12-02"),
            sql(1).replace(f" AND o.ds='{DAY}'", ""),
            sql(1, amount="o.amount + RAND()"),
        )
        for statement in statements:
            with self.subTest(statement=statement):
                target = copy.deepcopy(self.target)
                profiles(target, "right", statement)
                self.assertTrue(target["lineage"]["right"]["flags"])
                self.assertIsNone(equal_input_cut(target, self.nodes))

    def test_ambiguous_self_alias_source_reads_block_certificate(self):
        statement = sql(
            1, extra_join=f"LEFT JOIN dim.role parent ON r.role_id=parent.role_id AND parent.ds='{DAY}'"
        )
        profiles(self.target, "right", statement)
        self.assertEqual(
            [read["status"] for read in self.target["lineage"]["right"]["input_reads"]],
            ["same_g", "same_g", "same_g"],
        )
        self.assertIsNone(equal_input_cut(self.target, self.nodes))

    def test_without_full_key_lineage_and_row_membership_the_certificate_is_unsupported(self):
        target = copy.deepcopy(self.target)
        del target["key_lineage"]["right"]["role_id"]
        self.assertIsNone(equal_input_cut(target, self.nodes))
        key_profile = self.target["key_lineage"]["right"]["role_id"]
        key_profile["inputs"] = [edge for edge in key_profile["inputs"] if edge["field"] != "*"]
        self.assertIsNone(equal_input_cut(self.target, self.nodes))

    def test_output_key_expression_inputs_must_also_be_equal(self):
        for side, default_fee in (("left", 0), ("right", 1)):
            statement = f"""
                INSERT OVERWRITE TABLE ads.role_revenue PARTITION(ds='{DAY}')
                SELECT r.role_id + r.key_offset AS role_id,
                       o.amount - COALESCE(o.fee,{default_fee}) AS received
                FROM dim.role r
                JOIN dwd.payment o ON r.role_id=o.owner_id AND o.ds='{DAY}'
                WHERE r.ds='{DAY}' AND r.enabled=1
            """
            profiles(self.target, side, statement)
        self.assertIsNone(equal_input_cut(self.target, self.nodes))
        values = [(11, 0), (12, 0)]
        proof = observed("dim.role", "key_offset", "role_id", values, values)
        self.nodes[proof["branch_id"]] = proof
        self.assertIn(proof["branch_id"], equal_input_cut(self.target, self.nodes))


if __name__ == "__main__":
    unittest.main()
