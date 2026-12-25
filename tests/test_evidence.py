import copy
import hashlib
import json
import sqlite3
import sys
import unittest
from contextlib import closing
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from evidence import build_query, compare, parse_partition


DAY = "2030-12-03"


def scope_for(**changes):
    return dict(
        {
            "table": "qa.dataset",
            "field": "amount",
            "keys": ["id"],
            "partition": {"logymd": DAY},
            "row_scope": {"app_id": 101},
            "selection": {"mode": "all"},
            "environments": {"left": "环境 A", "right": "环境 B"},
            "engines": {"left": "PRESTO", "right": "KYUUBI_SPARK"},
        },
        **changes,
    )


def pair_for(scope, left, right):
    pair = {}
    for side, rows in (("left", left), ("right", right)):
        location = {
            k: copy.deepcopy(scope.get(k, {})) for k in ("table", "field", "keys", "partition", "row_scope")
        }
        for k, v in scope.get("physical", {}).get(side, {}).items():
            if k in location:
                location[k] = copy.deepcopy(v)
        pair[side] = dict(
            location,
            query_id=side + "-query",
            environment=scope["environments"][side],
            engine=scope.get("engines", {}).get(side, "ANSI"),
            selection=copy.deepcopy(scope["selection"]),
            status="success",
            complete=True,
            rows=rows,
        )
    return pair


def row(key, value):
    return {"id": key, "amount": value}


class PartitionAndSqlTests(unittest.TestCase):
    def test_compound_equalities_and_literal_and(self):
        self.assertEqual(
            parse_partition(
                "WHERE `logymd` = '2030-12-03' AND \"app_id\"=101 and note='A AND B''s' AND keep=true"
            ),
            {"app_id": 101, "keep": True, "logymd": DAY, "note": "A AND B's"},
        )

    def test_unsupported_or_ambiguous_predicates_raise(self):
        for spec in (
            "logymd='2030-12-03' OR app_id=101",
            "logymd BETWEEN '2030-12-01' AND '2030-12-03'",
            "logymd='2030-12-03' AND",
            "logymd='2030-12-03' /* comment */",
            "logymd='2030-12-03'; SELECT 1",
            "logymd='2030-12-03' AND LogYmd='2030-12-04'",
            "logymd=NULL",
            {"logymd": None},
            {"logymd = date": DAY},
            {"app_id": float("nan")},
        ):
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                parse_partition(spec)

    def test_blank_partition_cannot_generate_a_select(self):
        for g in ("", "  ", None, {}):
            with self.subTest(partition=g):
                self.assertIsNone(build_query(scope_for(partition=g)))
                self.assertIsNone(build_query(scope_for(partition=g), "right"))
        override = scope_for(partition={}, physical={"right": {"partition": {"ds": "20301203"}}})
        self.assertIsNone(build_query(override, "right"))

    def test_sqlite_reads_exact_partition_scope_and_composite_keys(self):
        scope = scope_for(
            keys=["id", "label"],
            engines={},
            selection={"mode": "keys", "keys": [[2, "E's note; AND read"], [None, "north"]]},
        )
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("ATTACH DATABASE ':memory:' AS qa")
            db.execute("CREATE TABLE qa.dataset(logymd, app_id, id, label, amount)")
            db.executemany(
                "INSERT INTO qa.dataset VALUES(?, ?, ?, ?, ?)",
                [
                    (DAY, 101, 2, "E's note; AND read", "included"),
                    (DAY, 101, None, "north", "null key"),
                    (DAY, 101, 9, "E's note; AND read", "different key"),
                    (DAY, 101, 2, "north", "different composite key"),
                    (DAY, 7, 2, "E's note; AND read", "different app"),
                    ("2030-12-04", 101, 2, "E's note; AND read", "different day"),
                ],
            )
            self.assertCountEqual(
                db.execute(build_query(scope)).fetchall(),
                [
                    (2, "E's note; AND read", "included"),
                    (None, "north", "null key"),
                ],
            )
            self.assertEqual(db.execute("SELECT COUNT(*) FROM qa.dataset").fetchone(), (6,))

    def test_spark_and_presto_encode_nonportable_strings(self):
        value = "北 'quoted' \\ label"
        scope = scope_for(selection={"mode": "keys", "keys": [[value]]})
        for side, expected in (("left", "from_utf8(from_hex("), ("right", "decode(unhex(")):
            with self.subTest(side=side):
                sql = build_query(scope, side)
                self.assertIn(expected, sql)
                self.assertIn(value.encode().hex(), sql)
                self.assertNotIn(value, sql)

    def test_query_does_not_accept_unqualified_tables_or_conflicting_filters(self):
        with self.assertRaises(ValueError):
            build_query(scope_for(table="schema.dataset UNION SELECT x"))
        with self.assertRaises(ValueError):
            build_query(scope_for(table="dataset"))
        with self.assertRaises(ValueError):
            build_query(scope_for(row_scope={"logymd": "2030-12-04"}))
        with self.assertRaises(ValueError):
            build_query(scope_for(selection={"mode": "keys", "keys": []}))

    def test_field_can_also_be_a_key(self):
        scope = scope_for(field="id")
        sql = build_query(scope)
        self.assertEqual(sql.splitlines()[0], 'SELECT "id"')
        self.assertEqual(compare(pair_for(scope, [{"id": 3}], [{"id": 3}]), scope)["status"], "equal")


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        self.scope = scope_for()

    def test_multiset_equality_is_independent_of_row_order(self):
        left = [row(2, "north"), row(1, None), row(2, "north")]
        out = compare(pair_for(self.scope, left, list(reversed(left))), self.scope)
        self.assertEqual(out["status"], "equal")
        self.assertEqual(out["summary"]["left_rows"], 3)
        self.assertEqual(out["summary"]["matched_keys"], 2)

    def test_value_multiset_and_missing_keys_are_visible_when_row_totals_match(self):
        left = [row(1, None), row(1, None), row(2, 7), row(3, "north")]
        right = [row(1, None), row(1, "NULL"), row(2, "7"), row(4, "north")]
        out = compare(pair_for(self.scope, left, right), self.scope)
        self.assertEqual(out["status"], "different")
        self.assertEqual((out["summary"]["left_rows"], out["summary"]["right_rows"]), (4, 4))
        self.assertEqual(
            [item["kind"] for item in out["differences"]],
            ["value_multiset", "value_multiset", "left_only", "right_only"],
        )
        first = out["differences"][0]
        self.assertEqual(
            first["values"],
            [
                {"value": {"type": "null", "value": None}, "left_count": 2, "right_count": 1},
                {"value": {"type": "text", "value": "NULL"}, "left_count": 0, "right_count": 1},
            ],
        )
        json.dumps(out, allow_nan=False)

    def test_type_tags_keep_boolean_integer_float_and_text_distinct(self):
        left = [row(2, True), row(2, 1), row(2, 1.0)]
        right = [row(2, "true"), row(2, "1"), row(2, "1.0")]
        out = compare(pair_for(self.scope, left, right), self.scope)
        self.assertEqual(out["status"], "different")
        self.assertEqual(
            {v["value"]["type"] for v in out["differences"][0]["values"]},
            {"boolean", "integer", "float", "text"},
        )

    def test_nested_result_and_exact_decimal(self):
        left = [row(2, {"a": [True, Decimal("1.200")], "b": None})]
        right = [row(2, {"b": None, "a": [True, Decimal("1.20")]})]
        self.assertEqual(compare(pair_for(self.scope, left, right), self.scope)["status"], "equal")
        right = [row(2, {"b": None, "a": [True, "1.20"]})]
        out = compare(pair_for(self.scope, left, right), self.scope)
        self.assertEqual(out["status"], "different")
        json.dumps(out, allow_nan=False)

    def test_receipt_identity_scope_and_untruncated_rows_are_required(self):
        changes = [
            {"environment": "环境 A"},
            {"query_id": "left-query"},
            {"query_id": ""},
            {"engine": "PRESTO"},
            {"table": "qa.other"},
            {"field": "unrelated"},
            {"partition": {"logymd": "2030-12-04"}},
            {"row_scope": {"app_id": "101"}},
            {"selection": {"mode": "keys", "keys": [[42]]}},
            {"complete": False},
            {"complete": 1},
            {"rows": [{"id": 42, "amount": 0, "unrequested": "extra"}]},
        ]
        for mutation in changes:
            with self.subTest(mutation=mutation):
                pair = pair_for(self.scope, [row(42, 0)], [row(42, 0)])
                pair["right"].update(mutation)
                self.assertEqual(compare(pair, self.scope)["status"], "invalid")

    def test_mismatched_composite_grain_order_is_invalid(self):
        scope = scope_for(keys=["id", "zone"])
        items = [{"id": 1, "zone": 3, "amount": 5}]
        pair = pair_for(scope, items, items)
        pair["right"]["keys"] = ["zone", "id"]
        self.assertEqual(compare(pair, scope)["status"], "invalid")

    def test_statement_hash_can_bind_execution_identity(self):
        scope = scope_for()
        checksum = hashlib.sha256(build_query(scope, "left").encode()).hexdigest()
        scope["query_hashes"] = {"left": checksum}
        pair = pair_for(scope, [row(1, 0)], [row(1, 0)])
        self.assertEqual(compare(pair, scope)["status"], "invalid")
        pair["left"]["sql_sha256"] = checksum
        self.assertEqual(compare(pair, scope)["status"], "equal")

    def test_sample_key_missing_on_one_side_is_a_real_difference(self):
        scope = scope_for(selection={"mode": "keys", "keys": [[1], [2]]})
        pair = pair_for(scope, [row(2, "east"), row(1, "north")], [row(1, "north")])
        pair["right"]["selection"]["keys"].reverse()
        out = compare(pair, scope)
        self.assertEqual(out["status"], "different")
        self.assertEqual(out["differences"][0]["kind"], "left_only")
        self.assertEqual(out["summary"]["unobserved_requested_keys"], [])

    def test_sample_key_missing_on_both_sides_cannot_confirm_equality(self):
        scope = scope_for(selection={"mode": "keys", "keys": [[1], [2]]})
        out = compare(pair_for(scope, [row(1, 0)], [row(1, 0)]), scope)
        self.assertEqual(out["status"], "invalid")
        self.assertEqual(out["reason"], "sample_key_unobserved")
        self.assertEqual(out["summary"]["unobserved_requested_keys"], [[{"type": "integer", "value": 2}]])

    def test_observed_rows_outside_fixed_sample_invalidate_receipt(self):
        scope = scope_for(selection={"mode": "keys", "keys": [[1]]})
        self.assertEqual(compare(pair_for(scope, [row(1, 0)], [row(2, 0)]), scope)["status"], "invalid")

    def test_empty_partition_requires_a_complete_bound_receipt(self):
        pair = pair_for(self.scope, [], [])
        self.assertEqual(compare(pair, self.scope)["status"], "empty_partition")
        pair["right"].update(status="empty_partition", partition_row_count=0)
        self.assertEqual(compare(pair, self.scope)["status"], "empty_partition")
        pair["right"]["partition_row_count"] = 1
        self.assertEqual(compare(pair, self.scope)["status"], "invalid")


class PhysicalMappingTests(unittest.TestCase):
    def physical_scope(self):
        return scope_for(
            physical={
                "right": {
                    "table": "other.physical_table",
                    "field": "raw_amount",
                    "keys": ["raw_id"],
                    "partition": {"ds": "20301203"},
                    "source": "reviewed-original-partition-map",
                    "mapping_evidence": {
                        "original_partition": {"logymd": DAY},
                        "physical_partition": {"ds": "20301203"},
                    },
                },
            }
        )

    def test_documented_projection_and_partition_mapping_is_checked(self):
        scope = self.physical_scope()
        pair = pair_for(scope, [row(1, 9)], [{"raw_id": 1, "raw_amount": 9}])
        self.assertEqual(compare(pair, scope)["status"], "equal")
        sql = build_query(scope, "right")
        self.assertIn("FROM `other`.`physical_table`", sql)
        self.assertIn("`ds` = '20301203'", sql)
        pair["right"]["partition"] = {"ds": "20301204"}
        self.assertEqual(compare(pair, scope)["status"], "invalid")

    def test_frozen_partition_cannot_be_replaced_by_unbound_mapping(self):
        scope = self.physical_scope()
        scope["physical"]["right"]["mapping_evidence"]["original_partition"] = {"logymd": "2030-12-04"}
        with self.assertRaises(ValueError):
            build_query(scope, "right")
        scope["physical"]["right"].pop("source")
        self.assertEqual(compare(pair_for(scope, [], []), scope)["status"], "invalid")

    def test_row_scope_mapping_requires_exact_bindings(self):
        scope = self.physical_scope()
        right = scope["physical"]["right"]
        right["row_scope"] = {"app": 101}
        right["mapping_evidence"].update(
            original_row_scope={"app_id": 101},
            physical_row_scope={"app": 101},
        )
        self.assertIn("`app` = 101", build_query(scope, "right"))
        right["mapping_evidence"]["physical_row_scope"] = {"app": 4310}
        with self.assertRaises(ValueError):
            build_query(scope, "right")


class AggregateTests(unittest.TestCase):
    def setUp(self):
        self.scope = scope_for(observation="aggregate", keys=[])

    def aggregate_pair(self, left, right):
        pair = pair_for(self.scope, left, right)
        for receipt in pair.values():
            receipt["observation"] = "aggregate"
        return pair

    def test_single_summary_row_never_yields_record_equality_or_difference(self):
        for value, expected in ((Decimal("1.20"), "aggregate_equal"), ("1.20", "aggregate_different")):
            with self.subTest(value=value):
                pair = self.aggregate_pair([{"amount": Decimal("1.200")}], [{"amount": value}])
                out = compare(pair, self.scope)
                self.assertEqual(out["status"], expected)
                self.assertEqual(out["scope"]["observation"], "aggregate")
                self.assertEqual(out["differences"], [])
                self.assertNotIn("matched_keys", out["summary"])

    def test_receipts_must_agree_with_the_scope_observation(self):
        for marker in (None, "records"):
            with self.subTest(marker=marker):
                pair = self.aggregate_pair([{"amount": 1}], [{"amount": 1}])
                if marker is None:
                    del pair["right"]["observation"]
                else:
                    pair["right"]["observation"] = marker
                self.assertEqual(compare(pair, self.scope)["status"], "invalid")
        for scope in (scope_for(), scope_for(observation="records")):
            pair = pair_for(scope, [row(1, 4)], [row(1, 4)])
            pair["right"]["observation"] = "aggregate"
            self.assertEqual(compare(pair, scope)["status"], "invalid")

    def test_summary_requires_exactly_one_row_with_the_expected_field(self):
        for rows in ([], [{"amount": 2}, {"amount": 3}], [{"another_field": 2}], [row(1, 2)]):
            with self.subTest(rows=rows):
                pair = self.aggregate_pair([{"amount": 1}], rows)
                self.assertEqual(compare(pair, self.scope)["status"], "invalid")

    def test_record_query_builder_does_not_invent_a_summary_expression(self):
        with self.assertRaisesRegex(ValueError, "aggregate"):
            build_query(scope_for(observation="aggregate"))


class DenialTests(unittest.TestCase):
    def setUp(self):
        self.scope = scope_for()

    def denied_pair(self, **denial_overrides):
        pair = pair_for(self.scope, [], [row(1, 3)])
        del pair["left"]["rows"]
        denial = dict(
            {"scope": "column", "table": "qa.dataset", "fields": ["amount"], "row_scope": {"app_id": 101}},
            **denial_overrides,
        )
        pair["left"].update(
            status="denied",
            error={
                "code": "PERMISSION_DENIED",
                "message": "SELECT refused for this resource",
                "denial": denial,
            },
        )
        return pair

    def test_precise_column_denial_has_actionable_scope(self):
        out = compare(self.denied_pair(), self.scope)
        self.assertEqual(out["status"], "blocked")
        block = out["blockers"][0]
        self.assertEqual(block["side"], "left")
        self.assertEqual(block["environment"], "环境 A")
        self.assertEqual(block["table"], "qa.dataset")
        self.assertEqual(block["partition"], {"logymd": DAY})
        self.assertEqual(block["row_scope"], {"app_id": 101})
        self.assertEqual(block["fields"], ["amount"])

    def test_row_denial_requires_corresponding_bound_predicate(self):
        pair = self.denied_pair(scope="row", fields=[])
        pair["left"].update(query_id=None, request_id="ack-from-permission-gateway")
        out = compare(pair, self.scope)
        self.assertEqual(out["status"], "blocked")
        self.assertEqual(out["blockers"][0]["request_id"], "ack-from-permission-gateway")
        self.assertIsNone(out["blockers"][0]["query_id"])

    def test_unrelated_refusals_are_failures_with_no_permission_request(self):
        for mutation in [
            {"table": "qa.unrelated"},
            {"fields": ["unrelated_column"]},
            {"row_scope": {"app_id": 4310}},
            {"row_scope": {}},
            {"partition": {"logymd": "2030-12-04"}},
            {"scope": "row", "fields": [], "row_scope": {}},
        ]:
            with self.subTest(denial=mutation):
                out = compare(self.denied_pair(**mutation), self.scope)
                self.assertEqual(out["status"], "failed")
                self.assertEqual(out["blockers"], [])
                self.assertEqual(out["failures"][0]["reason"], "unverified_denial")

    def test_http_and_capacity_errors_are_not_denials(self):
        for code in ("403", "404", "429", "CONCURRENT_LIMIT_EXCEEDED"):
            with self.subTest(code=code):
                pair = self.denied_pair()
                pair["left"]["error"]["code"] = code
                out = compare(pair, self.scope)
                self.assertEqual(out["status"], "failed")
                self.assertEqual(out["blockers"], [])

    def test_table_denial_does_not_imply_a_projection_column_denial(self):
        table = compare(self.denied_pair(scope="table", fields=[]), self.scope)
        self.assertEqual(table["status"], "blocked")
        self.assertEqual(table["blockers"][0]["fields"], [])
        malformed = compare(self.denied_pair(scope="table", fields=["amount"]), self.scope)
        self.assertEqual(malformed["status"], "failed")
        self.assertEqual(malformed["blockers"], [])

    def test_real_denial_does_not_hide_an_independent_technical_failure(self):
        pair = self.denied_pair()
        pair["right"].update(status="failed", error={"code": "429", "message": "Concurrency limit"})
        out = compare(pair, self.scope)
        self.assertEqual(out["status"], "blocked")
        self.assertEqual(len(out["blockers"]), 1)
        self.assertEqual(out["failures"][0]["side"], "right")
        self.assertEqual(out["failures"][0]["code"], "429")

    def test_denial_with_unrun_peer_keeps_only_the_real_blocker(self):
        pair = self.denied_pair()
        reason = "Peer query has not been submitted"
        pair["right"] = {"status": "not_run", "environment": "环境 B", "reason": reason}
        out = compare(pair, self.scope)
        self.assertEqual(out["status"], "blocked")
        self.assertEqual(
            [(b["environment"], b["query_id"]) for b in out["blockers"]], [("环境 A", "left-query")]
        )
        self.assertEqual(out["failures"], [])
        self.assertEqual(out["right"]["status"], "not_run")
        self.assertEqual(out["right"]["environment"], "环境 B")
        self.assertEqual(out["right"]["reason"], reason)
        self.assertIsNone(out["right"].get("query_id"))
        self.assertIsNone(out["right"].get("request_id"))

    def test_unrun_peer_does_not_supply_rows_or_request_permissions(self):
        pair = pair_for(self.scope, [row(1, 3)], [row(1, 3)])
        pair["right"] = {"status": "not_run", "environment": "环境 B", "reason": "Awaiting query slot"}
        out = compare(pair, self.scope)
        self.assertEqual(out["status"], "not_run")
        self.assertEqual(out["blockers"], [])
        self.assertEqual(out["differences"], [])

    def test_unrun_receipt_requires_matched_environment_reason_and_no_execution_ids(self):
        for mutation in (
            {"environment": "环境 A"},
            {"reason": ""},
            {"query_id": "fake"},
            {"request_id": "fake"},
        ):
            with self.subTest(mutation=mutation):
                pair = self.denied_pair()
                pair["right"] = {
                    **{"status": "not_run", "environment": "环境 B", "reason": "Awaiting query slot"},
                    **mutation,
                }
                self.assertEqual(compare(pair, self.scope)["status"], "invalid")


if __name__ == "__main__":
    unittest.main()
