"""Test AST evidence using only synthetic Hive and Spark INSERTs."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from production import lineage


DAY = "2030-12-03"
PREVIOUS = "2030-12-02"


def metadata(**extra):
    return {
        "table": "ads.delivery",
        "dialect": "spark",
        "partition": {"ds": DAY},
        "target_columns": ["id", "value"],
        **extra,
    }


def statement(query, partition=f"ds='{DAY}'", target="ads.delivery", write="OVERWRITE"):
    suffix = f" PARTITION({partition})" if partition is not None else ""
    return f"INSERT {write} TABLE {target}{suffix} {query}"


def field_roles(result):
    return {(item["table"], item["field"]): set(item["roles"]) for item in result["inputs"]}


def reads_by_alias(result):
    return {item["alias"]: item for item in result["input_reads"]}


class ProductionLineageTests(unittest.TestCase):
    def test_exact_partition_identity_is_bound_by_position(self):
        query = f"SELECT s.k AS value, s.val AS id FROM ods.source s WHERE s.ds='{DAY}'"
        result = lineage(statement(query), metadata(), "value")
        self.assertEqual(result["identity"], "ods.source.val")
        self.assertEqual(result["projection_input"], "ods.source.val")
        self.assertEqual(result["identity_keys"], {"id": "k", "value": "val"})
        self.assertEqual(
            field_roles(result),
            {
                ("ods.source", "*"): {"rows"},
                ("ods.source", "ds"): {"filter"},
                ("ods.source", "val"): {"value"},
            },
        )
        self.assertEqual(result["input_reads"][0]["partition"], {"ds": DAY})
        self.assertEqual(result["input_reads"][0]["status"], "same_g")
        self.assertEqual(result["range_blockers"], [])

    def test_explicit_insert_list_must_agree_with_schema_order(self):
        query = f"SELECT s.k, s.val FROM ods.source s WHERE s.ds='{DAY}'"
        sql = f"INSERT OVERWRITE ads.delivery PARTITION(ds='{DAY}') (id,value) {query}"
        self.assertEqual(lineage(sql, metadata(target_columns=[]), "value")["identity"], "ods.source.val")
        with self.assertRaisesRegex(ValueError, "order conflicts"):
            lineage(sql, metadata(target_columns=["value", "id"]), "value")

    def test_typed_null_certificates_need_single_partition_and_simple_write(self):
        source = f"FROM ods.source s WHERE s.ds='{DAY}'"
        filled = lineage(statement("SELECT s.k, COALESCE(s.val,0) " + source), metadata(), "value")
        cleared = lineage(statement("SELECT s.k, CAST(NULL AS BIGINT) " + source), metadata(), "value")
        self.assertEqual(filled["null_class"], "non_null")
        self.assertEqual(filled["projection_input"], "ods.source.val")
        self.assertEqual(cleared["null_class"], "null")
        self.assertIsNone(cleared["projection_input"])
        self.assertEqual(cleared["identity_keys"], {"id": "k"})

    def test_simple_projection_requires_actual_partition_binding(self):
        cases = [
            ("", [], "unknown"),
            (f" WHERE s.ds='{DAY}' AND s.enabled=1", [], "same_g"),
            (f" WHERE s.ds='{PREVIOUS}'", ["outside_g"], "outside_g"),
        ]
        for suffix, expected_flags, status in cases:
            with self.subTest(suffix=suffix):
                result = lineage(
                    statement("SELECT s.k, COALESCE(s.val,0) FROM ods.source s" + suffix),
                    metadata(input_partitions={"ods.source": {"ds": DAY}}),
                    "value",
                )
                self.assertIsNone(result["projection_input"])
                self.assertEqual(result["identity_keys"], {})
                self.assertEqual(result["null_class"], "unknown")
                self.assertEqual(result["input_reads"][0]["status"], status)
                self.assertEqual(
                    result["flags"], expected_flags or (["partition_unverified"] if not suffix else [])
                )

    def test_join_aggregation_and_alias_order_have_physical_roles(self):
        query = f"""
            SELECT s.k, SUM(d.amount) AS total
            FROM ods.source s LEFT JOIN dwd.detail d ON s.k=d.owner AND d.ds='{DAY}'
            WHERE s.ds='{DAY}' AND s.enabled=1
            GROUP BY s.k HAVING MAX(d.available)>0 ORDER BY total DESC
        """
        result = lineage(statement(query), metadata(), "value")
        roles = field_roles(result)
        self.assertEqual(roles["ods.source", "k"], {"join", "group"})
        self.assertEqual(roles["ods.source", "enabled"], {"filter"})
        self.assertEqual(roles["dwd.detail", "owner"], {"join"})
        self.assertEqual(roles["dwd.detail", "amount"], {"value", "order", "aggregate"})
        self.assertEqual(roles["dwd.detail", "available"], {"filter"})
        self.assertEqual(roles["dwd.detail", "*"], {"rows"})
        self.assertEqual(reads_by_alias(result)["d"]["status"], "same_g")
        self.assertEqual(reads_by_alias(result)["d"]["physical_predicates"][0]["clause"], "join_on")
        self.assertIsNone(result["projection_input"])
        self.assertNotIn("order_sensitive", result["flags"])

    def test_semi_and_anti_join_rhs_is_a_physical_row_dependency(self):
        for kind in ("SEMI", "ANTI"):
            with self.subTest(kind=kind):
                query = f"""
                    SELECT s.k, s.val FROM ods.source s
                    LEFT {kind} JOIN dwd.matching d ON s.k=d.owner AND d.ds='{PREVIOUS}'
                    WHERE s.ds='{DAY}'
                """
                result = lineage(statement(query), metadata(), "value")
                roles = field_roles(result)
                self.assertEqual(roles["dwd.matching", "*"], {"rows"})
                self.assertEqual(roles["dwd.matching", "owner"], {"join"})
                self.assertEqual(reads_by_alias(result)["d"]["status"], "outside_g")
                self.assertIsNone(result["identity"])

    def test_preserved_side_on_does_not_bind_source_partition(self):
        query = f"""
            SELECT s.k, d.val FROM ods.source s
            RIGHT JOIN dwd.detail d ON s.k=d.owner AND d.ds='{DAY}'
            WHERE s.ds='{DAY}'
        """
        result = lineage(statement(query), metadata(), "value")
        self.assertEqual(reads_by_alias(result)["d"]["status"], "unknown")
        self.assertIn("partition_unverified", result["flags"])
        self.assertEqual(result["range_blockers"], [])

    def test_inner_on_can_bind_either_source(self):
        query = f"""
            SELECT old.k, cur.val FROM ods.source old
            JOIN dwd.detail cur ON old.k=cur.owner AND old.ds='{PREVIOUS}' AND cur.ds='{DAY}'
        """
        result = lineage(statement(query), metadata(), "value")
        self.assertEqual(reads_by_alias(result)["cur"]["status"], "same_g")
        self.assertEqual(result["range_blockers"][0]["partition"], {"ds": PREVIOUS})

    def test_current_and_previous_aliases_are_separate_physical_occurrences(self):
        query = f"""
            SELECT cur.k, COALESCE(cur.val,prev.val)
            FROM dwd.state cur LEFT JOIN dwd.state prev
                ON cur.k=prev.k AND prev.ds='{PREVIOUS}'
            WHERE cur.ds='{DAY}'
        """
        result = lineage(statement(query), metadata(), "value")
        current = reads_by_alias(result)["cur"]
        previous = reads_by_alias(result)["prev"]
        self.assertEqual(current["partition"], {"ds": DAY})
        self.assertEqual(previous["partition"], {"ds": PREVIOUS})
        self.assertEqual(previous["status"], "outside_g")
        self.assertEqual(result["range_blockers"], [previous])
        self.assertEqual(previous["path"], "root/scan:prev")
        self.assertIsNone(result["identity"])
        self.assertIsNone(result["projection_input"])
        self.assertEqual(result["null_class"], "unknown")

    def test_cte_and_derived_projections_capture_window_inputs(self):
        query = f"""
            WITH roles(role_key, duration) AS (
                SELECT r.k,
                    LAG(r.seconds) OVER (PARTITION BY r.zone ORDER BY r.ts) AS previous
                FROM ods.roles r WHERE r.ds='{DAY}'
            )
            SELECT nested.a, nested.b
            FROM (SELECT roles.role_key AS a, roles.duration AS b FROM roles) nested
        """
        for dialect in ("spark", "hive"):
            with self.subTest(dialect=dialect):
                result = lineage(statement(query), metadata(dialect=dialect), "value")
                roles = field_roles(result)
                self.assertEqual(roles["ods.roles", "seconds"], {"value"})
                self.assertEqual(roles["ods.roles", "zone"], {"window"})
                self.assertEqual(roles["ods.roles", "ts"], {"window"})
                self.assertEqual(result["input_reads"][0]["path"], "root/derived:nested/cte:roles/scan:r")
                self.assertEqual(result["input_reads"][0]["status"], "same_g")
                self.assertIsNone(result["projection_input"])
                self.assertIn("order_sensitive", result["flags"])

    def test_order_sensitive_group_projections_keep_lineage_without_certificates(self):
        expressions = (
            "FIRST(s.val)",
            "LAST(s.val)",
            "ANY_VALUE(s.val)",
            "COLLECT_LIST(s.val)",
            "COLLECT_SET(s.val)",
            "MAX_BY(s.val,s.ts)",
            "MIN_BY(s.val,s.ts)",
            "ARRAY_AGG(s.val)",
            "GROUP_CONCAT(s.val)",
        )
        for dialect in ("hive", "spark"):
            for expression in expressions:
                with self.subTest(dialect=dialect, expression=expression):
                    query = f"""
                        SELECT s.k, {expression} FROM ods.source s
                        WHERE s.ds='{DAY}' GROUP BY s.k
                    """
                    result = lineage(statement(query), metadata(dialect=dialect), "value")
                    self.assertIn("order_sensitive", result["flags"])
                    self.assertEqual(field_roles(result)["ods.source", "val"], {"value", "aggregate"})
                    self.assertIsNone(result["identity"])
                    self.assertIsNone(result["projection_input"])
                    self.assertEqual(result["identity_keys"], {})
                    self.assertEqual(result["null_class"], "unknown")

    def test_order_sensitive_marker_includes_unselected_cte_projection(self):
        query = f"""
            WITH grouped AS (
                SELECT s.k, SUM(s.val) AS total, FIRST(s.note) AS note
                FROM ods.source s WHERE s.ds='{DAY}' GROUP BY s.k
            )
            SELECT grouped.k, grouped.total FROM grouped
        """
        result = lineage(statement(query), metadata(), "value")
        self.assertIn("order_sensitive", result["flags"])
        self.assertEqual(field_roles(result)["ods.source", "val"], {"value", "aggregate"})

    def test_union_all_resolves_each_branch_positionally(self):
        query = f"""
            SELECT a.k AS key_a, a.metric AS left_name FROM ods.a a WHERE a.ds='{DAY}'
            UNION ALL
            SELECT b.owner AS key_b, b.amount AS right_name FROM dwd.b b WHERE b.ds='{PREVIOUS}'
            UNION ALL
            SELECT c.k, c.payload FROM dwd.c c WHERE c.ds='{DAY}'
        """
        for dialect in ("spark", "hive"):
            with self.subTest(dialect=dialect):
                result = lineage(statement(query), metadata(dialect=dialect), "value")
                roles = field_roles(result)
                self.assertEqual(roles["ods.a", "metric"], {"value"})
                self.assertEqual(roles["dwd.b", "amount"], {"value"})
                self.assertEqual(roles["dwd.c", "payload"], {"value"})
                self.assertEqual(result["range_blockers"][0]["path"], "root/union[1]/union[2]/scan:b")
                self.assertIsNone(result["projection_input"])
                self.assertEqual(result["null_class"], "unknown")

    def test_union_under_cte_uses_first_branch_output_names(self):
        query = f"""
            WITH current_rows AS (
                SELECT a.k AS key_id, a.val AS merged_val FROM ods.a a WHERE a.ds='{DAY}'
                UNION ALL
                SELECT b.k AS other_id, b.val AS differently_named FROM ods.b b WHERE b.ds='{DAY}'
            )
            SELECT current_rows.key_id, current_rows.merged_val FROM current_rows
        """
        result = lineage(statement(query), metadata(), "value")
        self.assertEqual(field_roles(result)["ods.a", "val"], {"value"})
        self.assertEqual(field_roles(result)["ods.b", "val"], {"value"})
        self.assertEqual(result["input_reads"][1]["path"], "root/cte:current_rows/union[2]/scan:b")

    def test_unsupported_set_operations_and_wrong_branch_width_block_entire_parse(self):
        prefix = f"SELECT a.k, a.val FROM ods.a a WHERE a.ds='{DAY}'"
        extra_branches = [
            " UNION ALL SELECT b.k, b.val, b.extra FROM ods.b b",
            " UNION ALL SELECT b.k FROM ods.b b",
            " UNION SELECT b.k, b.val FROM ods.b b",
            " INTERSECT SELECT b.k, b.val FROM ods.b b",
            " UNION ALL BY NAME SELECT b.k, b.val FROM ods.b b",
            " UNION ALL SELECT b.k, b.val FROM ods.b b ORDER BY 1 LIMIT 10",
        ]
        for branch in extra_branches:
            with self.subTest(branch=branch), self.assertRaises(ValueError):
                lineage(statement(prefix + branch), metadata(), "value")

    def test_unselected_aggregate_is_not_mistaken_for_row_preserving_projection(self):
        query = f"SELECT MAX(s.val), CAST(NULL AS BIGINT) FROM ods.source s WHERE s.ds='{DAY}'"
        result = lineage(statement(query), metadata(), "value")
        self.assertEqual(field_roles(result)["ods.source", "val"], {"aggregate"})
        self.assertEqual(result["null_class"], "unknown")
        self.assertEqual(result["identity_keys"], {})

    def test_nondeterministic_select_disables_single_input_certificate(self):
        for expression in ("s.val + RAND()", "COALESCE(s.val, UNIX_TIMESTAMP())", "UUID()"):
            with self.subTest(expression=expression):
                query = f"SELECT s.k, {expression} FROM ods.source s WHERE s.ds='{DAY}'"
                result = lineage(statement(query), metadata(), "value")
                self.assertIsNone(result["projection_input"])
                self.assertEqual(result["null_class"], "unknown")

    def test_limit_distinct_or_append_can_never_issue_identity_certificates(self):
        cases = [
            ("SELECT s.k, s.val", " LIMIT 50", "OVERWRITE", "limited"),
            ("SELECT DISTINCT s.k, s.val", "", "OVERWRITE", None),
            ("SELECT s.k, s.val", "", "INTO", "append_write"),
        ]
        for select, suffix, write, flag in cases:
            with self.subTest(select=select, suffix=suffix, write=write):
                query = f"{select} FROM ods.source s WHERE s.ds='{DAY}'{suffix}"
                result = lineage(statement(query, write=write), metadata(), "value")
                self.assertIsNone(result["identity"])
                self.assertEqual(result["identity_keys"], {})
                if flag:
                    self.assertIn(flag, result["flags"])

    def test_count_star_has_a_row_dependency(self):
        query = f"SELECT 1, COUNT(*) FROM ods.source s WHERE s.ds='{DAY}'"
        result = lineage(statement(query), metadata(), "value")
        self.assertEqual(field_roles(result)["ods.source", "*"], {"rows"})
        self.assertIsNone(result["projection_input"])

    def test_unsupported_row_generators_block_even_when_sibling_is_unselected(self):
        for generator in (
            "EXPLODE(s.val)",
            "POSEXPLODE(s.val)",
            "EXPLODE_OUTER(s.val)",
            "INLINE(s.val)",
            "STACK(2, s.val, s.val)",
            "UNNEST(s.val)",
            "custom_function(s.val)",
        ):
            with self.subTest(generator=generator), self.assertRaises(ValueError):
                query = f"SELECT {generator}, s.val FROM ods.source s WHERE s.ds='{DAY}'"
                lineage(statement(query), metadata(), "value")

    def test_unbound_sources_and_unsupported_join_shapes_fail_atomically(self):
        bad_queries = [
            "SELECT k, val FROM ods.a a JOIN ods.b b ON a.k=b.k",
            "SELECT a.k, missing.val FROM ods.a a",
            "SELECT a.k, a.val FROM ods.a a JOIN ods.b b USING(k)",
            "SELECT a.k, a.val FROM ods.a a NATURAL JOIN ods.b b",
            "SELECT a.k, a.val FROM ods.a a LATERAL VIEW EXPLODE(a.items) x AS item",
            "SELECT a.k, a.val FROM a",
            "SELECT a.k, a.val FROM ods.a a WHERE EXISTS (SELECT 1 FROM ods.b b WHERE b.k=a.k)",
            "SELECT a.k, (SELECT MAX(b.val) FROM ods.b b) FROM ods.a a",
            "SELECT (SELECT MAX(b.val) FROM ods.b b), a.val FROM ods.a a",
            "SELECT a.k, a.val FROM ods.a a TABLESAMPLE(5 PERCENT)",
            "SELECT a.k, a.val FROM ods.a a DISTRIBUTE BY a.k",
            "SELECT a.k, a.val FROM ods.a a WHERE a.ds=:as_run_date",
            "SELECT a.k, a.val FROM ods.a a WHERE a.ds=@as_run_date",
        ]
        for query in bad_queries:
            with self.subTest(query=query), self.assertRaises(ValueError):
                lineage(statement(query), metadata(), "value")

    def test_star_expands_only_with_bound_layout(self):
        query = f"SELECT s.* FROM ods.source s WHERE s.ds='{DAY}'"
        with self.assertRaisesRegex(ValueError, "Wildcard"):
            lineage(statement(query), metadata(), "value")
        # Cached metadata is sorted by JSON key. The ordered list is independent of that serialization.
        known = {"ods": {"source": {"ds": "STRING", "k": "BIGINT", "val": "INT"}}}
        with self.assertRaisesRegex(ValueError, "source_column_order"):
            lineage(statement(query), metadata(schema=known), "value")
        result = lineage(
            statement(query),
            metadata(
                schema=known,
                target_columns=["id", "value", "copied_ds"],
                source_column_order={"ods.source": ["k", "val", "ds"]},
            ),
            "value",
        )
        self.assertEqual(result["identity"], "ods.source.val")
        bad = f"SELECT s.k, s.missing FROM ods.source s WHERE s.ds='{DAY}'"
        with self.assertRaises(ValueError):
            lineage(statement(bad), metadata(schema=known), "value")
        with self.assertRaisesRegex(ValueError, "wildcard"):
            lineage(statement("SELECT 1, COUNT(s.*) FROM ods.source s"), metadata(), "value")

    def test_cte_star_can_use_layout_bound_by_its_explicit_projection(self):
        query = f"""
            WITH c AS (SELECT s.k, s.val FROM ods.source s WHERE s.ds='{DAY}')
            SELECT c.* FROM c
        """
        result = lineage(statement(query), metadata(), "value")
        self.assertEqual(field_roles(result)["ods.source", "val"], {"value"})

    def test_wrong_dynamic_missing_or_duplicate_output_partitions_fail_atomically(self):
        query = f"SELECT s.k, s.val FROM ods.source s WHERE s.ds='{DAY}'"
        for partition in (None, "ds", f"ds='{PREVIOUS}'", f"ds='{DAY}',ds='{DAY}'", f"other='{DAY}'"):
            with self.subTest(partition=partition), self.assertRaises(ValueError):
                lineage(statement(query, partition=partition), metadata(), "value")
        with self.assertRaisesRegex(ValueError, "output schema"):
            lineage(statement(query), metadata(target_columns=["value", "VALUE"]), "value")
        with self.assertRaisesRegex(ValueError, "resolve|INSERT|output"):
            lineage(statement(query) + "; SELECT 1", metadata(), "value")
        with self.assertRaisesRegex(ValueError, "another table"):
            lineage(statement(query, target="ads.other"), metadata(), "value")

    def test_composite_partition_and_physical_column_mapping(self):
        meta = metadata(
            partition={"ds": DAY, "region": 3},
            input_partition_columns={"ods.source": {"ds": "logymd", "region": "zone"}},
        )
        query = f"SELECT s.k, s.val FROM ods.source s WHERE s.logymd='{DAY}' AND s.zone=3"
        result = lineage(statement(query, partition=f"region=3,ds='{DAY}'"), meta, "value")
        self.assertEqual(result["input_reads"][0]["partition"], {"logymd": DAY, "zone": 3})
        self.assertEqual(result["input_reads"][0]["status"], "same_g")
        self.assertEqual(result["identity"], "ods.source.val")
        with self.assertRaisesRegex(ValueError, "differs"):
            lineage(statement(query, partition=f"region='3',ds='{DAY}'"), meta, "value")
        with self.assertRaisesRegex(ValueError, "differs"):
            lineage(
                statement(query, partition=f"region=true,ds='{DAY}'"),
                metadata(partition={"ds": DAY, "region": 1}),
                "value",
            )

    def test_physical_range_and_allowed_values_are_inspectable(self):
        ranges = [
            (f"s.ds BETWEEN '{PREVIOUS}' AND '{DAY}'", "range", {"ge": PREVIOUS, "le": DAY}),
            (f"s.ds IN ('{PREVIOUS}','{DAY}')", "values", [PREVIOUS, DAY]),
            (f"(s.ds='{PREVIOUS}' OR s.ds='{DAY}')", "values", [PREVIOUS, DAY]),
            (f"'{DAY}' > s.ds", "range", {"lt": DAY}),
        ]
        for expression, kind, value in ranges:
            with self.subTest(expression=expression):
                query = f"SELECT s.k, s.val FROM ods.source s WHERE {expression}"
                result = lineage(statement(query), metadata(), "value")
                (blocker,) = result["range_blockers"]
                (predicate,) = blocker["physical_predicates"]
                self.assertEqual(blocker["path"], "root/scan:s")
                self.assertEqual(blocker["partition"], {})
                self.assertEqual(predicate["kind"], kind)
                self.assertEqual(predicate["values" if kind == "values" else "bounds"], value)
                self.assertTrue(predicate["sql"])
                self.assertIsNone(result["identity"])

    def test_nearby_range_is_not_claimed_when_current_equality_narrows_it(self):
        query = f"""
            SELECT s.k, s.val FROM ods.source s
            WHERE (s.ds BETWEEN '{PREVIOUS}' AND '{DAY}') AND s.ds='{DAY}'
        """
        result = lineage(statement(query), metadata(), "value")
        self.assertEqual(result["range_blockers"], [])
        self.assertEqual(result["input_reads"][0]["status"], "same_g")
        self.assertEqual(result["input_reads"][0]["partition"], {"ds": DAY})

    def test_derived_only_or_ambiguous_predicates_do_not_prove_a_partition(self):
        queries = [
            f"SELECT a.k, a.val FROM (SELECT v.k,v.val,v.ds FROM ods.a v) a WHERE a.ds='{DAY}'",
            f"SELECT a.k, a.val FROM ods.a a WHERE a.ds='{PREVIOUS}' OR a.enabled=0",
            f"SELECT a.k, a.val FROM ods.a a WHERE a.ds='{PREVIOUS}' AND a.ds='{DAY}'",
            f"SELECT a.k, a.val FROM ods.a a WHERE a.ds NOT BETWEEN '{PREVIOUS}' AND '{DAY}'",
        ]
        for query in queries:
            with self.subTest(query=query):
                result = lineage(statement(query), metadata(), "value")
                self.assertEqual(result["range_blockers"], [])
                self.assertEqual(result["input_reads"][0]["status"], "unknown")
                self.assertIsNone(result["identity"])


if __name__ == "__main__":
    unittest.main()
