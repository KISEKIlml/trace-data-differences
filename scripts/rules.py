"""Supported as-run transformations and bounded replay against their actual inputs."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlglot import exp

from dispatch import sqlite_rows
from evidence import _typed
from production import _and_terms, _literal, target_select


class Unresolved(ValueError):
    """The observations need analysis outside the supported rules."""


def check(ok, reason):
    if not ok:
        raise Unresolved(reason)


def dates(scan, partition):
    if scan["status"] == "same_g" and scan["partition"] == partition:
        return [partition]
    check(scan["status"] == "outside_g" and len(partition) == 1, "unbound partition predicate")
    key, day = next(iter(partition.items()))
    fmt = "%Y-%m-%d" if len(str(day)) == 10 else "%Y%m%d"

    def date(value):
        return datetime.strptime(value, fmt).date()

    end = date(day)
    if scan["partition"]:
        check(set(scan["partition"]) == {key} and date(scan["partition"][key]) == end - timedelta(days=1),
              "historical comparison is not the preceding day")
        return [scan["partition"]]
    lower, upper = [], []
    for term in scan["physical_predicates"]:
        check(term["column"] == key and term["kind"] == "range", "ambiguous window boundary")
        for op, bound in term["bounds"].items():
            if op in ("ge", "gt"):
                lower.append(date(bound) + timedelta(days=int(op == "gt")))
            else:
                upper.append(date(bound) - timedelta(days=int(op == "lt")))
    check(lower and upper and min(upper) == end, "window is not anchored at the delivery partition")
    width = (end - max(lower)).days + 1
    check(1 <= width <= 366, "unsupported or empty date window")
    return [{key: (max(lower) + timedelta(days=i)).strftime(fmt)} for i in range(width)]


@dataclass
class Rule:
    query: object
    labels: list
    partitions: dict
    columns: dict
    keys: dict
    joins: list
    rank: object


def _rank(tree, metric, key_exprs):
    """Only top-one rank by explicit business keys is a supported winner selection."""
    if isinstance(metric, exp.ArgMax):
        group = tree.args.get("group")
        check(group and group.expressions == key_exprs and isinstance(metric.this, exp.Column)
              and isinstance(metric.expression, exp.Column) and not metric.expressions
              and not metric.args.get("count"), "complex MAX_BY")
        return "max_by", metric.this.name, [(metric.expression.name, True, False)], [c.name for c in key_exprs]
    select = tree.args["from_"].this
    check(isinstance(select, exp.Subquery) and isinstance(select.this, exp.Select), "unbound ROW_NUMBER relation")
    inner = select.this
    check(not any(inner.args.get(k) for k in ("group", "distinct", "having", "joins", "qualify", "limit", "offset", "order", "with_")),
          "complex ranking input")
    columns = {c.alias_or_name: c.unalias() for c in inner.selects}
    where = tree.args.get("where")
    check(where and isinstance(where.this, exp.EQ) and isinstance(where.this.this, exp.Column)
          and _literal(where.this.expression) == 1, "ROW_NUMBER is not filtered to one winner")
    window = columns[where.this.this.name]
    check(isinstance(window, exp.Window) and isinstance(window.this, exp.RowNumber) and not window.args.get("spec"),
          "unsupported ranking function")
    check(isinstance(metric, exp.Column) and isinstance(columns[metric.name], exp.Column), "derived winner value")
    group = [columns[k.name] for k in key_exprs]
    check(group == window.args.get("partition_by") and all(isinstance(c, exp.Column) for c in group),
          "ranking grain differs from the output keys")
    order = window.args.get("order")
    check(order and all(isinstance(c.this, exp.Column) for c in order.expressions), "unbound ranking order")
    return ("row_number", columns[metric.name].name,
            [(c.this.name, bool(c.args.get("desc")), bool(c.args.get("nulls_first"))) for c in order.expressions],
            [c.name for c in group])


def analyze(sql, meta, scope, value, key_profiles):
    tree, outputs, partition, _, overwrite = target_select(sql, meta)
    check(overwrite and isinstance(tree, exp.Select), "append, set operation or unresolved production write")
    check(not any(tree.args.get(k) for k in ("with_", "distinct", "order", "offset", "limit", "having", "qualify")),
          "unsupported SELECT modifier")
    check(not (set(value["flags"]) - {"outside_g", "order_sensitive"}), "unstable or unbound production input")
    check(all(not set(p["flags"]) - {"outside_g", "order_sensitive"} for p in key_profiles.values()),
          "unstable business key")
    scans = value["input_reads"]
    check(1 <= len(scans) <= 2 and len({s["table"] for s in scans}) == len(scans), "self-join or complex lineage")
    by_alias = {s["alias"]: s["table"] for s in scans}
    partitions = {s["table"]: dates(s, partition) for s in scans}
    columns = {name: set() for name in partitions}
    for profile in [value, *key_profiles.values()]:
        for edge in profile["inputs"]:
            if edge["field"] != "*" and edge["field"] not in partition:
                columns[edge["table"]].add(edge["field"])
    keys, field = scope["keys"], scope["field"]
    metric = tree.selects[outputs.index(field)].unalias()
    key_exprs = [tree.selects[outputs.index(k)].unalias() for k in keys]
    check(all(isinstance(c, exp.Column) for c in key_exprs), "computed business key")
    joins, labels, rank = [], [], None
    if "order_sensitive" in value["flags"]:
        check(len(scans) == 1 and partitions[scans[0]["table"]] == [partition], "complex ranking lineage")
        rank = _rank(tree, metric, key_exprs)
        labels.append(rank[0])
        base = tree if rank[0] == "max_by" else tree.args["from_"].this.this
        where = base.args.get("where")
        check(where and len(_and_terms(where.this)) == len(partition)
              and len(scans[0]["physical_predicates"]) == len(partition), "ranking includes another filter")
        mapped = {scans[0]["table"]: rank[3]}
    else:
        check(isinstance(tree.args["from_"].this, exp.Table), "derived input relation needs analysis")
        typed_null = isinstance(metric, exp.Cast) and isinstance(metric.this, exp.Null)
        check(typed_null or all(isinstance(x, (exp.Column, exp.Identifier, exp.Star, exp.Sum, exp.Count,
                                 exp.Coalesce, exp.Null, exp.Literal, exp.Neg, exp.Paren, exp.Add))
                  for x in metric.walk()), "unknown calculation " + value["expression"])
        sources = [{by_alias[c.table]: c.name} for c in key_exprs]
        for join in tree.args.get("joins") or []:
            check(join.side in ("", "LEFT") and join.kind in ("", "INNER", "OUTER") and join.args.get("on"),
                  "unsupported join")
            right = by_alias[join.this.alias_or_name]
            for term in _and_terms(join.args["on"]):
                check(isinstance(term, exp.EQ) and isinstance(term.this, exp.Column), "complex join condition")
                a, b = term.this, term.expression
                if not isinstance(b, exp.Column):
                    source_dates = partitions[by_alias[a.table]]
                    check(len(source_dates) == 1 and a.name in partition and _literal(b) == source_dates[0][a.name],
                          "additional join filter")
                    continue
                if by_alias[a.table] == right:
                    a, b = b, a
                left = by_alias[a.table]
                check(left != right and by_alias[b.table] == right, "unbound join key")
                joins.append((left, a.name, right, b.name))
                for mapping in sources:
                    if mapping.get(left) == a.name:
                        mapping[right] = b.name
                    if mapping.get(right) == b.name:
                        mapping[left] = a.name
            check(joins, "join lacks key equalities")
            labels.append("join")
        mapped = {t: [source.get(t) for source in sources] for t in partitions}
        where = tree.args.get("where")
        if where:
            allowed = (exp.Column, exp.Identifier, exp.Literal, exp.Boolean, exp.Null, exp.Neg,
                       exp.And, exp.Or, exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE,
                       exp.In, exp.Is, exp.Not, exp.Paren, exp.Between)
            check(all(isinstance(n, allowed) for n in where.this.walk()), "unsupported filter")
            if any(c.name not in partition for c in where.find_all(exp.Column)):
                labels.append("where_filter")
        if isinstance(metric, (exp.Count, exp.Sum)):
            group = tree.args.get("group")
            check(group and group.expressions == key_exprs and not any(v for k, v in group.args.items() if k != "expressions"),
                  "aggregate grain differs from the output keys")
            check(isinstance(metric.this, (exp.Column, exp.Star, exp.Coalesce, exp.Literal)) and not metric.expressions,
                  "unsupported aggregate argument")
            labels.append("sum" if isinstance(metric, exp.Sum) else "count")
        else:
            check(not tree.args.get("group") and not metric.find(exp.AggFunc), "unsupported grouped expression")
        if metric.find(exp.Coalesce, exp.Null) or isinstance(metric, exp.Literal):
            labels.append("null_default")
        if any(len(parts) > 1 for parts in partitions.values()):
            check(isinstance(metric, (exp.Sum, exp.Count)) and len(scans) == 1, "unverified window calculation")
            labels.append("rolling_window")
        elif any(parts != [partition] for parts in partitions.values()):
            check(isinstance(metric, exp.Add) and len(joins) > 0 and any(p == [partition] for p in partitions.values())
                  and {by_alias[c.table] for c in metric.find_all(exp.Column)} == set(partitions),
                  "historical inputs lack a cumulative plus increment expression")
            labels.append("cumulative_delta")
        elif metric.find(exp.Add):
            raise Unresolved("unclassified addition")
        if not labels:
            check(isinstance(metric, exp.Column), "unknown scalar calculation")
            labels.append("identity")
    if scope["selection"]["mode"] == "keys":
        check(all(all(ks) and len(ks) == len(set(ks)) for ks in mapped.values()),
              "cannot preserve sample keys across the transformation")
    projection = list(dict.fromkeys([*keys, field]))
    selected = []
    for name in projection:
        expression = tree.selects[outputs.index(name)].unalias().copy()
        if isinstance(expression, exp.Cast) and isinstance(expression.this, exp.Null):
            expression = exp.Null()
        selected.append(exp.alias_(expression, name, quoted=True))
    tree.set("expressions", selected)
    return Rule(tree, labels, partitions, columns, mapped, joins, rank)


def _winner(rule, inputs, outputs, scope):
    method, column, order, keys = rule.rank
    groups = defaultdict(list)
    for row in next(iter(inputs.values())):
        groups[tuple(row[k] for k in keys)].append(row)
    actual = defaultdict(list)
    for row in outputs:
        actual[tuple(row[k] for k in scope["keys"])].append(row[scope["field"]])
    check(actual.keys() == groups.keys() and all(len(a) == 1 for a in actual.values()), "ranking population mismatch")
    ties = []
    for key, rows in groups.items():
        for name, descending, nulls_first in order:
            values = [row[name] for row in rows if row[name] is not None]
            if not values or nulls_first and len(values) < len(rows):
                check(method != "max_by", "MAX_BY has no non-NULL order value")
                best = None
            else:
                best = (max if descending else min)(values)
            rows = [row for row in rows if row[name] == best]
        candidates = {_typed(row[column]) for row in rows}
        check(_typed(actual[key][0]) in candidates, "observed winner is not a top candidate")
        if len(candidates) > 1:
            ties.append({"key": list(key), "candidates": len(candidates), "winner": actual[key][0]})
    return {"top_ties": ties, "verified": True}


def replay(rule, inputs, outputs, scope):
    """Demand agreement with the observed output, including missing keys and duplicate rows."""
    if rule.rank:
        return _winner(rule, inputs, outputs, scope)
    fields = list(dict.fromkeys([*scope["keys"], scope["field"]]))
    result = sqlite_rows(rule.query.sql(dialect="sqlite"), inputs,
                         {t: sorted(set(cols) | set(next(iter(rule.partitions[t])))) for t, cols in rule.columns.items()})
    def bag(rows):
        return Counter(tuple(_typed(row[k]) for k in fields) for row in rows)
    check(bag(result) == bag(outputs), "as-run replay conflicts with the measured output")
    evidence = {"verified": True, "input_rows": {name: len(rows) for name, rows in inputs.items()},
                "output_rows": len(outputs)}
    if rule.joins:
        left, _, right, _ = rule.joins[0]
        rk = [p[3] for p in rule.joins]
        lk = [p[1] for p in rule.joins]
        counts = Counter(tuple(row[k] for k in rk) for row in inputs[right] if all(row[k] is not None for k in rk))
        hits = [counts[tuple(row[k] for k in lk)] for row in inputs[left]]
        evidence.update(unmatched_left=hits.count(0), extra_matches=sum(max(0, n - 1) for n in hits))
    if "where_filter" in rule.labels and len(inputs) == 1:
        filtered = rule.query.copy()
        filtered.set("group", None)
        filtered.set("expressions", [exp.alias_(exp.Count(this=exp.Star()), "n")])
        kept = sqlite_rows(filtered.sql(dialect="sqlite"), inputs, {t: sorted(set(rule.columns[t]) | set(rule.partitions[t][0])) for t in inputs})[0]["n"]
        evidence["filtered_out"] = len(next(iter(inputs.values()))) - kept
    if "null_default" in rule.labels:
        evidence["null_inputs"] = {t: {k: sum(row[k] is None for row in inputs[t]) for k in sorted(cols)}
                                   for t, cols in rule.columns.items()}
    if "rolling_window" in rule.labels:
        evidence["days"] = len(next(iter(rule.partitions.values())))
    return evidence
