"""Read-only Spark and Presto plans with per-branch predicates and result coverage."""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from itertools import product
import json
import re

from sqlglot import exp, parse
from sqlglot.errors import ErrorLevel, SqlglotError

from evidence import IDENTIFIER_RE
from production import _literal, _ORDER_SENSITIVE_AGGREGATES, _UNSTABLE_FUNCS, table_name

MAX_KEYS = 128
MAX_SQL = 4096
MAX_BRANCHES = 4
# The UNION has one disjoint set of columns per branch, even on NULL-padded rows.
MAX_BUNDLE_COLUMNS = 64
# An intact IN list does not need the detail planner's Cartesian expansion.
MAX_BUNDLE_KEYS = 512
MAX_BUNDLE_SQL = 8192
MAX_BUNDLE_INPUT = 16384
# Read one sentinel row beyond the budget. A full branch is retried on its
# original statement, never passed to a caller or to the coverage cache.
MAX_BRANCH_ROWS = 4096
INTEGER = re.compile(r"tinyint|smallint|int|integer|bigint|long|decimal\(\d+,0\)")
TEXT = re.compile(r"string|varchar(?:\(\d+\))?|text")
MARK = chr(96)


def quote(name, engine="SPARK"):
    if not IDENTIFIER_RE.fullmatch(name):
        raise ValueError("Invalid column name")
    mark = '"' if engine == "PRESTO" else MARK
    return mark + name + mark


def _table_sql(table, engine):
    return ".".join(quote(part, engine) for part in table.split("."))


@lru_cache(maxsize=128)
def validate_read(sql, engine="SPARK"):
    try:
        statements = [s for s in parse(sql, read=engine.lower()) if s is not None]
    except (SqlglotError, RecursionError) as exc:
        raise ValueError("Cannot verify read-only SQL") from exc
    if (len(statements) != 1 or not isinstance(statements[0], (exp.Select, exp.SetOperation))
            or statements[0].find(exp.DML, exp.DDL, exp.Command, exp.Into, exp.Lock) is not None):
        raise ValueError("Expected a single read-only query")
    return statements[0]


def simple_table(sql, engine="SPARK", *, for_metadata=False):
    if len(sql) > (MAX_BUNDLE_SQL if for_metadata else MAX_SQL):
        return None
    tree = validate_read(sql, engine)
    if not isinstance(tree, exp.Select) or not tree.args.get("from_") or not tree.args.get("where"):
        return None
    allowed = {"from_", "where", "expressions"}
    if for_metadata:
        allowed.add("group")
    if any(value for name, value in tree.args.items() if name not in allowed):
        return None
    table = tree.args["from_"].this
    if not isinstance(table, exp.Table) or any(
        value for name, value in table.args.items() if name not in {"this", "db", "catalog"}
        and not (for_metadata and name == "alias")
    ):
        return None
    try:
        return table_name(table)
    except ValueError:
        return None


def repeatable(sql, engine="SPARK"):
    tree = validate_read(sql, engine)
    if tree.find(exp.Limit, exp.Offset, exp.TableSample, exp.Window, exp.Anonymous,
                 *_ORDER_SENSITIVE_AGGREGATES) is not None:
        return False
    return not any(_relative_time(x) or (isinstance(x, exp.Func)
                   and (x.key.startswith("current") or x.key in _UNSTABLE_FUNCS)) for x in tree.walk())


def _relative_time(node):
    # Some dialects parse a bare clock keyword as an unqualified column.
    if isinstance(node, exp.Column):
        return (not node.table and not node.this.args.get("quoted")
                and node.name.lower() in {"localtimestamp", "localtime", "current_time",
                                          "current_timestamp", "current_date", "sysdate"})
    if node.key in ("localtime", "localtimestamp"):
        return True
    if isinstance(node, exp.StrToUnix) and node.this is None:
        return True
    if not isinstance(node, (exp.Cast, exp.StrToUnix)):
        return False
    return any(v.is_string and v.this.strip().lower() in {"now", "today", "tomorrow", "yesterday"}
               for v in node.find_all(exp.Literal))


def _column(node, types):
    if not isinstance(node, exp.Column) or len(node.parts) != 1 or node.name not in types:
        raise ValueError("Not a bound source column")
    return node.name


def _as_text(column, engine):
    kind = "VARCHAR" if engine == "PRESTO" else "STRING"
    return f"CAST({quote(column, engine)} AS {kind})"


def _portable_text_cast(kind):
    return bool(INTEGER.fullmatch(kind) or TEXT.fullmatch(kind))


def _projection(tree, types, engine):
    fields = []
    for select in tree.selects:
        item = select.unalias()
        alias = select.alias_or_name
        if not IDENTIFIER_RE.fullmatch(alias):
            raise ValueError("Unbound output name")
        if isinstance(item, exp.Count) and item.sql(dialect=engine.lower()).upper() == "COUNT(*)" and len(tree.selects) == 1:
            return ((alias, "count(*)"),)
        if (isinstance(item, exp.Cast) and item.to.sql(dialect=engine.lower()) ==
                ("VARCHAR" if engine == "PRESTO" else "STRING") and select.alias):
            column = _column(item.this, types)
            if not _portable_text_cast(types[column]):
                raise ValueError("Unproven text cast")
            expression = _as_text(column, engine)
        else:
            expression = quote(_column(item, types), engine)
        fields.append((alias, expression))
    if not fields or len({name.lower() for name, _ in fields}) != len(fields):
        raise ValueError("Missing or duplicate projection")
    return tuple(fields)


def _clauses(node):
    """Bounded DNF for coverage proofs only. The original predicate remains in the scan."""
    if isinstance(node, exp.Paren):
        return _clauses(node.this)
    if not isinstance(node, (exp.And, exp.Or)):
        return [[node]]
    left, right = _clauses(node.this), _clauses(node.expression)
    size = len(left) + len(right) if isinstance(node, exp.Or) else len(left) * len(right)
    if size > MAX_KEYS:
        raise ValueError("Too many conditions")
    return left + right if isinstance(node, exp.Or) else [a + b for a in left for b in right]


def _key_value(literal, kind):
    value = _literal(literal)
    if type(value) is int and INTEGER.fullmatch(kind) and abs(value) < 10**18:
        return value
    if isinstance(value, str) and TEXT.fullmatch(kind) and re.fullmatch(r"[A-Za-z0-9 _.:@/+-]*", value):
        return value
    raise ValueError("Unverified key coercion")


@dataclass(frozen=True)
class Detail:
    table: str
    where: str
    fixed: tuple
    keys: tuple
    domain: object
    fields: tuple
    key_types: tuple
    engine: str = "SPARK"

    @property
    def aliases(self):
        return tuple(name for name, _ in self.fields)

    @property
    def count(self):
        return self.fields[0][1] == "count(*)"

    @property
    def kind(self):
        return "scalar" if self.count else "sample"

    @property
    def single_date(self):
        # describe() already proved identical fixed partition values for all
        # disjuncts. A date used as a varying sample key is not fixed.
        if any(key.lower() in _DATE_KEYS for key in self.keys):
            return False
        return True if any(key.lower() in _DATE_KEYS for key, _ in self.fixed) else None

    @property
    def basis(self):
        return self.table, self.fixed, self.keys, self.key_types

    def covers(self, other):
        return (not self.count and self.basis == other.basis
                and (self.domain is None or other.domain is not None and other.domain <= self.domain))


def describe(sql, metadata, engine="SPARK"):
    """Match small, deterministic, explicitly partitioned SELECTs only."""
    table = simple_table(sql, engine)
    if not table or not metadata or not metadata.get("partitionKeys"):
        return None
    tree = validate_read(sql, engine)
    if any(node.comments or _relative_time(node) for node in tree.walk()):
        return None
    try:
        types = {c["name"]: c["type"].lower().replace(" ", "") for c in metadata["columns"]}
        partition = set(metadata["partitionKeys"])
        fields = _projection(tree, types, engine)
        sample_keys = set(metadata.get("sampleKeys", []))
        predicate = tree.args["where"].this
        fixed, keys, domain = None, None, set()
        for clause in _clauses(predicate):
            scope, samples = {}, {}
            for atom in clause:
                if not isinstance(atom, (exp.EQ, exp.In, exp.Is)):
                    return None
                name = _column(atom.this, types)
                if name in partition or (name not in sample_keys if sample_keys else
                                         not INTEGER.fullmatch(types[name])):
                    if not isinstance(atom, exp.EQ) or _literal(atom.expression) is None or name in scope:
                        return None
                    scope[name] = atom.expression.sql(dialect=engine.lower())
                    continue
                if name in samples:
                    return None
                if isinstance(atom, exp.Is) and isinstance(atom.expression, exp.Null):
                    samples[name] = {None}
                elif isinstance(atom, exp.EQ):
                    samples[name] = {_key_value(atom.expression, types[name])}
                elif isinstance(atom, exp.In) and atom.expressions and not atom.args.get("query"):
                    samples[name] = {_key_value(v, types[name]) for v in atom.expressions}
                else:
                    return None
            if not partition <= scope.keys():
                return None
            if not samples and not metadata.get("allowAll"):
                return None
            if samples and sample_keys and set(samples) != sample_keys:
                return None
            scope, columns = tuple(sorted(scope.items())), tuple(sorted(samples or sample_keys))
            if fixed is not None and (fixed != scope or keys != columns or bool(samples) != bool(domain)):
                return None
            fixed, keys = scope, columns
            if samples:
                for pair in product(*(samples[key] for key in keys)):
                    domain.add(pair)
                    if len(domain) > MAX_KEYS:
                        return None
        return Detail(table, predicate.sql(dialect=engine.lower()), fixed, keys, frozenset(domain) or None,
                      fields, tuple(types[k] for k in keys), engine)
    except (ValueError, KeyError, SqlglotError, RecursionError):
        return None


@dataclass(frozen=True)
class BundleRead:
    engine: str
    aliases: tuple
    kind: str
    single_date: bool | None


# Only wrap a single deterministic SELECT. These expressions are never
# translated, moved through a filter, or used to infer coverage of other reads.
_BUNDLE_NODES = {
    exp.Select, exp.From, exp.Table, exp.TableAlias, exp.Where, exp.Group,
    exp.Column, exp.Identifier, exp.Alias, exp.Star, exp.Distinct, exp.Paren,
    exp.Literal, exp.Null, exp.Boolean, exp.And, exp.Or, exp.Not, exp.Is,
    exp.In, exp.Between, exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE,
    exp.Add, exp.Sub, exp.Neg, exp.Mul, exp.Div, exp.Mod,
    exp.Count, exp.Sum, exp.Min, exp.Max, exp.Avg,
    exp.Case, exp.If, exp.Coalesce, exp.Nullif, exp.Cast, exp.TryCast,
    exp.DataType, exp.DataTypeParam, exp.Length, exp.Lower, exp.Upper,
    exp.Trim, exp.Substring, exp.Abs, exp.Round,
    exp.SHA2Digest, exp.SHA2, exp.Encode, exp.Hex, exp.LowerHex, exp.Concat,
    exp.Array, exp.ArraySize, exp.ArrayToString, exp.JSONFormat, exp.Struct,
    exp.SplitPart, exp.Like, exp.RegexpReplace, exp.Hour, exp.StrToUnix,
    exp.NullSafeEQ, exp.NullSafeNEQ, exp.ConcatWs, exp.Replace, exp.RegexpLike,
    exp.JSONExtractScalar, exp.JSONPath, exp.JSONPathRoot, exp.JSONPathKey, exp.JSONPathSubscript,
}
_NATIVE_FUNCTIONS = {"PRESTO": {"crc32", "checksum"}, "SPARK": {"hash", "xxhash64", "pmod"}}
_SAMPLE_IDS = {"roleid", "accountid", "userid", "orderid", "playerid", "id"}
_DATE_KEYS = {"logymd", "logym", "ds", "dt"}


def _bundle_node(node, engine):
    if type(node) is exp.Anonymous:
        return node.name.lower() in _NATIVE_FUNCTIONS[engine]
    if _relative_time(node):
        return False
    return type(node) in _BUNDLE_NODES


def _restrictions(predicate, partition_keys, sample_keys):
    """Recognize conjunctive literal bounds; never infer a key from one arm of OR."""
    fixed, sampled = set(), set()
    # A date equality cannot hide a range on a second declared partition key.
    partition_names = _DATE_KEYS.union(partition_keys)
    date_columns = {id(c) for c in predicate.find_all(exp.Column) if c.name.lower() in partition_names}
    fixed_dates = set()
    pending = [predicate]
    while pending:
        atom = pending.pop().unnest()
        if isinstance(atom, exp.And):
            pending.extend((atom.this, atom.expression))
            continue
        if not isinstance(atom, (exp.EQ, exp.In, exp.Between)) or not isinstance(atom.this, exp.Column):
            continue
        name = atom.this.name.lower()
        if isinstance(atom, exp.Between):
            values = [atom.args["low"], atom.args["high"]]
        else:
            values = atom.expressions if isinstance(atom, exp.In) else [atom.expression]
        if not 0 < len(values) <= MAX_BUNDLE_KEYS or not all(isinstance(v, exp.Literal) for v in values):
            continue
        if name in partition_names and len(values) == 1:
            fixed_dates.add(id(atom.this))
        if name in partition_keys or (name in _DATE_KEYS and all(
                re.fullmatch(r"[0-9]{4}-?[0-9]{2}(?:-?[0-9]{2})?", v.this) for v in values)):
            fixed.add(name)
        elif not isinstance(atom, exp.Between) and (
                name in sample_keys if sample_keys else name.replace("_", "") in _SAMPLE_IDS):
            sampled.add(name)
    single_date = date_columns == fixed_dates if date_columns else None
    return bool(fixed), bool(sampled) and set(sample_keys) <= sampled, single_date


def _group_keys(tree, group):
    aliases = {item.alias.lower(): item.unalias() for item in tree.selects if item.alias}
    for key in group.expressions:
        key = key.unnest()
        if isinstance(key, exp.Literal) and key.is_int:
            if len(key.this) > 4 or not 1 <= int(key.this) <= len(tree.selects):
                return
            key = tree.selects[int(key.this) - 1].unalias()
        elif isinstance(key, exp.Column) and not key.table:
            key = aliases.get(key.name.lower(), key)
        yield key.unnest()


def _has_aggregate(expr, engine):
    # sqlglot represents Presto's checksum aggregate as a generic function.
    return expr.find(exp.AggFunc) is not None or (engine == "PRESTO" and any(
        f.name.lower() == "checksum" for f in expr.find_all(exp.Anonymous)))


@lru_cache(maxsize=256)
def bundle_shape(sql, engine, lightweight, partition_keys=(), sample_keys=()):
    """Identify scalar aggregates and row-guarded groups or key samples."""
    if len(sql) > MAX_BUNDLE_SQL:
        return None
    tree = validate_read(sql, engine)
    allowed = {"from_", "where", "expressions", "group"}
    if (not isinstance(tree, exp.Select) or not tree.args.get("from_")
            or any(v for k, v in tree.args.items() if k not in allowed)
            or not tree.args.get("where") or not tree.args["where"].find(exp.Column)):
        return None
    table = tree.args["from_"].this
    try:
        table_name(table)
    except ValueError:
        return None
    if any(node.comments or not _bundle_node(node, engine)
           or (node is not tree and isinstance(node, exp.Select)) for node in tree.walk()):
        return None
    dated, sampled, single_date = _restrictions(tree.args["where"].this, partition_keys, sample_keys)
    if len(sql) > MAX_SQL and not sampled:
        return None
    group = tree.args.get("group")
    if group:
        if not (lightweight or dated) or not group.expressions or any(
                v for k, v in group.args.items() if k != "expressions"):
            return None
        keys = list(_group_keys(tree, group))
        if len(keys) != len(group.expressions):
            return None
        if not lightweight and not sampled:
            # Avoid grouping the full population by a high-cardinality identifier.
            for key in keys:
                if isinstance(key, exp.Mod) and isinstance(key.expression, exp.Literal) and key.expression.is_int:
                    if len(key.expression.this) <= 4 and 0 < int(key.expression.this) <= MAX_BRANCH_ROWS:
                        continue
                if any(c.name.lower() in sample_keys or c.name.lower().replace("_", "") in _SAMPLE_IDS
                       for c in key.find_all(exp.Column)):
                    return None
        kind = "group"
    elif _has_aggregate(tree, engine):
        kind = "scalar"
    elif sampled and (dated or lightweight):
        kind = "sample"
    else:
        return None
    names = []
    for item in tree.selects:
        expr = item.unalias()
        if not item.alias and not isinstance(expr, exp.Column):
            return None
        if kind == "scalar" and not _has_aggregate(expr, engine):
            return None
        name = item.alias_or_name
        if not IDENTIFIER_RE.fullmatch(name) or name.lower() in names or name != name.lower():
            return None
        names.append(name)
    return BundleRead(engine, tuple(names), kind, single_date)


ENGINES = ("PRESTO", "SPARK")


def engine_option(value):
    if value is None:
        return None
    if not isinstance(value, str) or value.upper() not in (*ENGINES, "AUTO"):
        raise ValueError("engine must be AUTO, PRESTO or SPARK")
    return None if value.upper() == "AUTO" else value.upper()


def route_read(sql, metadata, *, engine=None, lightweight=False, long=False, packed=False):
    """An explicit request is native SQL. Unqualified migration SQL historically uses Spark syntax."""
    selected = engine_option(engine)
    tree = validate_read(sql, selected or "SPARK")
    if selected:
        return selected, sql
    if long or packed or len(sql) > MAX_SQL or not isinstance(tree, exp.Select):
        return "SPARK", sql
    # Double quotes and backslash escapes have different literal semantics across the engines.
    if '"' in sql or "\\" in sql or any(node.comments for node in tree.walk()):
        return "SPARK", sql
    types = {c["name"]: c["type"].lower().replace(" ", "") for c in (metadata or {}).get("columns", [])}
    has_cast = tree.find(exp.Cast) is not None
    if has_cast:
        # Integer and text columns can be rendered losslessly in either dialect, including NULL.
        # Never modify the cached parse tree or rewrite a cast inside a filter.
        tree = tree.copy()
        for cast in list(tree.find_all(exp.Cast)):
            if (not isinstance(cast.parent, exp.Alias) or cast.parent.parent is not tree
                    or not isinstance(cast.this, exp.Column) or len(cast.this.parts) != 1
                    or not _portable_text_cast(types.get(cast.this.name, ""))
                    or cast.to.sql(dialect="spark") != "STRING" or cast.args.get("format")):
                return "SPARK", sql
            cast.replace(exp.Cast(this=cast.this.copy(), to=exp.DataType.build("VARCHAR", dialect="presto")))
    # Only translate this portable subset. In particular, UDFs, joins, windows and
    # implicit conversions inside expressions require the author's native dialect.
    portable = (exp.Select, exp.From, exp.Table, exp.Column, exp.Identifier, exp.Alias, exp.Literal, exp.Star,
                exp.Count, exp.Where, exp.EQ, exp.Is, exp.Null, exp.In, exp.And, exp.Or, exp.Paren, exp.Limit,
                exp.Cast, exp.DataType)
    if not all(isinstance(node, portable) for node in tree.walk()):
        return "SPARK", sql
    limit = tree.args.get("limit")
    small_limit = limit and isinstance(limit.expression, exp.Literal) and limit.expression.is_int and (
        0 <= int(limit.expression.this) <= MAX_KEYS)
    shape = describe(sql, metadata)
    if tree.args.get("from_") and not (lightweight or (shape and shape.domain) or (small_limit and not tree.find(exp.Count))):
        return "SPARK", sql
    if not metadata and tree.find(exp.EQ, exp.In):
        return "SPARK", sql
    if metadata:
        for predicate in tree.find_all(exp.EQ, exp.In):
            try:
                kind = types[_column(predicate.this, types)]
                for value in (predicate.expressions if isinstance(predicate, exp.In) else [predicate.expression]):
                    _key_value(value, kind)
            except (ValueError, KeyError):
                return "SPARK", sql
    try:
        translated = tree.sql(dialect="presto", unsupported_level=ErrorLevel.RAISE) if MARK in sql or has_cast else sql
        if tree != validate_read(translated, "PRESTO"):
            return "SPARK", sql
    except (SqlglotError, ValueError):
        return "SPARK", sql
    return "PRESTO", translated


def scan_plan(jobs):
    first = jobs[0][1]
    exprs = list(dict.fromkeys(expr for _, shape in jobs for _, expr in shape.fields))
    columns = {expr: f"trace_col_{i}" for i, expr in enumerate(exprs)}
    selects = [] if first.count else [f"{expr} AS {name}" for expr, name in columns.items()]
    branches = {}
    for i, (job, shape) in enumerate(jobs):
        name = f"trace_match_{i}"
        test = f"CASE WHEN ({shape.where}) THEN 1"
        if first.count:
            selects.append(f"COUNT({test} END) AS {name}")
            branches[str(job)] = {"columns": {shape.fields[0][0]: name}}
        else:
            selects.append(f"{test} ELSE 0 END AS {name}")
            branches[str(job)] = {"flag": name, "columns": {a: columns[e] for a, e in shape.fields}}
    if not first.count:
        selects.append("COUNT(*) OVER () AS trace_total")
    fixed = " AND ".join(f"{quote(key, first.engine)}={value}" for key, value in first.fixed)
    keys = " OR ".join(f"({test})" for test in dict.fromkeys(shape.where for _, shape in jobs))
    sql = f"SELECT {', '.join(selects)}\nFROM {_table_sql(first.table, first.engine)}\nWHERE {fixed} AND ({keys})"
    return {"kind": "count" if first.count else "scan", "sql": sql, "branches": branches}


def union_plan(jobs):
    """Use disjoint columns to preserve branch types, including SQL NULLs."""
    mappings = {job: {alias: f"trace_{i}_{j}" for j, alias in enumerate(shape.aliases)}
                for i, (job, _, shape) in enumerate(jobs)}
    columns = [column for mapping in mappings.values() for column in mapping.values()]
    selects, branches = [], {}
    for i, (job, sql, shape) in enumerate(jobs):
        reverse = {column: alias for alias, column in mappings[job].items()}
        fields = [f"q.{quote(reverse[c], shape.engine)} AS {c}" if c in reverse else f"NULL AS {c}" for c in columns]
        branches[str(job)] = {"tag": str(i), "columns": mappings[job]}
        inner = sql.strip().removesuffix(';')
        if isinstance(shape, BundleRead):
            branches[str(job)]["read_kind"] = shape.kind
            if shape.kind == "scalar":
                branches[str(job)]["single_row"] = True
            else:
                branches[str(job)]["row_limit"] = MAX_BRANCH_ROWS
                inner += f"\nLIMIT {MAX_BRANCH_ROWS + 1}"
        selects.append(f"SELECT {i} AS trace_branch, {', '.join(fields)}\nFROM (\n{inner}\n) q")
    projected = ", ".join(["u.trace_branch", *("u." + c for c in columns)])
    sql = f"SELECT {projected}, COUNT(*) OVER () AS trace_total FROM (\n" + "\nUNION ALL\n".join(selects) + "\n) u"
    return {"kind": "union", "sql": sql, "branches": branches}


def typed_plan(plan, outputs, engine="SPARK"):
    """Preserve SQL NULL separately from the empty string returned by some CLI versions."""
    columns = {}
    for job, branch in plan["branches"].items():
        types = outputs[job]
        if not types:
            continue
        branch["types"] = types
        branch.setdefault("columns", {a: a for a in types})
        if set(branch["columns"]) != set(types):
            raise ValueError("Typed output does not match the projection")
        for column in branch["columns"].values():
            columns.setdefault(column, f"trace_is_null_{len(columns)}")
    if not columns:
        return plan
    selected = [f"q.{quote(c, engine)}" for c in columns]
    if plan["kind"] == "scan":
        selected += ["q." + b["flag"] for b in plan["branches"].values()]
    elif plan["kind"] == "union":
        selected.append("q.trace_branch")
    selected.append("q.trace_total" if plan["kind"] in ("scan", "union") else "COUNT(*) OVER () AS trace_total")
    selected += [f"CASE WHEN q.{quote(c, engine)} IS NULL THEN 1 ELSE 0 END AS {flag}" for c, flag in columns.items()]
    plan["nulls"] = columns
    plan["sql"] = f"SELECT {', '.join(selected)} FROM (\n{plan['sql'].strip().removesuffix(';')}\n) q"
    return plan


def _typed_value(value, kind):
    kind = kind.lower().replace(" ", "")
    if INTEGER.fullmatch(kind) and re.fullmatch(r"-?\d+", str(value)):
        return int(value)
    if TEXT.fullmatch(kind) or kind in ("date", "timestamp") or kind.startswith("decimal("):
        return str(value)
    if kind in ("float", "double"):
        return float(value)
    if kind == "boolean" and str(value).lower() in ("true", "false", "1", "0"):
        return str(value).lower() in ("true", "1")
    raise ValueError("Cannot verify type " + kind)


def split_rows(plan, rows):
    if plan["kind"] in ("single", "packed") and not plan.get("nulls"):
        return {job: rows for job in plan["branches"]}
    if plan["kind"] in ("scan", "union") or plan.get("nulls"):
        if any(str(r.get("trace_total")) != str(len(rows)) for r in rows):
            raise ValueError("Incomplete physical result")
    if plan["kind"] == "count" and len(rows) != 1:
        raise ValueError("COUNT must return one row")
    out = {job: [] for job in plan["branches"]}
    for row in rows:
        matched = False
        for job, branch in plan["branches"].items():
            if "tag" in branch and str(row["trace_branch"]) != branch["tag"]:
                continue
            if "flag" in branch:
                flag = str(row[branch["flag"]])
                if flag not in ("0", "1"):
                    raise ValueError("Invalid branch flag")
                if flag == "0":
                    continue
            item = {}
            for alias, column in branch["columns"].items():
                value = row[column]
                if branch.get("types"):
                    flag = str(row[plan["nulls"][column]])
                    if flag not in ("0", "1") or (flag == "0" and value is None):
                        raise ValueError("Invalid NULL flag")
                    value = None if flag == "1" else _typed_value(value, branch["types"][alias])
                item[alias] = value
            out[job].append(item)
            matched = True
        if not matched:
            raise ValueError("Unmapped physical row")
    if any(branch.get("single_row") and len(out[job]) != 1 for job, branch in plan["branches"].items()):
        raise ValueError("Scalar aggregate must return exactly one row per branch")
    return out


def split_pack(members, rows):
    """Legacy run9 named_struct payloads intentionally use their original string convention."""
    pairs = {name: [] for name in members}
    for row in rows:
        obj = json.loads(bytes.fromhex(row["payload"]), parse_float=str, parse_int=str)
        if not isinstance(obj, dict) or row["job_key"] not in pairs:
            raise ValueError("Unknown packed branch or payload")
        pairs[row["job_key"]].append({key: "" if value is None else str(value) for key, value in obj.items()})
    return pairs


def project_detail(source, target, rows):
    """A complete result can answer a stricter query only at the same grain and row scope."""
    if not source or not target or not source.covers(target):
        return None
    available = {expr: alias for alias, expr in source.fields}
    if not target.count and any(expr not in available for _, expr in target.fields):
        return None
    if source.domain != target.domain:
        aliases = [available.get(quote(k, source.engine)) or available.get(_as_text(k, source.engine)) for k in source.keys]
        if not all(aliases):
            return None
        filtered = []
        for row in rows:
            key = []
            for alias, kind in zip(aliases, source.key_types):
                value = row[alias]
                if value is None:
                    key.append(None)
                elif INTEGER.fullmatch(kind) and re.fullmatch(r"-?[0-9]+", str(value)):
                    key.append(int(value))
                elif TEXT.fullmatch(kind) and isinstance(value, str) and value:
                    key.append(value)
                else:
                    return None
            key = tuple(key)
            if source.domain is not None and key not in source.domain:
                return None
            if key in target.domain:
                filtered.append(row)
        rows = filtered
    if target.count:
        return [{target.fields[0][0]: str(len(rows))}]
    return [{alias: row[available[expr]] for alias, expr in target.fields} for row in rows]
