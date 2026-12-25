"""Build bounded SELECTs and compare two verified, untruncated query receipts.

The adapter supplying a receipt must bind its environment, query ID, executed
scope and result to the real platform response. This module has no connector
or credentials. A request ID can record a refusal before a query was accepted.
Use protected keys and values when the result or denial message is sensitive.
"""

import math
import re
from collections import Counter, defaultdict
from collections.abc import Mapping
from decimal import Decimal


SIDES = ("left", "right")
IDENTIFIER = r"[A-Za-z_][A-Za-z_0-9]*"
IDENTIFIER_RE = re.compile(IDENTIFIER)
SHA_RE = re.compile(r"[a-f0-9]{64}")
NUMBER = r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[Ee][+-]?\d+)?"
EQUALITY = re.compile(
    rf'(?P<column>{IDENTIFIER}|"{IDENTIFIER}"|`{IDENTIFIER}`)\s*=\s*'
    rf"(?P<value>'(?:''|[^'])*'|{NUMBER}|TRUE\b|FALSE\b)",
    re.IGNORECASE,
)
AND = re.compile(r"\s*AND\b\s*", re.IGNORECASE)


def _object(value, label):
    if not isinstance(value, Mapping):
        raise ValueError(f"{label} must be an object")
    return value


def _name(value, label):
    if not isinstance(value, str) or not IDENTIFIER_RE.fullmatch(value):
        raise ValueError(f"Invalid {label}")
    return value


def _table(value):
    if not isinstance(value, str) or len(value.split(".")) not in (2, 3):
        raise ValueError("Use a schema-qualified physical table")
    return ".".join(_name(part, "table identifier") for part in value.split("."))


def _text(value, label):
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"{label} must be a nonempty string")
    return value


def _columns(value, label="keys", *, allow_empty=False):
    if not isinstance(value, (tuple, list)) or not value and not allow_empty:
        raise ValueError(f"{label} must be a column list with at least one column for records")
    names = tuple(_name(column, label) for column in value)
    if len(set(name.lower() for name in names)) != len(names):
        raise ValueError(f"{label} contains duplicate columns")
    return names


def _partition_scalar(value):
    if type(value) in (str, int, bool) or type(value) is float and math.isfinite(value):
        return value
    raise ValueError("Partition values must be concrete strings, integers, booleans or finite numbers")


def _literal_value(token):
    if token.startswith("'"):
        return token[1:-1].replace("''", "'")
    if token.upper() in ("TRUE", "FALSE"):
        return token.upper() == "TRUE"
    if not re.search(r"[.Ee]", token):
        return int(token)
    value = float(token)
    if not math.isfinite(value) or Decimal(str(value)) != Decimal(token):
        raise ValueError("Partition number cannot be represented exactly as a JSON number")
    return value


def parse_partition(spec):
    """Return a concrete equality map. An absent or blank specification is empty."""
    if spec is None or isinstance(spec, str) and not spec.strip():
        return {}
    if isinstance(spec, Mapping):
        values = [(_name(key, "partition column"), _partition_scalar(value)) for key, value in spec.items()]
    elif isinstance(spec, str):
        remaining = re.sub(r"^WHERE\b\s*", "", spec.strip(), count=1, flags=re.IGNORECASE)
        values = []
        while True:
            match = EQUALITY.match(remaining)
            if not match:
                raise ValueError("Expected a partition equality such as logymd='2030-12-03'")
            column, token = match.group("column", "value")
            values.append((column.strip('"`'), _literal_value(token)))
            remaining = remaining[match.end() :]
            if not remaining.strip():
                break
            join = AND.match(remaining)
            if not join:
                raise ValueError("Only AND can join partition equalities")
            remaining = remaining[join.end() :]
    else:
        raise ValueError("Partition must be an equality string or object")
    if len({key.lower() for key, _ in values}) != len(values):
        raise ValueError("Partition specifies a column twice")
    return dict(sorted(values))


def _typed(value):
    """Return sortable, hashable tags so Python's True == 1 does not merge values."""
    if value is None:
        return ("null",)
    if type(value) is bool:
        return ("boolean", value)
    if type(value) is int:
        return ("integer", value)
    if type(value) is float and math.isfinite(value):
        return ("float", value)
    if isinstance(value, Decimal) and value.is_finite():
        return ("decimal", value)
    if isinstance(value, str):
        return ("text", value)
    if isinstance(value, bytes):
        return ("binary", value)
    if isinstance(value, (tuple, list)):
        return ("array", tuple(_typed(item) for item in value))
    if isinstance(value, Mapping) and all(isinstance(k, str) for k in value):
        return ("object", tuple((k, _typed(v)) for k, v in sorted(value.items())))
    raise ValueError("Value cannot be represented as a typed SQL result")


def _view(item):
    tag = item[0]
    if tag == "null":
        return {"type": tag, "value": None}
    value = item[1]
    if tag == "array":
        value = [_view(v) for v in value]
    elif tag == "object":
        value = {k: _view(v) for k, v in value}
    elif tag == "binary":
        value = value.hex()
    elif tag == "decimal":
        value = str(value)
    return {"type": tag, "value": value}


def _key_view(key):
    return [_view(item) for item in key]


def _selection(spec, width):
    spec = _object(spec, "selection")
    mode = spec.get("mode")
    if mode == "all" and set(spec) == {"mode"}:
        return mode, {}
    if mode != "keys" or not width or set(spec) != {"mode", "keys"}:
        raise ValueError("Selection must be all rows or a fixed list of keys")
    raw_keys = spec["keys"]
    if not isinstance(raw_keys, (tuple, list)) or not raw_keys:
        raise ValueError("A key selection requires at least one explicit key")
    by_key = {}
    for row in raw_keys:
        if not isinstance(row, (tuple, list)) or len(row) != width:
            raise ValueError("Selection key width differs from the declared grain")
        values = tuple(_partition_scalar(v) if v is not None else None for v in row)
        typed_key = tuple(_typed(v) for v in values)
        if typed_key in by_key:
            raise ValueError("Selection contains a duplicate key")
        by_key[typed_key] = values
    return mode, by_key


def _filters(partition, row_scope):
    """Merge filters and reject row predicates which change a frozen partition."""
    by_name = {key.lower(): (key, value) for key, value in partition.items()}
    for key, value in row_scope.items():
        prior = by_name.get(key.lower())
        if prior and (prior[0] != key or _typed(prior[1]) != _typed(value)):
            raise ValueError("Row scope conflicts with the frozen partition")
        by_name[key.lower()] = (key, value)
    return dict(sorted(by_name.values()))


def _text_sides(value, label, required=False):
    spec = _object(value, label)
    if set(spec) - set(SIDES) or required and set(spec) != set(SIDES):
        raise ValueError(f"{label} must use left and right")
    return {side: _text(name, label) for side, name in spec.items()}


def _observation(spec):
    observation = spec.get("observation", "records")
    if observation not in ("records", "aggregate"):
        raise ValueError("Observation must be records or aggregate")
    return observation


def _location(spec, fallback=None, *, observation="records"):
    if fallback is None:
        fallback = {}
    location = {
        "table": _table(spec.get("table", fallback.get("table"))),
        "field": _name(spec.get("field", fallback.get("field")), "field"),
        "keys": _columns(
            spec.get("keys", fallback.get("keys", ())), allow_empty=observation == "aggregate"
        ),
        "partition": parse_partition(spec.get("partition", fallback.get("partition"))),
        "row_scope": parse_partition(spec.get("row_scope", fallback.get("row_scope"))),
    }
    if not location["partition"]:
        raise ValueError("A nonempty original physical partition is required")
    if any(
        key != location["field"] and key.lower() == location["field"].lower() for key in location["keys"]
    ):
        raise ValueError("Field and key differ only by case")
    _filters(location["partition"], location["row_scope"])
    return location


def _side_location(scope, base, side, *, observation="records"):
    physical = _object(scope.get("physical", {}), "physical mapping")
    if set(physical) - set(SIDES):
        raise ValueError("Physical mappings must use left and right")
    entry = _object(physical.get(side, {}), f"{side} physical mapping")
    loc = _location(entry, fallback=base, observation=observation)
    if len(loc["keys"]) != len(base["keys"]):
        raise ValueError("Physical key width differs from the declared grain")
    # A field used as a key must map to the same physical column in both roles.
    for logical_key, physical_key in zip(base["keys"], loc["keys"]):
        if (logical_key == base["field"]) != (physical_key == loc["field"]):
            raise ValueError("Field and key mappings conflict")
    if _typed(base) == _typed(loc):
        return loc
    source = _text(entry.get("source"), f"{side} mapping source")
    for name in ("partition", "row_scope"):
        if _typed(base[name]) == _typed(loc[name]):
            continue
        mapping = _object(entry.get("mapping_evidence"), f"{side} mapping evidence")
        logical = parse_partition(mapping.get("original_" + name))
        physical_expected = parse_partition(mapping.get("physical_" + name))
        if _typed(logical) != _typed(base[name]) or _typed(physical_expected) != _typed(loc[name]):
            raise ValueError(f"{side} {name} mapping is missing its exact original and physical predicates")
    return dict(loc, source=source)


def _dialect(name):
    name = name.upper()
    if name in ("SPARK", "KYUUBI_SPARK", "HIVE"):
        return "spark"
    if name in ("PRESTO", "TRINO"):
        return "presto"
    if name == "ANSI":
        return "ansi"
    raise ValueError("Use an explicit SQL dialect: ANSI, Presto or Spark")


def _sql_literal(value, dialect):
    if type(value) is bool:
        return "TRUE" if value else "FALSE"
    if type(value) in (int, float):
        return str(value)
    if re.fullmatch(r"[A-Za-z0-9 _.:@/+\-]*", value):
        return "'" + value + "'"
    if dialect in ("spark", "presto"):
        hx = value.encode("utf-8").hex()
        return f"decode(unhex('{hx}'), 'UTF-8')" if dialect == "spark" else f"from_utf8(from_hex('{hx}'))"
    if "\\" in value or any(ord(ch) < 32 for ch in value):
        raise ValueError("Use an explicit engine dialect for nonportable string literals")
    return "'" + value.replace("'", "''") + "'"


def build_query(scope, side="left", dialect=None, *, extra_fields=()):
    """Return a bounded SELECT for one side, or None when no partition is supplied."""
    scope = _object(scope, "scope")
    if side not in SIDES:
        raise ValueError("Side must be left or right")
    if not parse_partition(scope.get("partition")):
        return None
    if _observation(scope) == "aggregate":
        raise ValueError("Supply the explicit SQL for an aggregate observation")
    base = _location(scope)
    loc = _side_location(scope, base, side)
    mode, samples = _selection(scope.get("selection"), len(loc["keys"]))
    engines = _text_sides(scope.get("engines", {}), "engines")
    family = _dialect(_text(dialect or engines.get(side, "ANSI"), "dialect"))

    def name(value):
        mark = "`" if family == "spark" else '"'
        return mark + value + mark

    def predicate(column, value):
        return (
            f"{name(column)} IS NULL"
            if value is None
            else f"{name(column)} = {_sql_literal(value, family)}"
        )

    table = ".".join(name(part) for part in loc["table"].split("."))
    extra = _columns(extra_fields, "extra fields", allow_empty=True)
    project = ", ".join(name(field) for field in dict.fromkeys((*loc["keys"], loc["field"], *extra)))
    conditions = [predicate(c, v) for c, v in _filters(loc["partition"], loc["row_scope"]).items()]
    if mode == "keys":
        clauses = [
            "(" + " AND ".join(predicate(c, v) for c, v in zip(loc["keys"], samples[key])) + ")"
            for key in sorted(samples)
        ]
        conditions.append("(" + " OR ".join(clauses) + ")")
    return f"SELECT {project}\nFROM {table}\nWHERE " + "\n  AND ".join(conditions)


def _receipt(raw, expected, expected_env, engine, selection, statement_hash, *, observation):
    raw = _object(raw, "receipt")
    environment = _text(raw.get("environment"), "receipt environment")
    if environment != expected_env:
        raise ValueError("Receipt environment differs from its declared position")
    if _observation(raw) != observation:
        raise ValueError("Receipt observation differs from the declared observation")
    status = raw.get("status")
    query = raw.get("query_id")
    request = raw.get("request_id")
    if status == "not_run":
        if query is not None or request is not None:
            raise ValueError("An unrun receipt cannot have execution IDs")
        return {
            "environment": environment,
            "status": status,
            "observation": observation,
            "reason": _text(raw.get("reason"), "unrun receipt reason"),
            "query_id": None,
            "request_id": None,
        }
    if status not in ("success", "empty_partition", "denied", "failed"):
        raise ValueError("Unknown receipt status")
    actual_engine = _text(raw.get("engine"), "receipt engine")
    if engine and actual_engine != engine:
        raise ValueError("Receipt engine differs from the exact engine constraint")
    location = _location(raw, observation=observation)
    if _typed(location) != _typed({k: v for k, v in expected.items() if k != "source"}):
        raise ValueError(
            "Receipt table, field, grain, partition or row scope differs from the declared physical scope"
        )
    mode, samples = _selection(raw.get("selection"), len(expected["keys"]))
    if mode != selection[0] or samples.keys() != selection[1].keys():
        raise ValueError("Receipt sample selection differs from the frozen selection")
    received_hash = raw.get("sql_sha256")
    if received_hash is not None and (
        not isinstance(received_hash, str) or not SHA_RE.fullmatch(received_hash)
    ):
        raise ValueError("Receipt SHA-256 must be a lowercase hex digest")
    if statement_hash and received_hash != statement_hash:
        raise ValueError("Receipt statement SHA-256 differs from the expected executed statement")

    if query is not None:
        _text(query, "query_id")
    if request is not None:
        _text(request, "request_id")
    if not query and (status in ("success", "empty_partition") or not request):
        raise ValueError("A receipt requires a query ID or a pre-submission request ID")
    if status in ("success", "empty_partition") and raw.get("complete") is not True:
        raise ValueError("A successful receipt must explicitly confirm complete=true")
    if status == "empty_partition" and not (
        type(raw.get("partition_row_count")) is int
        and raw["partition_row_count"] == 0
        and raw.get("rows", []) == []
    ):
        raise ValueError("An empty partition receipt must prove zero physical rows")
    if status == "success" and not isinstance(raw.get("rows"), list):
        raise ValueError("A successful receipt must include its row list")
    result = {
        "environment": environment,
        "engine": actual_engine,
        "query_id": query,
        "request_id": request,
        "status": status,
        "observation": observation,
        **expected,
    }
    if received_hash is not None:
        result["sql_sha256"] = received_hash
    return result


def _blocker(raw, receipt):
    error = raw.get("error")
    if not isinstance(error, Mapping) or error.get("code") != "PERMISSION_DENIED":
        return None
    denial = error.get("denial")
    if not isinstance(denial, Mapping) or denial.get("table") != receipt["table"]:
        return None
    if not isinstance(error.get("message"), str) or not error["message"].strip():
        return None
    if "partition" in denial and _typed(parse_partition(denial["partition"])) != _typed(
        receipt["partition"]
    ):
        return None
    scope = denial.get("scope")
    fields = denial.get("fields", [])
    requested = _filters(receipt["partition"], receipt["row_scope"])
    row_scope = parse_partition(denial.get("row_scope", receipt["row_scope"] if scope != "row" else {}))
    if any(k not in requested or _typed(v) != _typed(requested[k]) for k, v in row_scope.items()):
        return None
    if scope != "row" and _typed(row_scope) != _typed(receipt["row_scope"]):
        return None
    if scope == "column":
        if (
            not isinstance(fields, (tuple, list))
            or not fields
            or not all(isinstance(k, str) for k in fields)
        ):
            return None
        allowed = set(receipt["keys"]) | {receipt["field"]} | set(requested)
        if len(set(fields)) != len(fields) or not set(fields) <= allowed:
            return None
    elif scope not in ("table", "row") or fields != [] or scope == "row" and not row_scope:
        return None
    return {
        "environment": receipt["environment"],
        "table": receipt["table"],
        "scope": scope,
        "partition": receipt["partition"],
        "row_scope": row_scope,
        "fields": list(fields),
        "query_id": receipt["query_id"],
        "request_id": receipt["request_id"],
        "message": error["message"],
    }


def _counters(rows, spec, selection):
    columns = set(spec["keys"]) | {spec["field"]}
    output = defaultdict(Counter)
    for row in rows:
        row = _object(row, "row")
        if set(row) != columns:
            raise ValueError("Readback row columns differ from the physical query projection")
        key = tuple(_typed(row[column]) for column in spec["keys"])
        if selection[0] == "keys" and key not in selection[1]:
            raise ValueError("Readback contains a key outside the frozen selection")
        output[key][_typed(row[spec["field"]])] += 1
    return output


def _difference(key, left, right):
    if left == right:
        return None
    return {
        "key": _key_view(key),
        "kind": "left_only" if not right else "right_only" if not left else "value_multiset",
        "left_count": sum(left.values()),
        "right_count": sum(right.values()),
        "values": [
            {"value": _view(value), "left_count": left[value], "right_count": right[value]}
            for value in sorted(left.keys() | right.keys())
            if left[value] != right[value]
        ],
    }


def _aggregate_value(rows, field):
    if len(rows) != 1:
        raise ValueError("An aggregate receipt must contain one result row")
    row = _object(rows[0], "aggregate row")
    if set(row) != {field}:
        raise ValueError("An aggregate row must contain only its declared field")
    return _typed(row[field])


def compare(pair, scope):
    """Compare record or aggregate receipts and retain refusals and unrun sides."""
    out = {
        "status": "invalid",
        "scope": None,
        "left": None,
        "right": None,
        "summary": {},
        "differences": [],
        "blockers": [],
        "failures": [],
    }
    try:
        pair = _object(pair, "pair")
        scope = _object(scope, "scope")
        if set(pair) != set(SIDES):
            raise ValueError("Pair must contain exactly left and right receipts")
        observation = _observation(scope)
        base = _location(scope, observation=observation)
        selection = _selection(scope.get("selection"), len(base["keys"]))
        out["scope"] = {
            **base,
            "observation": observation,
            "selection": selection[0],
            "requested_keys": len(selection[1]),
        }
        env = _text_sides(scope.get("environments"), "environments", required=True)
        if env["left"] == env["right"]:
            raise ValueError("The two receipt environments must differ")
        engines = _text_sides(scope.get("engines", {}), "engines")
        hashes = _text_sides(scope.get("query_hashes", {}), "query hashes")
        if not all(SHA_RE.fullmatch(v) for v in hashes.values()):
            raise ValueError("Query hashes must be lowercase SHA-256 hex digests")
        for side in SIDES:
            physical = _side_location(scope, base, side, observation=observation)
            out[side] = _receipt(
                pair[side],
                physical,
                env[side],
                engines.get(side),
                selection,
                hashes.get(side),
                observation=observation,
            )
        if out["left"]["query_id"] and out["left"]["query_id"] == out["right"]["query_id"]:
            raise ValueError("The pair reused a query ID")
        if out["left"]["request_id"] and out["left"]["request_id"] == out["right"]["request_id"]:
            raise ValueError("The pair reused a request ID")

        for side in SIDES:
            status = out[side]["status"]
            if status not in ("denied", "failed"):
                continue
            try:
                blocker = _blocker(pair[side], out[side]) if status == "denied" else None
            except ValueError:
                blocker = None
            if blocker is not None:
                out["blockers"].append(dict(blocker, side=side))
            else:
                error = pair[side].get("error")
                error = error if isinstance(error, Mapping) else {}
                out["failures"].append(
                    {
                        "side": side,
                        "code": str(error.get("code", "UNKNOWN")),
                        "message": str(error.get("message", "")),
                        "reason": "unverified_denial" if status == "denied" else "query_failed",
                    }
                )
        if out["blockers"] or out["failures"]:
            out["status"] = "blocked" if out["blockers"] else "failed"
            return out
        if any(out[s]["status"] == "not_run" for s in SIDES):
            out["status"] = "not_run"
            return out
        if observation == "aggregate":
            left, right = [_aggregate_value(pair[s].get("rows", []), out[s]["field"]) for s in SIDES]
            out["status"] = "aggregate_equal" if left == right else "aggregate_different"
            return out

        left, right = [_counters(pair[s].get("rows", []), out[s], selection) for s in SIDES]
        keys = left.keys() | right.keys()
        missing = selection[1].keys() - keys
        diffs = []
        empty = Counter()
        for key in sorted(keys):
            diff = _difference(key, left.get(key, empty), right.get(key, empty))
            if diff is not None:
                diffs.append(diff)
        out["differences"] = diffs
        out["summary"] = {
            "selection": selection[0],
            "left_rows": sum(sum(v.values()) for v in left.values()),
            "right_rows": sum(sum(v.values()) for v in right.values()),
            "left_keys": len(left),
            "right_keys": len(right),
            "matched_keys": len(left.keys() & right.keys()),
            "left_only_keys": len(left.keys() - right.keys()),
            "right_only_keys": len(right.keys() - left.keys()),
            "different_keys": len(diffs),
            "unobserved_requested_keys": [_key_view(k) for k in sorted(missing)],
        }
        if missing:
            out["reason"] = "sample_key_unobserved"
        elif diffs:
            out["status"] = "different"
        elif not keys:
            out["status"] = "empty_partition"
        else:
            out["status"] = "equal"
    except (ValueError, RecursionError) as exc:
        out["reason"] = str(exc)
    return out
