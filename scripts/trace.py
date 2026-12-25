# /// script
# requires-python = ">=3.9"
# dependencies = ["sqlglot==30.38.0"]
# ///
"""Local, incremental field lineage and comparison ledger."""

import argparse
import csv
from collections import defaultdict
from datetime import datetime
from functools import lru_cache
import hmac
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import trace_ledger

from boundary import equal_input_cut, input_version

from evidence import build_query, compare, parse_partition

SIDES = ("left", "right")


def plain(obj):
    return json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(",", ":"), sort_keys=True)


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def load(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def require(value, message):
    if not value:
        raise ValueError(message)


def connect(path):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not path.exists():
        os.close(os.open(path, os.O_CREAT | os.O_WRONLY, 0o600))
    db = sqlite3.connect(path, timeout=30)
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript(trace_ledger.SCHEMA + """
      CREATE TABLE IF NOT EXISTS producers (id TEXT PRIMARY KEY, metadata TEXT NOT NULL, sql TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS local_config (key TEXT PRIMARY KEY, value BLOB NOT NULL);
      INSERT OR IGNORE INTO local_config VALUES ('export_key',randomblob(32));
      CREATE TABLE IF NOT EXISTS report_cache (field_id TEXT PRIMARY KEY, revision INTEGER, version TEXT, report TEXT);
      CREATE TABLE IF NOT EXISTS ast_cache (id TEXT, field TEXT, parser TEXT, result TEXT NOT NULL, PRIMARY KEY(id,field,parser));
      CREATE TABLE IF NOT EXISTS fields (id TEXT PRIMARY KEY, contract TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS steps (revision INTEGER PRIMARY KEY, field_id TEXT NOT NULL REFERENCES fields(id),
        node TEXT NOT NULL, payload TEXT NOT NULL, UNIQUE(field_id,node,payload));
    """)
    return db


def cache(db, meta, sql):
    meta = dict(meta)
    for key in ("environment", "engine", "instance", "table", "dialect", "source", "output_version"):
        require(
            isinstance(meta.get(key), str) and meta[key].strip(), "Missing as-run cache identity: " + key
        )
    require(meta.get("status") == "succeeded", "A successful writing instance is required")
    require(
        meta.get("sql_sha256", digest(sql)) == digest(sql),
        "Cached SQL differs from the recorded SQL digest",
    )
    require(meta.get("kind") == "as_run", "Only actual instance SQL belongs in the producer cache")
    meta["partition"] = parse_partition(meta.get("partition"))
    require(meta["partition"] and sql.strip(), "Cache needs an exact partition and SQL")
    key = digest(plain([meta[k] for k in ("environment", "engine", "instance", "table", "partition")]))
    values = (plain(meta), sql)
    existing = db.execute("SELECT metadata, sql FROM producers WHERE id=?", (key,)).fetchone()
    require(existing is None or existing == values, "SQL or provenance changed for this as-run identity")
    db.execute("INSERT OR IGNORE INTO producers VALUES(?,?,?)", (key, *values))
    if not existing:
        trace_ledger.producer_edges(db,key,meta,sql)
    return key


def producer(db, identifier):
    row = db.execute("SELECT metadata,sql FROM producers WHERE id=?", (identifier,)).fetchone()
    require(row, "Missing cached producer " + str(identifier))
    return json.loads(row[0]), row[1]


def ast(sql, meta, field):
    from production import lineage
    from sqlglot.errors import SqlglotError

    try:
        return lineage(sql, meta, field)
    except SqlglotError as exc:
        raise ValueError("SQL lineage unresolved: " + str(exc)) from exc


def cached_lineage(db, identifier, meta, sql, field):
    # Invalidate derived data when the resolver changes; the immutable producer stays cached.
    version = resolver_version()
    row = db.execute(
        "SELECT result FROM ast_cache WHERE id=? AND field=? AND parser=?", (identifier, field, version)
    ).fetchone()
    if row:
        return json.loads(row[0])
    result = ast(sql, meta, field)
    db.execute(
        "INSERT OR IGNORE INTO ast_cache VALUES(?,?,?,?)", (identifier, field, version, plain(result))
    )
    return result


@lru_cache(maxsize=1)
def resolver_version():
    import sqlglot

    return (
        sqlglot.__version__
        + "-"
        + hashlib.sha256(Path(__file__).with_name("production.py").read_bytes()).hexdigest()
    )


def canonical_partition_value(value):
    if isinstance(value, str):
        try:
            fmt = "%Y-%m-%d" if len(value) == 10 else "%Y%m%d" if len(value) == 8 else None
            if fmt:
                return ("date", datetime.strptime(value, fmt).date().isoformat())
        except ValueError:
            pass
    return ("literal", plain(value))


def bounded_queries(scope):
    logical = parse_partition(scope.get("partition"))
    if not logical:
        return dict.fromkeys(SIDES)
    for physical in scope.get("physical", {}).values():
        for name in ("partition", "row_scope"):
            if name not in physical:
                continue
            source = parse_partition(scope.get(name))
            actual = parse_partition(physical[name])
            mapping = physical.get(name + "_keys")
            if mapping is None:
                mapping = (
                    dict(zip(source, actual)) if len(source) == len(actual) == 1 else {k: k for k in source}
                )
            require(
                set(mapping) == set(source)
                and set(mapping.values()) == set(actual)
                and len(source) == len(actual)
                and all(
                    canonical_partition_value(source[k]) == canonical_partition_value(actual[v])
                    for k, v in mapping.items()
                ),
                "Physical mapping changes the authorized " + name,
            )
    if scope.get("observation") == "aggregate":
        return dict.fromkeys(SIDES)
    return {side: build_query(scope, side) for side in SIDES}


def branch(scope):
    # A retry can change the query and receipt, but not the population or grain of a branch.
    fields = (
        "table",
        "field",
        "keys",
        "selection",
        "row_scope",
        "physical",
        "partition",
        "environments",
        "engines",
        "observation",
    )
    contents = {key: scope.get(key) for key in fields}
    contents["observation"] = scope.get("observation", "records")
    for k in ("partition", "row_scope"):
        contents[k] = parse_partition(contents[k])
    if contents["selection"] and contents["selection"].get("mode") == "keys":
        contents["selection"] = {"mode": "keys", "keys": sorted(contents["selection"]["keys"], key=plain)}
    return digest(plain(contents))


def latest_steps(db, row):
    latest = {}
    for rev, raw in db.execute(
        "SELECT revision,payload FROM steps WHERE field_id=? ORDER BY revision", (row,)
    ):
        step = json.loads(raw)
        latest[branch(step["scope"])] = (rev, step)
    return latest


def save(db, packet, *, with_report=False):
    field = packet["field"]
    require(isinstance(field["id"], (str, int)) and str(field["id"]).strip(), "Original row ID is required")
    for key in ("table", "column", "source"):
        require(isinstance(field.get(key), str) and field[key].strip(), "Missing original " + key)
    require("partition" in field, "Supply original partition, including an explicit blank")
    require(
        set(field["environments"]) == set(SIDES) and len(set(field["environments"].values())) == 2,
        "Name both distinct environments",
    )
    original = parse_partition(field["partition"])
    row = str(field["id"])
    stored = db.execute("SELECT contract FROM fields WHERE id=?", (row,)).fetchone()
    require(
        stored is None or stored[0] == plain(field), "Field contract changed; use a distinct revision ID"
    )
    db.execute("INSERT OR IGNORE INTO fields VALUES(?,?)", (row, plain(field)))
    for step in packet.get("steps", []):
        scope = step["scope"]
        require(
            original and plain(parse_partition(scope["partition"])) == plain(original),
            "Step leaves the frozen partition",
        )
        require(scope["environments"] == field["environments"], "Step changes an environment")
        require(
            all(isinstance(v, str) and (v.upper() == "AUTO" or str(scope.get("engines", {}).get(k, "")).upper() == v.upper())
                for k, v in field.get("engines", {}).items()),
            "Step changes the required engine",
        )
        bounded_queries(scope)
        node = scope["table"] + "." + scope["field"]
        require(
            step.get("pair") is not None or step.get("producers") or step.get("block"),
            "Supply a receipt, producer or specific blocker",
        )
        if step.get("pair") is not None:
            outcome = compare(step["pair"], scope)
            # Invalid readbacks remain visible but never displace a valid result accidentally.
            require(
                outcome["status"] != "invalid",
                "Invalid readback for " + node + ": " + str(outcome.get("reason")),
            )
        for side, ident in step.get("producers", {}).items():
            meta, _ = producer(db, ident)
            physical = scope.get("physical", {}).get(side, {})
            require(
                side in SIDES
                and meta["table"] == physical.get("table", scope["table"])
                and meta["environment"] == scope["environments"][side]
                and meta["partition"] == parse_partition(physical.get("partition", original)),
                "Producer does not bind to the field, environment and partition",
            )
        if step.get("block"):
            require(
                all(
                    isinstance(step["block"].get(k), str) and step["block"][k].strip()
                    for k in ("kind", "detail", "resume")
                ),
                "A blocker needs kind, detail and a recovery action",
            )
            require(
                step["block"]["kind"] != "permission", "Use an actual denied pair for permission handoff"
            )
        key = branch(scope)
        latest = latest_steps(db, row).get(key)
        if latest and latest[1] == step:
            continue
        if latest:
            require(
                packet.get("replaces", {}).get(key) == latest[0],
                "Stale or concurrent update; supply replaces[" + key + "]=" + str(latest[0]),
            )
        db.execute("INSERT INTO steps(field_id,node,payload) VALUES(?,?,?)", (row, key, plain(step)))
    if with_report or not stored or packet.get("steps") or not db.execute(
            "SELECT 1 FROM trace_views WHERE source='账本' AND row_id=?", (row,)).fetchone():
        report=describe(db,row)
        trace_ledger.publish_report(db,row,report)
        if with_report:
            return report
    return row


def unique_same_keys(comparison):
    s = comparison.get("summary", {})
    return bool(s.get("matched_keys") and s["left_rows"] == s["right_rows"] == s["matched_keys"])


def matches_null_proof(pair, scope, profiles):
    for side in SIDES:
        col = scope.get("physical", {}).get(side, {}).get("field", scope["field"])
        if any(
            (row[col] is None) != (profiles[side]["null_class"] == "null") for row in pair[side]["rows"]
        ):
            return False
    return True


def projection_binding(db, statement, receipt):
    """Bind the logical plan to a verified split of a real, potentially wider statement."""
    secret = db.execute("SELECT value FROM local_config WHERE key='export_key'").fetchone()[0]
    contents = {k: v for k, v in receipt.items() if k != "projection_binding"}
    return hmac.new(secret, plain([statement, contents]).encode(), "sha256").hexdigest()


def query_matches(db, statement, receipt):
    if not statement:
        return False
    if receipt.get("projection_binding"):
        return hmac.compare_digest(projection_binding(db, statement, receipt), receipt["projection_binding"])
    return receipt.get("sql_sha256") == digest(statement)


def describe(db, ident):
    field = json.loads(db.execute("SELECT contract FROM fields WHERE id=?", (ident,)).fetchone()[0])
    target = field["table"] + "." + field["column"]
    nodes = {}
    by_name = defaultdict(list)
    for key, (revision, step) in latest_steps(db, ident).items():
        name = step["scope"]["table"] + "." + step["scope"]["field"]
        by_name[name].append(key)
        scope = step["scope"]
        result = compare(step["pair"], scope) if "pair" in step else {"status": "no_readback"}
        profiles, key_profiles, instances, provenance, problems = {}, {}, {}, {}, []
        for side, reference in step.get("producers", {}).items():
            meta, sql = producer(db, reference)
            instances[side] = {
                "instance": meta["instance"],
                "source": meta["source"],
                "cache_id": reference,
                "sql_sha256": digest(sql),
                "output_version": meta["output_version"],
            }
            provenance[side] = meta
            try:
                profiles[side] = cached_lineage(
                    db,
                    reference,
                    meta,
                    sql,
                    scope.get("physical", {}).get(side, {}).get("field", scope["field"]),
                )
                if result.get("status") == "different":
                    key_profiles[side] = {
                        key_field: cached_lineage(db, reference, meta, sql, key_field)
                        for key_field in scope.get("physical", {}).get(side, {}).get("keys", scope["keys"])
                    }
            except ValueError as exc:
                problems.append(side + ": " + str(exc))
        pair = step.get("pair", {})
        statements = bounded_queries(scope)
        query_bound = all(query_matches(db, statements[side], pair.get(side, {})) for side in SIDES)
        version_bound = (
            set(profiles) == set(SIDES)
            and query_bound
            and all(
                pair.get(side, {}).get("snapshot") == provenance[side]["output_version"] for side in SIDES
            )
        )
        rule = None
        if (
            result["status"] == "different"
            and version_bound
            and unique_same_keys(result)
            and {p["null_class"] for p in profiles.values()} == {"null", "non_null"}
            and matches_null_proof(step["pair"], scope, profiles)
        ):
            rule = "producer_null_guarantee"
        versions = field.get("output_versions", {})
        inherited = (
            name == target
            and not pair
            and set(profiles) == set(SIDES)
            and all(versions.get(side) == provenance[side]["output_version"] for side in SIDES)
        )
        visibility = (
            field.get("visibility", {})
            if inherited
            else {side: pair.get(side, {}).get("visibility", {}) for side in SIDES}
        )
        covers_partition = (
            scope["selection"]["mode"] == "all"
            and not scope.get("row_scope")
            and not any(x.get("row_scope") for x in scope.get("physical", {}).values())
            and all(
                isinstance(visibility.get(side), dict)
                and visibility[side].get("extent") == "partition"
                and isinstance(visibility[side].get("source"), str)
                and visibility[side]["source"].strip()
                for side in SIDES
            )
        )
        nodes[key] = {
            "original_delivery_bound": inherited,
            "covers_partition": bool(covers_partition),
            "visibility": visibility,
            "branch_id": key,
            "node": name,
            "revision": revision,
            "scope": scope,
            "comparison": result,
            "production": instances,
            "lineage": profiles,
            "key_lineage": key_profiles,
            "lineage_errors": problems,
            "block": step.get("block"),
            "local_proof": rule,
            "as_run": version_bound,
            "query_bound": query_bound,
            "_step": step,
            "_meta": provenance,
        }

    # Follow actual field edges. A sibling observation alone cannot certify the delivery field.
    reached = set()
    pending = {}

    def collect(key):
        if key in reached:
            return
        reached.add(key)
        n = nodes[key]
        profiles = list(n["lineage"].items())
        profiles.extend(
            (side, profile) for side, keys in n["key_lineage"].items() for profile in keys.values()
        )
        for side, profile in profiles:
            for edge in profile["inputs"]:
                label = edge["table"] + "." + edge["field"]
                # "*" represents source row membership, which requires matched keys and multiplicity.
                options = by_name.get(label, [])
                scans = [scan for scan in profile.get("input_reads", []) if scan["table"] == edge["table"]]
                bounds = sorted({scan["status"] for scan in scans})
                if not options:
                    dep_key = (key, label, side)
                    pending[dep_key] = {
                        "from": n["node"],
                        "branch_id": key,
                        "producer_scan_scope": bounds,
                        "environment": n["scope"]["environments"][side],
                        **edge,
                    }
                for other in options:
                    collect(other)

    for key in by_name.get(target, []):
        collect(key)

    def single_parent(n, role, delivered=False):
        labels = [n["lineage"][s].get(role) for s in SIDES]
        if not labels[0] or labels[0] != labels[1]:
            return None
        matches = [key for key in by_name[labels[0]] if aligned_inputs(n, nodes[key], delivered)]
        return matches[0] if len(matches) == 1 else None

    def origin(key, seen):
        if key in seen:
            return None
        n = nodes[key]
        if n["original_delivery_bound"] and not n["block"]:
            parent_key = single_parent(n, "identity", delivered=True)
            if parent_key:
                previous = origin(parent_key, seen | {key})
                return (previous[0], [key, *previous[1]]) if previous else None
            return None
        if n["block"] or not n["as_run"] or n["comparison"]["status"] != "different":
            return None
        if n["local_proof"]:
            return n["node"], [key, *n.get("input_witnesses", [])]

        witnesses = equal_input_cut(n, nodes)
        if witnesses and all(nodes[k]["covers_partition"] for k in witnesses):
            n["local_proof"] = "all_as_run_inputs_equal"
            n["input_witnesses"] = witnesses
            return n["node"], [key, *witnesses]
        if not unique_same_keys(n["comparison"]):
            return None
        p = single_parent(n, "projection_input")
        if p and nodes[p]["comparison"]["status"] == "equal":
            n["local_proof"] = "identical_versioned_input"
            n["input_witnesses"] = [p]
            return n["node"], [key, p]
        p = single_parent(n, "identity")
        if p and n["comparison"].get("differences") == nodes[p]["comparison"].get("differences"):
            previous = origin(p, seen | {key})
            return (previous[0], [key, *previous[1]]) if previous else None
        return None

    findings = []
    for key in by_name.get(target, []):
        proof = origin(key, set())
        if proof:
            first, path = proof
            full = all(nodes[k]["covers_partition"] for k in path)
            findings.append(
                {
                    "first": first,
                    "extent": "partition" if full else "selection",
                    "branch_id": key,
                    "evidence_branches": path,
                }
            )
    all_origins = {f["first"] for f in findings}
    full = any(f["extent"] == "partition" for f in findings)
    first = next(iter(all_origins)) if len(all_origins) == 1 else None
    upstream = {
        nodes[key]["node"]
        for key in reached
        if nodes[key]["comparison"]["status"] == "different" and nodes[key]["node"] != target
    }
    for key in reached:
        if nodes[key]["node"] != target:
            origin(key, set())
    for n in nodes.values():
        reached.update(n.get("input_witnesses", []))
    gaps = []
    for key, n in nodes.items():
        n["linked_from_target"] = key in reached
        for side, profile in n["lineage"].items():
            for item in profile.get("range_blockers", []):
                gaps.append({"from": n["node"], "environment": n["scope"]["environments"][side], **item})
        del n["_step"], n["_meta"]
    return {
        "row": field["id"],
        "target": target,
        "partition": field["partition"],
        "source": field["source"],
        "state": (
            "no_partition"
            if not parse_partition(field["partition"])
            else "confirmed_partition"
            if first and full
            else "confirmed_selection"
            if first
            else "upstream_observed"
            if upstream
            else "unresolved"
        ),
        "first": first,
        "findings": findings,
        "upstream_differences": sorted(upstream),
        "next_inputs": [x for x in pending.values() if not nodes[x["branch_id"]]["local_proof"]],
        "range_blockers": gaps,
        "steps": list(nodes.values()),
    }


def aligned_inputs(child, parent, delivered=False):
    a, b = child["scope"], parent["scope"]
    if not parent["query_bound"] or a.get("physical") or b.get("physical"):
        return False
    if any(
        a.get(k) != b.get(k)
        for k in ("keys", "selection", "row_scope", "environments", "partition", "physical")
    ):
        return False
    if (
        not unique_same_keys(parent["comparison"])
        or not delivered
        and not unique_same_keys(child["comparison"])
    ):
        return False
    for side in SIDES:
        profile = child["lineage"][side]
        if parent["comparison"]["status"] not in ("equal", "different"):
            return False
        if profile.get("identity_keys") is None or any(
            profile["identity_keys"].get(k) != k for k in a["keys"]
        ):
            return False
        tab = b["table"]
        expected = input_version(child["_meta"][side], tab, parse_partition(b["partition"]))
        parent_rows = parent["_step"]["pair"][side]["rows"]
        keys = lambda rows: {plain([r[k] for k in a["keys"]]) for r in rows}
        if not expected or parent["_step"]["pair"][side].get("snapshot") != expected:
            return False
        if not delivered and keys(child["_step"]["pair"][side]["rows"]) != keys(parent_rows):
            return False
    return True


def atomic(path, content):
    with tempfile.NamedTemporaryFile("w", dir=path.parent, encoding="utf-8", delete=False) as f:
        tmp = Path(f.name)
        try:
            f.write(content)
            f.close()
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


@lru_cache(maxsize=1)
def reporter_version():
    modules = ["trace.py", "evidence.py", "production.py", "boundary.py"]
    code = b"".join(Path(__file__).with_name(name).read_bytes() for name in modules)
    return digest(resolver_version() + hashlib.sha256(code).hexdigest())


def published_field(db, ident, revision, export_key):
    version = reporter_version()
    stored = db.execute(
        "SELECT report FROM report_cache WHERE field_id=? AND revision=? AND version=?",
        (ident, revision, version),
    ).fetchone()
    if stored:
        return json.loads(stored[0])

    def protect(value):
        return hmac.new(export_key, plain(value).encode(), "sha256").hexdigest()

    result = describe(db, ident)
    for step in result["steps"]:
        comparison = step["comparison"]
        selection = step["scope"].get("selection", {})
        if selection.get("mode") == "keys":
            step["scope"]["selection"] = {
                "mode": "keys",
                "count": len(selection["keys"]),
                "key_hmac": [protect(k) for k in selection["keys"][:3]],
            }
        if "differences" in comparison:
            comparison["differences"] = comparison["differences"][:3]
        for diff in comparison.get("differences", []):
            diff["key_hmac"] = protect(diff.pop("key"))
            for v in diff["values"]:
                original = v.pop("value")
                v.update(value_hmac=protect(original), sql_null=original.get("type") == "null")
    db.execute(
        "INSERT OR REPLACE INTO report_cache VALUES(?,?,?,?)", (ident, revision, version, plain(result))
    )
    return result


def export(db, out):
    out = Path(out)
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    export_key = db.execute("SELECT value FROM local_config WHERE key='export_key'").fetchone()[0]
    revisions = db.execute("""SELECT f.id,COALESCE(MAX(s.revision),0) FROM fields f LEFT JOIN steps s
                            ON f.id=s.field_id GROUP BY f.id ORDER BY f.id""")
    fields = [published_field(db, ident, rev, export_key) for ident, rev in revisions]
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "原行",
            "目标字段",
            "原分区",
            "核对状态",
            "首差层",
            "首差表",
            "首差字段",
            "已证实差异的上游",
            "已查步骤",
            "阻塞或待补",
        ]
    )
    levels = io.StringIO()
    lw = csv.writer(levels)
    lw.writerow(
        ["原行", "字段", "原分区", "本步", "左端回执", "右端回执", "作业实例", "已关联目标", "需跟进"]
    )
    missing = {}
    for r in fields:
        gaps = []
        for step in r["steps"]:
            c = step["comparison"]
            block = step["block"]
            reasons = ([block["detail"] + "；" + block["resume"]] if block else []) + step["lineage_errors"]
            if not step["linked_from_target"] and c["status"] in ("equal", "different"):
                reasons.append("待从目标字段的实际作业绑定到 " + step["node"])
            if c["status"] == "different" and not step["production"] and not step["block"]:
                reasons.append("待取得写入 " + step["node"] + " 的原生产实例")
            if (
                c["status"] == "different"
                and step["production"]
                and not step["as_run"]
                and not step["lineage_errors"]
            ):
                reasons.append("待绑定 " + step["node"] + " 的两端原版本与取数回执")
            for b in c.get("blockers", []):
                identity = {k: b.get(k) for k in ("environment", "scope", "table", "row_scope")}
                item = missing.setdefault(plain(identity), dict(**identity, fields=[], evidence=[]))
                item["fields"] = sorted(set(item["fields"]) | set(b["fields"]))
                ref = b.get("query_id") or b.get("request_id")
                link = {"row": r["row"], "fields": b["fields"], "partition": b["partition"], "receipt": ref}
                if link not in item["evidence"]:
                    item["evidence"].append(link)
                reasons.append(
                    b["environment"] + " " + b["table"] + " " + ",".join(b["fields"]) + " " + str(ref)
                )
            reasons += [str(f.get("message") or f.get("reason")) for f in c.get("failures", [])]
            reasons += [
                x["reason"] for x in (c.get("left"), c.get("right")) if x and x.get("status") == "not_run"
            ]
            reasons += [str(c["reason"])] if c.get("reason") else []
            gaps.extend(reasons)
            refs = [
                (c.get(side) or {}).get("query_id") or (c.get(side) or {}).get("request_id")
                for side in SIDES
            ]
            lw.writerow(
                [
                    r["row"],
                    step["node"],
                    plain(r["partition"]),
                    {
                        "equal": "逐键一致",
                        "different": "键、值或出现次数有差异",
                        "aggregate_equal": "汇总相同",
                        "aggregate_different": "汇总不同",
                        "blocked": "读取被拒",
                        "not_run": "一端尚未执行",
                        "failed": "查询失败",
                        "empty_partition": "原范围无记录",
                        "no_readback": "仅有作业或阻塞记录",
                    }.get(c["status"], c["status"]),
                    *refs,
                    ",".join(x["instance"] for x in step["production"].values()),
                    step["linked_from_target"],
                    " / ".join(reasons),
                ]
            )
        first_table, _, first_column = (r["first"] or "").rpartition(".")
        layer = next(
            (
                x.upper()
                for x in first_table.lower().replace(".", "_").split("_")
                if x in {"ods", "dwd", "dwm", "dws", "dim", "dm", "ads"}
            ),
            "",
        )
        state = {
            "no_partition": "缺原分区",
            "confirmed_partition": "已确认本分区首差",
            "confirmed_selection": "已确认所选样本首差",
            "upstream_observed": "已查到上游差异，首差待定",
            "unresolved": "首差待定",
        }[r["state"]]
        if r["state"] == "no_partition":
            gaps.append("待补原行的业务分区")
        gaps.extend(x["table"] + " 需要原分区以外的输入" for x in r["range_blockers"])
        writer.writerow(
            [
                r["row"],
                r["target"],
                plain(r["partition"]),
                state,
                layer,
                first_table,
                first_column,
                " | ".join(r["upstream_differences"]),
                len(r["steps"]),
                " / ".join(gaps),
            ]
        )
    for file, content in [
        ("steps.csv", levels.getvalue()),
        ("lineage.json", json.dumps(fields, ensure_ascii=False, indent=2)),
        ("permissions.json", json.dumps(list(missing.values()), ensure_ascii=False, indent=2)),
        ("fields.csv", buf.getvalue()),
    ]:
        atomic(out / file, content)
    return {"fields": len(fields), "permissions": len(missing), "output": str(out)}


def main():
    from dispatch import add_commands, run as run_dispatch

    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""Inputs: trace example auto | rows | dispatch | scope | metadata | sql | packet
  trace example auto > inputs.json
  trace example rows > rows.json
  trace example dispatch | trace dispatch - --fixture rows.json --work private/samples
  trace dispatch ready.json --dry-run
  trace preview result.json
  trace plan scope.json
  trace cache instance.json producer.sql --db private/trace.db
  trace cached db.table --db private/trace.db
  trace lineage CACHE_ID COLUMN --db private/trace.db
  trace record step.json --db private/trace.db --out progress/
  trace dispatch ready.json --work private/queries --onesql
  trace auto inputs.json --fixture rows.json --db private/trace.db --work private/replay
  trace inspect REVISION --db private/trace.db
  trace demo --db example/trace.db --out example/progress/""",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)
    add_commands(sub)
    p = sub.add_parser("archive",help="Index closed legacy batches in a separate private ledger")
    p.add_argument("--work",type=Path,required=True)
    p.add_argument("--batch")
    p = sub.add_parser("ledger",help="Commit migration records or recover after an interrupted publication")
    p.add_argument("--work",type=Path,required=True,help="Batch evidence directory")
    p = sub.add_parser("dashboard", help="View local queues, query timing and table lineage")
    p.add_argument("--work", type=Path, default=Path.cwd(), help="Work directory, batch or project root")
    p.add_argument("--db", type=Path, help="Optional read-only trace ledger")
    p.add_argument("--port", type=int, default=8765, help="Loopback port, 0 chooses an available port")
    p = sub.add_parser("preview", help="Count trace decisions and physical attempts from local auto/dispatch/resume JSON")
    p.add_argument("result", type=Path)
    p = sub.add_parser("plan", help="Generate a partition- and key-bound SELECT for each environment")
    p.add_argument("scope")
    p = sub.add_parser("cache", help="Cache one actual INSERT + instance metadata. Prints reusable ID")
    p.add_argument("metadata")
    p.add_argument("sql")
    p = sub.add_parser("lineage", help="Resolve a cached output column to physical inputs")
    p.add_argument("id")
    p.add_argument("field")
    p = sub.add_parser(
        "record", help="Merge evidence for one frozen row, then refresh field and step ledgers"
    )
    p.add_argument("packet")
    sub.add_parser("export", help="Rebuild CSV and JSON reports from committed evidence")
    p = sub.add_parser("example", help="Print synthetic, directly reusable CLI inputs")
    p.add_argument("shape", nargs="?", default="packet", choices=("packet", "scope", "metadata", "sql", "auto", "rows", "dispatch"))
    p = sub.add_parser("cached", help="Find cached producer IDs and instance references by physical table")
    p.add_argument("table")
    sub.add_parser(
        "demo", help="Record a synthetic actual producer pair and print the resulting first table"
    )
    for command in ("cache", "cached", "lineage", "record", "export", "demo"):
        sub.choices[command].add_argument(
            "--db", required=True, type=Path, help="Local SQLite evidence ledger"
        )
    for command in ("record", "export", "demo"):
        sub.choices[command].add_argument(
            "--out",
            required=True,
            type=Path,
            help="Directory for fields.csv, steps.csv, lineage.json and permissions.json",
        )
    p = sub.add_parser("inspect", help="Read a private raw step and sample values by revision")
    p.add_argument("revision", type=int)
    p.add_argument("--db", required=True, type=Path)
    sub.add_parser("selftest", help="Run the offline regression suite")
    args = parser.parse_args()
    try:
        if args.cmd == "dashboard":
            from dashboard import run_dashboard
            return run_dashboard(args)
        if args.cmd == "selftest":
            import unittest

            suite = unittest.defaultTestLoader.discover(str(Path(__file__).resolve().parents[1] / "tests"))
            if not unittest.TextTestRunner().run(suite).wasSuccessful():
                parser.exit(1)
            return
        if args.cmd=="archive":
            from trace_archive import archive
            result=archive(args.work,args.batch)
        elif args.cmd=="ledger":
            from migration_ledger import sync
            result=sync(args.work)
            if result.get("target_issues"):
                raise ValueError("目标查询与登记不一致，已隔离，请核对行号及范围 " +
                                 json.dumps(result["target_issues"],ensure_ascii=False))
        elif args.cmd in ("dispatch", "auto", "resume", "reconcile"):
            result = run_dispatch(args)
        elif args.cmd == "preview":
            from trace_decisions import preview
            result = preview(load(args.result))
        elif args.cmd == "plan":
            scope = load(args.scope)
            result = bounded_queries(scope)
        elif args.cmd == "example":
            from sample import packet, metadata, sql, automatic, fixture, dispatch_example

            if args.shape == "sql":
                print(sql("left"))
                return
            result = {
                "packet": packet,
                "scope": lambda: packet()["steps"][0]["scope"],
                "metadata": lambda: metadata("left"),
                "auto": automatic,
                "rows": fixture,
                "dispatch": dispatch_example,
            }[args.shape]()
        else:
            with connect(args.db) as db:
                db.execute("BEGIN IMMEDIATE")
                if args.cmd == "inspect":
                    raw = db.execute(
                        "SELECT payload FROM steps WHERE revision=?", (args.revision,)
                    ).fetchone()
                    require(raw, "Unknown step revision")
                    result = json.loads(raw[0])
                elif args.cmd == "cached":
                    result = [
                        {"id": ident, **json.loads(meta)}
                        for ident, meta in db.execute(
                            "SELECT id,metadata FROM producers WHERE json_extract(metadata,'$.table')=?",
                            (args.table,),
                        )
                    ]
                elif args.cmd == "cache":
                    result = {
                        "id": cache(db, load(args.metadata), Path(args.sql).read_text(encoding="utf-8"))
                    }
                elif args.cmd == "lineage":
                    meta, sql = producer(db, args.id)
                    result = cached_lineage(db, args.id, meta, sql, args.field)
                else:
                    if args.cmd == "record":
                        save(db, load(args.packet))
                    if args.cmd == "demo":
                        from sample import demo

                        demo(db, cache, save)
                    # Evidence survives interruption during publication. A new export can rebuild all views.
                    db.commit()
                    db.execute("BEGIN IMMEDIATE")
                    result = export(db, args.out)
            db.close()
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, ImportError, RuntimeError) as e:
        parser.exit(2, "trace: " + str(e) + "\n")


if __name__ == "__main__":
    main()
