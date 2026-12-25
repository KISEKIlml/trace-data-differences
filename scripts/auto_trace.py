"""Drive the existing trace ledger one verified, ready input at a time."""

from collections import defaultdict
from dataclasses import dataclass
import json
import re
import sqlite3

from sqlglot.errors import SqlglotError

from dispatch import summary
from evidence import SIDES, build_query, compare, parse_partition
from boundary import input_version
from rules import Unresolved, analyze, check, replay
from trace import (bounded_queries, branch, cache, connect, describe, digest, export, latest_steps,
                   plain, producer, projection_binding, require, save)
from trace_queue import Ready, versioned
from trace_sql import engine_option, route_read


def visible_partition(read):
    visibility = read.get("visibility", {})
    source = visibility.get("source")
    return visibility.get("extent") == "partition" and isinstance(source, str) and bool(source.strip())


def is_denial(message):
    if "PERMISSION_DENIED" not in message:
        return False
    return not re.search(r"no partition predicate|unknown field|sqlparseexception|sqlvalidatorexception", message, re.I)


def denial_scope(message, table, columns):
    """Export only explicitly identified table or column denials from the Hive gateway."""
    denied = re.findall(r"(?i)Db=(\w+)->Table=(\w+)(?:->Column=(\w+))?->action=select\b", message)
    denied = [(db + "." + name, column) for db, name, column in denied]
    if not denied or any(name != table for name, _ in denied):
        return None
    if all(not column for _, column in denied):
        return {"table": table, "scope": "table"}
    fields = {column for _, column in denied}
    if fields <= set(columns):
        return {"table": table, "scope": "column", "fields": sorted(fields)}
    return None


@dataclass
class Probe:
    scope: dict
    columns: list
    reads: dict
    requests: dict


@dataclass
class Observation:
    probe: Probe
    rows: dict
    nodes: list


class Explorer:
    def __init__(self, db, queue, config, field, args):
        self.db, self.queue, self.field = db, queue, field
        self.tables = config["tables"]
        self.reads = {}
        for read in config["reads"]:
            key = read["environment"], read["table"], plain(parse_partition(read["partition"]))
            require(key not in self.reads, "Ambiguous read authorization or snapshot")
            self.reads[key] = read
        self.retry = args.retry
        self.default_engine = engine_option(getattr(args, "engine", None))
        self.row = str(field["id"])
        self.trace_ref = digest(plain(field))
        self.receipts, self.visited, self.probed = {}, set(), {}
        self.history, self.rules, self.blocks, self.issues = [], [], [], []
        self.root_status = None

    def block(self, reason, scope, **details):
        self.blocks.append({"reason": reason, "scope": scope, **details})

    def issue(self, reason, scope, path):
        self.issues.append({"question": str(reason), "scope": scope, "path": list(path)})

    def writers(self, probe):
        bound = {}
        table = probe.scope["table"]
        for side, read in probe.reads.items():
            matches = []
            for ident, raw in self.db.execute(
                "SELECT id,metadata FROM producers WHERE json_extract(metadata,'$.table')=? "
                "AND json_extract(metadata,'$.environment')=?", (table, read["environment"]),
            ):
                meta = json.loads(raw)
                if (meta["partition"] == probe.scope["partition"] and meta["output_version"] == read.get("snapshot")
                        and (not read.get("producer_id") or read["producer_id"] == ident)):
                    matches.append(ident)
            check(len(matches) <= 1, "multiple writing instances match one output version")
            if matches:
                bound[side] = matches[0]
        return bound

    def plan(self, table, columns, partition, keys, selection, expected=None):
        columns = list(dict.fromkeys(columns))
        scope = dict(table=table, field=columns[0], keys=keys, selection=selection, partition=partition,
                     environments=self.field["environments"], engines={})
        spec = self.tables.get(table)
        if not spec or not keys or not set(keys + columns + list(partition)) <= set(spec.get("columns", {})):
            self.block("missing_schema_or_keys", scope)
            return None
        if set(spec["partition_keys"]) != set(partition):
            self.block("partition_metadata_mismatch", scope)
            return None
        reads, requests = {}, {}
        schema = {"partitionKeys": list(partition), "sampleKeys": keys, "allowAll": bool(spec.get("lightweight")),
                  "columns": [{"name": k, "type": t} for k, t in spec["columns"].items()]}
        for side in SIDES:
            env = scope["environments"][side]
            read = self.reads.get((env, table, plain(partition)))
            if not read:
                self.block("missing_read_binding", scope, environment=env)
                return None
            if not versioned(read.get("snapshot")) or not read.get("permission"):
                reason = "missing_version" if not versioned(read.get("snapshot")) else "missing_permission_scope"
                self.block(reason, scope, environment=env)
                return None
            if expected is not None:
                if not expected.get(side):
                    self.block("missing_version", scope, environment=env)
                    return None
                check(expected[side] == read["snapshot"], f"{env} read version conflicts with the writing instance")
            reads[side] = read
            required = engine_option(self.field.get("engines", {}).get(side))
            bound = engine_option(read.get("engine"))
            check(not (required and bound and required != bound), "read engine conflicts with the field constraint")
            selected = required or bound or self.default_engine
            spark_sql = build_query(scope, side, dialect="spark", extra_fields=columns[1:])
            context = [self.row, env, spark_sql, read.get("permission"), read.get("snapshot"), schema,
                       self.queue.generation]
            legacy_name = "trace-" + digest(plain(context))[:32]
            if not selected:
                if self.queue.registered(env, legacy_name):
                    selected = "SPARK"
                else:
                    selected, _ = route_read(spark_sql, schema, lightweight=spec.get("lightweight", False),
                                             long=spec.get("long", False))
            scope["engines"][side] = selected
            sql = build_query(scope, side, extra_fields=columns[1:])
            context[2] = sql
            original = legacy_name if selected == "SPARK" else "trace-" + digest(plain([*context, selected]))[:32]
            name = self.queue.attempt_name(env, original, self.retry)
            types = {k: spec["columns"][k] for k in (*keys, *columns)}
            requests[side] = Ready(name, env, sql, read.get("permission"), read.get("snapshot"),
                                   lightweight=bool(spec.get("lightweight")), schema=schema, output_types=types,
                                   engine=selected, long=bool(spec.get("long")), trace_ref=self.trace_ref,
                                   fresh=bool(self.field.get("fresh")) or name != original)
        bounded_queries(scope)
        return Probe(scope, columns, reads, requests)

    def contract(self, scope):
        if scope["partition"] == parse_partition(self.field["partition"]):
            return self.field
        # Historical inputs are separate frozen observations, never disguised as the delivery day.
        return dict(id=self.row + "/input/" + digest(plain([scope["table"], scope["field"], scope["partition"]]))[:20],
                    table=scope["table"], column=scope["field"], partition=scope["partition"],
                    source=self.field["source"], environments=scope["environments"], engines=scope["engines"])

    def record(self, step):
        contract = self.contract(step["scope"])
        ident, key = str(contract["id"]), branch(step["scope"])
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            old = latest_steps(self.db, ident).get(key)
            replaces = {}
            if old:
                previous = {k: v for k, v in old[1].items() if k != "prior_revision"}
                if previous == step or (previous.get("block", {}).get("kind") == "evidence_conflict"
                                        and {k: v for k, v in previous.items() if k != "block"} == step):
                    step = old[1]
            if old and old[1] != step:
                prior = old[1].get("pair", {})
                for side, r in step.get("pair", {}).items():
                    original = prior.get(side, {})
                    if original.get("status") == r.get("status") == "success" and original.get("snapshot") == r.get("snapshot"):
                        check(sorted(map(plain, original["rows"])) == sorted(map(plain, r["rows"])),
                              "different observations for the same immutable version")
                replaces[key] = old[0]
                step = dict(step, prior_revision=old[0])
            report = save(self.db, {"field": contract, "steps": [step], "replaces": replaces}, with_report=True)
        node = next(n for n in report["steps"] if n["branch_id"] == key)
        return node, report

    def observe(self, probe, results, path):
        scope, rows, receipts = probe.scope, {}, {}
        for side, req in probe.requests.items():
            receipt = results[req.env, req.name]
            self.receipts[req.env, req.name] = receipt
            receipts[side] = receipt
            if receipt["success"]:
                rows[side] = self.queue.rows(receipt)
        writers = {}
        if len(rows) == len(SIDES):
            try:
                writers = self.writers(probe)
            except Unresolved as exc:
                self.issue(exc, scope, path)
        nodes, absent = [], 0
        for column in probe.columns:
            current = dict(scope, field=column)
            queries = bounded_queries(current)
            pair = {}
            for side, req in probe.requests.items():
                receipt = receipts[side]
                if receipt["success"] is None:
                    pair[side] = {"environment": req.env, "status": "not_run", "reason": receipt.get("error") or "waiting for a slot"}
                    continue
                raw = {k: current[k] for k in ("table", "field", "partition", "keys", "selection")}
                raw.update(environment=req.env, engine=receipt["engine"], snapshot=req.snapshot, query_id=receipt["queryId"],
                           sql_sha256=receipt["physical_sql_sha256"], visibility=probe.reads[side].get("visibility", {}),
                           execution={k: receipt[k] for k in ("job", "execution", "mode", "branch", "sql_sha256", "source") if k in receipt})
                if receipt["success"]:
                    raw.update(status="success", complete=True,
                               rows=[{c: row[c] for c in (*current["keys"], column)} for row in rows[side]])
                    raw["projection_binding"] = projection_binding(self.db, queries[side], raw)
                else:
                    message = receipt.get("error", "query failed")
                    denied = is_denial(message)
                    raw.update(status="denied" if denied else "failed",
                               error={"message": message, "code": "PERMISSION_DENIED" if denied else "QUERY_FAILED"})
                    if denied:
                        bound = denial_scope(message, current["table"], [*current["keys"], column, *current["partition"]])
                        if bound:
                            raw["error"]["denial"] = bound
                    if not raw["query_id"]:
                        raw["request_id"] = f"{req.env}/attempt/{receipt['execution']}"
                pair[side] = raw
            outcome = compare(pair, current)
            event = dict(scope=current, path=list(path), status=outcome["status"], summary=outcome.get("summary"),
                         differences=outcome.get("differences", [])[:3],
                         query_ids={s: receipts[s].get("queryId") for s in SIDES},
                         receipts={s: {k: receipts[s][k] for k in ("engine", "execution", "job", "mode", "branch", "source", "error", "attempts") if k in receipts[s]} for s in SIDES},
                         snapshots={s: probe.reads[s].get("snapshot") for s in SIDES})
            self.history.append(event)
            if outcome["status"] == "invalid":
                if outcome.get("reason") == "sample_key_unobserved":
                    visible = all(visible_partition(r) for r in probe.reads.values())
                    if not path or not visible:
                        self.block("sample_key_unobserved", current, query_ids=event["query_ids"])
                        continue
                    # A complete, visible input can contribute zero rows to a window or join.
                    present = {plain([row[k] for k in current["keys"]]) for records in rows.values() for row in records}
                    event["status"] = "absent_inputs"
                    if not present:
                        absent += 1
                        continue
                    selected = [v for v in current["selection"]["keys"] if plain(v) in present]
                    current = dict(current, selection={"mode": "keys", "keys": selected})
                    for side, text in bounded_queries(current).items():
                        pair[side]["selection"] = current["selection"]
                        pair[side]["projection_binding"] = projection_binding(self.db, text, pair[side])
                    outcome = compare(pair, current)
                    event.update(status=outcome["status"], observed_keys=selected)
                if outcome["status"] == "invalid":
                    raise Unresolved(outcome["reason"])
            node, report = self.record({"scope": current, "pair": pair, "producers": writers})
            event.update(revision=node["revision"], production=node["production"], branch_id=node["branch_id"])
            event["expressions"] = {s: profile["expression"] for s, profile in node["lineage"].items()}
            if outcome["status"] in ("failed", "blocked", "not_run"):
                denied = any(r.get("status") == "denied" for r in pair.values())
                self.block("permission" if denied else "resume" if outcome["status"] == "not_run" else "execution_failed",
                           current, receipts=event["receipts"], query_ids=event["query_ids"])
                continue
            node["pending"] = [e for e in report["next_inputs"] if e["branch_id"] == node["branch_id"]]
            nodes.append(node)
        if len(nodes) + absent != len(probe.columns):
            return None
        return Observation(probe, rows, nodes)

    def read(self, probes, path):
        plans = {tuple(r.name for r in p.requests.values()): p for p in probes}
        pending = [p for key, p in plans.items() if key not in self.probed]
        if pending:
            results = yield [req for p in pending for req in p.requests.values()]
            for p in pending:
                key = tuple(r.name for r in p.requests.values())
                try:
                    self.probed[key] = self.observe(p, results, path)
                except (Unresolved, ValueError, KeyError, SqlglotError) as exc:
                    self.issue(exc, p.scope, path)
                    self.probed[key] = None
        return [self.probed[tuple(r.name for r in p.requests.values())] for p in probes]

    def dependencies(self, node, writers, rules):
        scope = node["scope"]
        left, right = rules["left"], rules["right"]
        check(left.partitions == right.partitions, "production inputs or windows differ across environments")
        required = defaultdict(set)
        for edge in node["pending"]:
            if edge["field"] != "*" and edge["field"] not in scope["partition"]:
                required[edge["table"]].add(edge["field"])
        probes = []
        for table, partitions in left.partitions.items():
            keys = self.tables.get(table, {}).get("keys")
            if scope["selection"]["mode"] == "keys":
                check(left.keys[table] == right.keys[table], "different sample key transformations")
                keys = left.keys[table]
            if not keys:
                self.block("missing_business_keys", scope, table=table)
                continue
            columns = sorted((left.columns[table] | right.columns[table] | required[table]) - set(keys)) or [keys[0]]
            for part in partitions:
                versions = {s: input_version(writers[s][0], table, part) for s in SIDES}
                try:
                    probe = self.plan(table, columns, part, keys, scope["selection"], versions)
                except Unresolved as exc:
                    self.issue(exc, dict(scope, table=table, partition=part), [node["node"]])
                    continue
                if probe:
                    probes.append(probe)
        return probes

    def walk(self, observation, path=()):
        for node in observation.nodes:
            if node["comparison"]["status"] != "different":
                continue
            scope, key = node["scope"], node["branch_id"]
            marker = (key, node["node"])
            if marker in path:
                self.issue("lineage cycle", scope, [p[1] for p in path])
                continue
            if key in self.visited:
                continue
            self.visited.add(key)
            route = [p[1] for p in path] + [node["node"]]
            try:
                if node["lineage_errors"]:
                    raise Unresolved("; ".join(node["lineage_errors"]))
                if not node["production"] and self.tables[scope["table"]].get("origin"):
                    self.rules.append({"node": node["node"], "rules": ["observed_source"],
                                       "source": self.tables[scope["table"]]["origin"], "path": route})
                    continue
                check(set(node["production"]) == set(SIDES), "missing as-run lineage for " + node["node"])
                check(node["as_run"], "observation is not bound to both producer versions")
                writers = {s: producer(self.db, node["production"][s]["cache_id"]) for s in SIDES}
                rules = {s: analyze(writers[s][1], writers[s][0], scope, node["lineage"][s], node["key_lineage"][s])
                         for s in SIDES}
                before = len(self.blocks) + len(self.issues)
                probes = self.dependencies(node, writers, rules)
                children = yield from self.read(probes, route)
                complete = all(children) and len(self.blocks) + len(self.issues) == before
                if complete:
                    evidence = {}
                    for side, rule in rules.items():
                        inputs = defaultdict(list)
                        for child in children:
                            sub = child.probe.scope
                            inputs[sub["table"]].extend({**r, **sub["partition"]} for r in child.rows[side])
                        evidence[side] = replay(rule, inputs, observation.rows[side], scope)
                    labels = sorted(set(rules["left"].labels + rules["right"].labels))
                    for kind, key_name in (("join_missing", "unmatched_left"), ("join_amplification", "extra_matches")):
                        if evidence["left"].get(key_name, 0) != evidence["right"].get(key_name, 0):
                            labels.append(kind)
                    if any(evidence[s].get("top_ties") for s in SIDES):
                        labels.append("ordering_tie")
                    self.rules.append({"node": node["node"], "path": route, "rules": labels,
                                       "evidence": evidence, "input_partitions": rules["left"].partitions})
                    current = describe(self.db, str(self.contract(scope)["id"]))
                    self.db.commit()
                    actual = next(n for n in current["steps"] if n["branch_id"] == key)
                    if actual.get("local_proof"):
                        self.rules[-1]["proof"] = actual["local_proof"]
                        continue
                for child in children:
                    if child:
                        yield from self.walk(child, (*path, marker))
            except (ValueError, TypeError, KeyError, SqlglotError, sqlite3.Error, OverflowError) as exc:
                self.issue(exc, scope, route)
                if "conflict" in str(exc) or "winner" in str(exc):
                    ident = str(self.contract(scope)["id"])
                    step = latest_steps(self.db, ident)[key][1]
                    self.record(dict(step, block={"kind": "evidence_conflict", "detail": str(exc),
                                                 "resume": "核对实际输入版本、生产 SQL 与回执"}))

    def run(self):
        f = self.field
        require(set(f["environments"]) == set(SIDES) and len(set(f["environments"].values())) == 2,
                "Two distinct environments are required")
        part = parse_partition(f["partition"])
        with self.db:
            save(self.db, {"field": f})
        if not part:
            self.block("missing_partition", f)
        elif f.get("physical") or f.get("row_scope"):
            self.issue("explicit physical or row mappings need the bounded record workflow", f, [])
        else:
            try:
                probe = self.plan(f["table"], [f["column"]], part, f.get("keys") or self.tables[f["table"]]["keys"],
                                  f["selection"], f.get("output_versions"))
                if probe:
                    root = (yield from self.read([probe], []))[0]
                    if root:
                        self.root_status = root.nodes[0]["comparison"]["status"]
                        yield from self.walk(root)
            except (Unresolved, ValueError, KeyError) as exc:
                self.issue(exc, f, [])
        report = describe(self.db, self.row)
        self.db.commit()
        if report["first"] and (self.blocks or self.issues):
            # A preliminary ledger proof may predate an input conflict discovered by replay.
            # Export the same boundary as auto, while retaining every original receipt.
            for key, (_, step) in latest_steps(self.db, self.row).items():
                if step["scope"]["table"] == f["table"] and step["scope"]["field"] == f["column"]:
                    reason = self.issues[0]["question"] if self.issues else self.blocks[0]["reason"]
                    _, report = self.record(dict(step, block={"kind": "auto_incomplete", "detail": reason,
                                                               "resume": "补齐输入并重跑自动追溯"}))
        revisions = {node["branch_id"]: node["revision"] for node in report["steps"]}
        for event in self.history:
            if event.get("branch_id") in revisions:
                event["revision"] = revisions[event["branch_id"]]
        confirmed = report["first"] if not self.blocks and not self.issues else None
        extent = "partition" if self.history and all(
            e["scope"]["selection"]["mode"] == "all" and all(
                visible_partition(self.reads[(env, e["scope"]["table"], plain(e["scope"]["partition"]))])
                for env in e["scope"]["environments"].values()
            ) for e in self.history
        ) else "selection"
        if self.issues:
            state = "handoff"
        elif self.blocks:
            state = "blocked"
        elif confirmed:
            state = report["state"]
        elif self.root_status == "different":
            state = "explained" if any(r.get("evidence") for r in self.rules) else "upstream_observed"
        else:
            state = self.root_status or "unresolved"
        if state == "confirmed_selection":
            extent = "selection"
        pending = report["next_inputs"] if self.blocks or self.issues else []
        result = dict(row=f["id"], state=state, extent=extent, first=confirmed,
                    findings=report["findings"] if confirmed else [], evidence=self.history, rules=self.rules,
                    blocked=self.blocks, next_inputs=pending,
                    handoff={"reason": "unresolved_evidence_or_rule", "questions": self.issues,
                             "checked": self.history, "rules": self.rules, "next_inputs": pending}
                    if self.issues else None)
        from trace_ledger import finish_auto
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            finish_auto(self.db,self.row,report,result)
        return result


def automate(config, queue, args):
    for table in config["tables"].values():
        for key in ("long", "lightweight"):
            require(type(table.get(key, False)) is bool, key + " must be a boolean")
    for field in config["fields"]:
        require(type(field.get("fresh", False)) is bool, "fresh must be a boolean")
        require(set(field.get("engines", {})) <= set(SIDES), "Unknown side in engines")
        for engine in field.get("engines", {}).values():
            engine_option(engine)
    db = connect(args.db)
    try:
        with db:
            db.execute("INSERT OR IGNORE INTO local_config VALUES ('auto_executor',?)", (queue.driver.identity,))
            require(db.execute("SELECT value FROM local_config WHERE key='auto_executor'").fetchone()[0] == queue.driver.identity,
                    "A different execution source owns this ledger")
            for item in config.get("producers", []):
                cache(db, item["metadata"], item["sql"])
        explorers = [Explorer(db, queue, config, field, args) for field in config["fields"]]
        require(len({e.row for e in explorers}) == len(explorers), "Duplicate field ID")
        fields = queue.drive([e.run() for e in explorers], args.workers)
        all_receipts = {k: r for explorer in explorers for k, r in explorer.receipts.items()}
        if args.out:
            with db:
                db.execute("BEGIN IMMEDIATE")
                export(db, args.out)
        return {"offline": bool(args.fixture), "summary": summary(all_receipts, queue), "fields": fields}
    finally:
        db.close()
