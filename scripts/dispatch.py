"""Common CLI for live OneSQL and isolated, read-only fixture runs."""

from collections import Counter
from dataclasses import replace
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
from types import SimpleNamespace

from sqlglot import exp

from production import table_name
from trace_decisions import attempt_keys
from trace_onesql import OneSQL, Terminal
from trace_queue import Ready, TraceQueue
from trace_sql import ENGINES, engine_option, quote, validate_read


def sqlite_rows(sql, tables, schemas):
    """Run one SELECT against supplied rows in an ephemeral SQLite database."""
    db = sqlite3.connect(":memory:")
    try:
        db.row_factory = sqlite3.Row
        attached = set()
        for table, rows in tables.items():
            namespace, name = table.split(".")
            if namespace not in attached:
                db.execute("ATTACH ':memory:' AS " + quote(namespace))
                attached.add(namespace)
            full = quote(namespace) + "." + quote(name)
            columns = list(schemas.get(table, {}))
            if not columns:
                columns = sorted(set().union(*(r.keys() for r in rows)))
            if not columns or any(not set(columns) <= r.keys() for r in rows):
                raise ValueError("Fixture lacks declared columns for " + table)
            db.execute(f"CREATE TABLE {full} (" + ",".join(map(quote, columns)) + ")")
            db.executemany(f"INSERT INTO {full} VALUES (" + ",".join("?" for _ in columns) + ")",
                           ([r[k] for k in columns] for r in rows))
        db.execute("PRAGMA query_only=ON")
        return [dict(row) for row in db.execute(sql)]
    finally:
        db.close()


class Fixture:
    def __init__(self, path):
        self.data = json.loads(Path(path).read_bytes())
        source = {k: self.data.get(k) for k in ("rows", "recordings", "schemas")}
        self.identity = "fixture:sqlite"
        self.generation = sha256(json.dumps(source, sort_keys=True).encode()).hexdigest()

    def submit(self, work, env, engine, lease, recovering):
        return sha256(f"{self.identity}/{self.generation}/{env}/{work}".encode()).hexdigest()[:32]

    def fetch(self, work, env, query_id, lease, engine):
        sql = (work / "query.sql").read_text()
        tree = validate_read(sql, engine)
        recorded = self.data.get("recordings", {}).get(env, {}).get(sha256(sql.encode()).hexdigest())
        if recorded and recorded.get("engine", "SPARK") == engine:
            if not (recorded.get("success") is True and recorded.get("query_ids")
                    and isinstance(recorded.get("rows"), list) and all(isinstance(r, dict) for r in recorded["rows"])):
                raise Terminal("Missing successful fixture receipt")
            return recorded["rows"]
        tables = {table_name(t) for t in tree.find_all(exp.Table) if t.db}
        for table in tables:
            error = self.data.get("errors", {}).get(env, {}).get(table)
            if error:
                raise Terminal(error)
        try:
            values = {t: self.data["rows"][env][t] for t in tables}
            rows = sqlite_rows(sql, values, self.data.get("schemas", {}))
            return [{name: None if value is None else str(value) for name, value in row.items()} for row in rows]
        except (KeyError, ValueError, sqlite3.Error) as exc:
            raise Terminal(f"Offline fixture error: {exc}") from exc


def add_commands(sub):
    for command, help_text in (
        ("dispatch", "Submit ready requests as JSON, or - for stdin"),
        ("resume", "Resume durable requests and fetch existing query IDs"),
        ("reconcile", "Bind an independently verified gateway decision to an unknown submit"),
        ("auto", "Trace from versioned observations and as-run SQL"),
    ):
        p = sub.add_parser(command, help=help_text)
        p.add_argument("--work", type=Path, required=command != "dispatch",
                       help="Private execution directory. In --dry-run, read only meta/ if supplied")
        transport = p.add_mutually_exclusive_group(required=True)
        transport.add_argument("--fixture", type=Path, help="Offline row fixture, no gateway access")
        transport.add_argument("--onesql", action="store_true", help="Execute authorized live SELECTs")
        if command == "dispatch":
            transport.add_argument("--dry-run", action="store_true",
                                   help="Estimate a fresh batch offline, without submitting or touching its queue")
        p.add_argument("--cli", default="trace-query-cli", help="OneSQL executable")
        if command in ("dispatch", "auto"):
            p.add_argument("input")
            p.add_argument("--queue-group", default=os.environ.get("TRACE_QUEUE_GROUP"),
                           help="Let this task's producers bundle compatible pending reads under the same --work")
            p.add_argument("--engine", type=str.upper, choices=("AUTO", *ENGINES), default="AUTO",
                           help="Default read engine when the request or field does not specify one")
        if command == "auto":
            p.add_argument("--db", type=Path, help="Default to trace.db beside the batch work directory")
            p.add_argument("--out", type=Path, help="Also export the trace ledger")
            p.add_argument("--retry", help="New attempt ID for a confirmed failed or denied read")
        if command == "reconcile":
            p.add_argument("execution", type=int)
            decision = p.add_mutually_exclusive_group(required=True)
            decision.add_argument("--query-id")
            decision.add_argument("--rejected", action="store_true", help="Gateway confirmed it did not accept the request")
        else:
            p.add_argument("--workers", type=int, default=2, choices=(1, 2), help="Workers per environment and engine")


def summary(results, queue):
    completed = list(results.values())
    physical = {key for (env, _), r in results.items() for key in attempt_keys(dict(r, env=env))}
    return {"requests": len(completed), "executions": len(physical), "new_executions": len(queue.started),
            "modes": dict(Counter(r.get("mode", "pending") for r in completed))}


def ready_requests(config, default_engine):
    """Use the same optional per-environment bindings as the migration adapter."""
    scopes = config.get("scopes")
    if scopes is None and os.environ.get("TRACE_SCOPES"):
        scopes = json.loads(Path(os.environ["TRACE_SCOPES"]).read_bytes())
    scopes = {} if scopes is None else scopes
    if not isinstance(scopes, dict) or not all(isinstance(v, dict) for v in scopes.values()):
        raise ValueError("scopes must map environments to read bindings")
    requests = []
    for entry in config["requests"]:
        spec = dict(entry)
        context = scopes.get(spec["env"], {})
        # Never splice a caller's permission into an unrelated default snapshot.
        if "permission" not in spec and "snapshot" not in spec:
            spec.update(permission=context.get("permission"), snapshot=context.get("snapshot"))
        spec["engine"] = engine_option(spec.get("engine")) or default_engine
        requests.append(Ready(**spec))
    return requests


def _forecast(requests, work, queue_group=None, workers=2):
    plans = []
    with tempfile.TemporaryDirectory(prefix="trace-plan-") as tmp:
        queue = TraceQueue(tmp, SimpleNamespace(identity="offline:plan"), queue_group=queue_group,
                           metadata_dir=work / "meta" if work else None)
        ids = queue.enqueue(requests)
        with queue._db(write=True) as db:
            names = {str(r["id"]): r["name"] for r in db.execute("SELECT id,name FROM jobs")}
            lanes = db.execute("SELECT DISTINCT env,engine FROM jobs ORDER BY env,engine").fetchall()
            for env, engine in lanes:
                peer = []
                while plan := queue._next_plan(db, env, engine, None, workers, peer):
                    peer = plan.get("peer_tail", [])
                    item = {"env": env, "engine": engine, "kind": plan["kind"],
                            "jobs": [names[j] for j in plan["branches"]]}
                    if "reason" in plan:
                        item["reason"] = plan["reason"]
                    if any("read_kind" in b for b in plan["branches"].values()):
                        item["reads"] = {names[j]: b["read_kind"] for j, b in plan["branches"].items()}
                    plans.append(item)
                    db.executemany("UPDATE jobs SET phase='planned' WHERE id=?", [(j,) for j in plan["branches"]])
            links = [dict(r) for r in db.execute(
                "SELECT j.env,j.name AS job,s.name AS source FROM jobs j JOIN jobs s ON s.id=j.source")]
    return {"offline": True, "dry_run": True, "arrival_model": "all_ready_together",
            "summary": {"requests": len(set(ids)), "estimated_executions": len(plans), "new_executions": 0,
                        "by_plan": dict(Counter(p["kind"] for p in plans))},
            "plans": plans, "linked": links}


def estimate(requests, work, queue_group=None, workers=2):
    """Plan a fresh arrival. No transport, slots, receipts or cached results."""
    result = _forecast(requests, work, queue_group, workers)
    by_name = {}
    for r in requests:
        by_name.setdefault((r.env, r.name), r)
    reasons = Counter()
    solo = set()
    for plan in result["plans"]:
        if len(plan["jobs"]) != 1:
            continue
        key = plan["env"], plan["jobs"][0]
        r = by_name[key]
        if r.members:
            reason = "already_packed"
        elif r.fresh or r.long:
            reason = "fresh" if r.fresh else "long"
        elif r.solo:
            reason = "solo"
            solo.add(key)
        else:
            reason = plan.get("reason", "no_compatible_batch")
        plan["reason"] = reason
        reasons[reason] += 1
    result["summary"]["standalone"] = dict(reasons)
    if solo:
        # Replan in a separate empty queue. Never change a caller's requests,
        # fresh/long flags, read bindings or the plan returned above.
        trial = [replace(r, solo=False) if (r.env, r.name) in solo else r for r in requests]
        alternate = _forecast(trial, work, queue_group, workers)
        groups = [p for p in alternate["plans"] if len(p["jobs"]) > 1 and
                  any((p["env"], name) in solo for name in p["jobs"])]
        if alternate["summary"]["estimated_executions"] < result["summary"]["estimated_executions"]:
            result["solo_review"] = {
                "hypothetical": True, "estimated_executions": alternate["summary"]["estimated_executions"],
                "groups": groups, "linked": [link for link in alternate["linked"] if
                    (link["env"], link["job"]) in solo or (link["env"], link["source"]) in solo]}
    return result


def run(args):
    if args.cmd == "dispatch":
        config = json.load(sys.stdin) if args.input == "-" else json.loads(Path(args.input).read_bytes())
        requests = ready_requests(config, args.engine)
        if args.dry_run:
            return estimate(requests, args.work, args.queue_group, args.workers)
        if not args.work:
            raise ValueError("dispatch requires --work unless --dry-run is used")
    driver = Fixture(args.fixture) if args.fixture else OneSQL(args.cli)
    queue = TraceQueue(args.work, driver, queue_group=getattr(args, "queue_group", None))
    if args.cmd == "reconcile":
        queue.reconcile(args.execution, query_id=args.query_id, rejected=args.rejected)
        return {"execution": args.execution, "reconciled": True}
    if args.cmd == "resume":
        results = queue.resume(workers=args.workers)
        if queue.root.name=="evidence" and (queue.root.parent/"source_rows.json").is_file():
            from migration_ledger import sync
            sync(queue.root)
    elif args.cmd == "auto":
        config = json.load(sys.stdin) if args.input == "-" else json.loads(Path(args.input).read_bytes())
        from auto_trace import automate
        if args.db is None:
            work=args.work.resolve()
            if work.name=="evidence":
                from migration_ledger import DB
                args.db=work.parent/DB
            elif work.name=="work" and work.parent.name=="private":
                args.db=work.parent/"trace.db"
            else:
                args.db=work/"trace.db"
        return automate(config, queue, args)
    else:
        results = queue.dispatch(requests, workers=args.workers)
    return {"offline": bool(args.fixture), "summary": summary(results, queue),
            "receipts": [dict(receipt, env=env, job=name) for (env, name), receipt in results.items()]}
