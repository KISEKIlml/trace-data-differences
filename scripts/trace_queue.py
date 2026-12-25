"""Persistent FIFO scheduling for ready requests in each environment and engine."""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from collections import Counter
from contextlib import contextmanager, ExitStack
from dataclasses import asdict, dataclass, replace
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import time
from uuid import uuid4

from trace_onesql import OneSQL, Pending, QUERY_ID, Terminal
from trace_presto import PRESTO_ID, MigrationPresto
from trace_slots import contenders, earlier_consumer, global_slot, try_lock
from trace_sql import (MAX_BUNDLE_COLUMNS, MAX_BUNDLE_INPUT, MAX_BRANCHES, bundle_shape, describe, engine_option,
                       project_detail, repeatable, route_read, scan_plan, simple_table, split_pack,
                       split_rows, typed_plan, union_plan)


JOB_NAME = re.compile(r"[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*")
MAX_LOOKAHEAD = 24
# Admission spread, not a delay: we never wait for another arrival.
SPARK_BURST_NS = 1_000_000_000


def versioned(value):
    """A calendar label alone cannot distinguish two writes to one partition."""
    return (isinstance(value, str) and bool(value.strip())
            and not re.fullmatch(r"\d{4}(?:-\d\d-\d\d|\d{4})", value.strip()))


@dataclass(frozen=True)
class Ready:
    name: str
    env: str
    sql: str
    permission: str | None = None
    snapshot: str | None = None
    lightweight: bool = False
    solo: bool = False
    fresh: bool = False
    members: tuple[str, ...] = ()
    schema: dict | None = None
    output_types: dict | None = None
    engine: str | None = None
    long: bool = False
    # Dashboard attribution only. This is never a reuse key or part of the SQL.
    trace_ref: str | None = None
    trace_rows: tuple[str, ...] = ()

    def __post_init__(self):
        engine_option(self.engine)
        if not isinstance(self.trace_rows,(tuple,list)) or not all(str(k).isdecimal() for k in self.trace_rows):
            raise ValueError("trace_rows must be a list of row IDs")
        if self.trace_ref is not None and not re.fullmatch(r"[0-9a-f]{64}", self.trace_ref):
            raise ValueError("Invalid trace reference")
        for key in ("lightweight", "solo", "fresh", "long"):
            if type(getattr(self, key)) is not bool:
                raise ValueError(f"{key} must be a boolean")
        if not isinstance(self.members, (list, tuple)) or not all(isinstance(n, str) for n in self.members):
            raise ValueError("members must be a list of request names")


def _encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False)


def _hash(value):
    return sha256(_encode(value).encode()).hexdigest()


def _separate(job, spec):
    return job["isolated"] or spec["fresh"] or spec["solo"] or spec["members"] or spec.get("long")


def _compatible(waiting, first):
    # The queue has already selected one environment and physical engine.
    for job in waiting[1:]:
        spec = json.loads(job["spec"])
        if (_separate(job, spec) or spec.get("generation") != first.get("generation")
                or spec.get("queue_group") != first.get("queue_group")
                or bool(first["output_types"]) != bool(spec["output_types"])
                or spec["permission"] != first["permission"] or spec["snapshot"] != first["snapshot"]):
            continue
        if (not first.get("queue_group") and spec.get("dispatch_id") != first.get("dispatch_id")
                and not (first.get("permission") and versioned(first.get("snapshot")))):
            continue
        yield job, spec


def _bundle_read(job, spec):
    sql = spec.get("execution_sql", spec["sql"])
    meta = json.loads(job["metadata"]) or {}
    shape = bundle_shape(sql, job["engine"], spec["lightweight"],
                         tuple(k.lower() for k in meta.get("partitionKeys") or ()),
                         tuple(k.lower() for k in meta.get("sampleKeys") or ()))
    # A typed singleton can intentionally select just a subset of the SQL aliases.
    if shape and spec["output_types"] and set(spec["output_types"]) != set(shape.aliases):
        return None
    return shape


def _cost_guard(shape, spec, depth, workers):
    """Keep independent work available for a peer and limit costly split retries."""
    if shape.kind == "scalar":
        return None
    if workers > 1 and depth < MAX_BRANCHES and not spec["lightweight"]:
        return "parallel_tail"
    if shape.engine == "SPARK":
        if len(shape.aliases) > MAX_BUNDLE_COLUMNS // MAX_BRANCHES:
            return "spark_wide"
        if shape.single_date is False or (shape.single_date is None and not spec["lightweight"]):
            return "spark_range"
    return None


def _write_once(path, data):
    """Publish a complete file without overwriting evidence that already exists."""
    if not path.exists():
        with tempfile.NamedTemporaryFile(dir=path.parent) as tmp:
            tmp.write(data)
            tmp.flush()
            os.fsync(tmp.fileno())
            try:
                os.link(tmp.name, path)
            except FileExistsError:
                pass
    if path.read_bytes() != data:
        raise ValueError(f"已有不同内容的证据文件 {path.name}")


SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY, env TEXT NOT NULL, name TEXT NOT NULL, spec TEXT NOT NULL,
    metadata TEXT, signature TEXT, basis TEXT, phase TEXT NOT NULL, batch INTEGER,
    source INTEGER, mode TEXT, isolated INTEGER NOT NULL DEFAULT 0, receipt TEXT,
    UNIQUE(env, name)
);
CREATE INDEX IF NOT EXISTS job_queue ON jobs(env, phase, id);
CREATE INDEX IF NOT EXISTS job_signature ON jobs(env, signature, phase);
CREATE INDEX IF NOT EXISTS job_basis ON jobs(env, basis, phase);
CREATE TABLE IF NOT EXISTS reserved (
    env TEXT NOT NULL, name TEXT NOT NULL, job INTEGER NOT NULL, PRIMARY KEY(env, name)
);
CREATE TABLE IF NOT EXISTS batches (
    id INTEGER PRIMARY KEY, env TEXT NOT NULL, slot INTEGER NOT NULL,
    plan TEXT NOT NULL, phase TEXT NOT NULL, qid TEXT, error TEXT
);
CREATE TABLE IF NOT EXISTS attempts (
    job INTEGER NOT NULL, batch INTEGER NOT NULL, PRIMARY KEY(job, batch)
);
"""


class TraceQueue:
    def __init__(self, root, driver, poll=0.10, *, metadata_dir=None, queue_group=None):
        if queue_group is not None and (not isinstance(queue_group, str)
                or len(queue_group) > 128 or not JOB_NAME.fullmatch(queue_group)):
            raise ValueError("queue_group must be a short job-style identifier")
        # Opt in only for producers in the same task. This never supplies a
        # missing permission or version and cannot authorize result reuse.
        self.queue_group = _hash(queue_group) if queue_group else None
        self.root = Path(root).resolve()
        self.sql_dir = self.root / "sql"
        self.metadata_dir = Path(metadata_dir) if metadata_dir else self.root / "meta"
        self.state = self.root / "execution" / "dynamic-onesql"
        self.state.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.sql_dir.mkdir(exist_ok=True)
        (self.state / "runs").mkdir(exist_ok=True)
        self.database = self.state / "queue.sqlite3"
        self.driver = driver
        # The dated recovery scripts also construct TraceQueue directly.
        self.presto = None
        scope = os.environ.get("TRACE_PRESTO_ROOT")
        if isinstance(driver, OneSQL) and scope:
            if not Path(scope).is_absolute():
                raise ValueError("TRACE_PRESTO_ROOT must be an absolute workspace path")
            if self.root.is_relative_to(Path(scope).resolve()):
                self.presto = MigrationPresto(driver, os.environ.get("TRACE_PRESTO_HOST", ""))
        self.quota_root = getattr(driver, "quota_root", None)
        self.generation = getattr(driver, "generation", None)
        self.poll = poll
        self.started = set()
        with (self.state / "init.lock").open("a") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            _write_once(self.state / "executor", driver.identity.encode())
            with self._db() as db:
                db.execute("PRAGMA journal_mode=WAL")
                db.executescript(SCHEMA)
                if db.execute("PRAGMA user_version").fetchone()[0] < 1:
                    db.execute("BEGIN IMMEDIATE")
                    for table in ("jobs", "batches"):
                        # Version zero always submitted Spark. Existing spec/plan/receipt bytes are immutable.
                        db.execute(f"ALTER TABLE {table} ADD COLUMN engine TEXT NOT NULL DEFAULT 'SPARK'")
                    db.execute("ALTER TABLE jobs ADD COLUMN queued_ns INTEGER NOT NULL DEFAULT 0")
                    db.execute("DROP INDEX IF EXISTS active_slot")
                    db.execute("CREATE UNIQUE INDEX active_engine_slot ON batches(env,engine,slot) "
                               "WHERE phase NOT IN ('done','failed')")
                    db.execute("CREATE INDEX engine_queue ON jobs(env,engine,phase,id)")
                    db.execute("PRAGMA user_version=1")
                    db.commit()
                if db.execute("PRAGMA user_version").fetchone()[0] < 2:
                    db.execute("BEGIN IMMEDIATE")
                    db.execute("ALTER TABLE batches ADD COLUMN claimed_ns INTEGER")
                    db.execute("PRAGMA user_version=2")
                    db.commit()

    @contextmanager
    def _db(self, write=False):
        db = sqlite3.connect(self.database, isolation_level=None, timeout=30)
        db.row_factory = sqlite3.Row
        try:
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db
            if write:
                db.commit()
        finally:
            db.close()

    def _path(self, name, env, suffix):
        return self.sql_dir / f"{name}.{env}.{suffix}"

    def _direct(self, env, engine):
        return self.presto is not None and env == "alpha" and engine == "PRESTO"

    def _valid_id(self, run, qid):
        return isinstance(qid, str) and (QUERY_ID.fullmatch(qid) or
                (self._direct(run["env"], run["engine"]) and PRESTO_ID.fullmatch(qid)))

    def _shape(self, job):
        spec = json.loads(job["spec"])
        shape = describe(spec.get("execution_sql", spec["sql"]), json.loads(job["metadata"]), job["engine"])
        if shape and spec.get("output_types") and set(spec["output_types"]) != set(shape.aliases):
            return None
        return shape

    def _metadata(self, sql, engine):
        if table := simple_table(sql, engine, for_metadata=True):
            path = self.metadata_dir / f"{table}.json"
            if path.is_file():
                raw = json.loads(path.read_bytes())
                return {"partitionKeys": raw.get("partitionKeys", []), "sampleKeys": raw.get("sampleKeys", []), "columns": [
                    {"name": c["name"], "type": c["type"]} for c in raw.get("columns", [])
                ]}
        return None

    def enqueue(self, ready):
        """Register just the queries that can run now. The job name is an idempotency key."""
        prepared = []
        # Local scheduling boundary only. Never use this ID as an authorization,
        # snapshot, cache key or evidence of a successful read.
        dispatch_id = uuid4().hex
        for request in ready:
            names = (request.name, *request.members)
            if not re.fullmatch(r"[A-Za-z0-9_-]+", request.env) or not all(JOB_NAME.fullmatch(n) for n in names) or len(names) != len(set(names)):
                raise ValueError(f"无效环境、任务或分支名称 {request.env} {request.name}")
            for token in (request.permission, request.snapshot):
                if token is not None and (not isinstance(token, str) or not token.strip()):
                    raise ValueError("Provide a nonempty scope/version or omit it")
            if request.members and request.output_types:
                raise ValueError("A legacy pack already has its own decoding contract")
            (self.state / "receipts" / request.env).mkdir(parents=True, exist_ok=True)
            explicit = engine_option(request.engine)
            metadata = request.schema or self._metadata(request.sql, explicit or "SPARK")
            engine, sql = route_read(request.sql, metadata, engine=explicit, lightweight=request.lightweight,
                                     long=request.long, packed=bool(request.members))
            shape = describe(sql, metadata, engine)
            scope = (request.env, engine, request.permission, request.snapshot, bool(request.output_types), self.generation)
            if self._direct(request.env, engine):
                # Don't serve a new read from a pre-cutover OneSQL result.
                scope += (self.presto.cluster,)
            if self.queue_group:
                scope += (self.queue_group,)
            trusted = (request.permission and versioned(request.snapshot)
                       and not (request.fresh or request.members or request.solo or request.long))
            signature = _hash([scope, sql, request.output_types, metadata]) if trusted and repeatable(sql, engine) else None
            basis = _hash([scope, shape.basis]) if trusted and shape else None
            from trace_plans import sql_tables
            spec = _encode(dict(asdict(request), generation=self.generation, execution_sql=sql,
                                dispatch_id=dispatch_id, queue_group=self.queue_group, read_tables=sql_tables(sql,engine)))
            prepared.append((request, names, engine, spec, metadata, signature, basis))

        if self.root.name=="evidence":
            from migration_ledger import preflight
            preflight(self.root,prepared)
        ids = []
        with self._db(write=True) as db:
            for request, names, engine, spec, metadata, signature, basis in prepared:
                env = request.env
                old = db.execute("SELECT id, spec, engine FROM jobs WHERE env=? AND name=?", (env, request.name)).fetchone()
                if old:
                    # Execution preferences can change after registration; SQL, scope and outputs identify the job.
                    identity = ("sql", "permission", "snapshot", "members", "fresh", "schema",
                                "output_types", "generation", "queue_group")
                    before, after = json.loads(old["spec"]), json.loads(spec)
                    if ((engine_option(request.engine) and engine != old["engine"]) or
                            any(before.get(field) != after.get(field) for field in identity)):
                        raise ValueError(f"{env} {request.name} 已登记其他 SQL、范围、队列分组或实测要求，请使用新任务名")
                    ids.append(old["id"])
                    continue
                for name in names:
                    if db.execute("SELECT 1 FROM reserved WHERE env=? AND name=?", (env, name)).fetchone():
                        raise ValueError(f"{env} {name} 已由其他任务预留")
                fifo = self.root / "execution" / "fifo"
                if any((fifo / f"{env}.{n}.json").exists() or self._path(n, env, "log").exists()
                       or self._path(n, env, "json").exists() for n in names):
                    raise ValueError(f"{env} {request.name} 与原队列或证据重名，请给新请求单独命名")
                source = self._identical(db, env, signature)
                phase = "linked" if source else "waiting"
                mode = ("exact-cache" if source["phase"] == "done" else "inflight") if source else None
                job = db.execute(
                    "INSERT INTO jobs (env, name, engine, spec, metadata, signature, basis, phase, queued_ns, source, mode) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (env, request.name, engine, spec, _encode(metadata), signature, basis, phase, time.time_ns(),
                     source["id"] if source else None, mode),
                ).lastrowid
                db.executemany("INSERT INTO reserved VALUES (?, ?, ?)", [(env, name, job) for name in names])
                ids.append(job)
        if self.root.name=="evidence":
            from migration_ledger import register
            register(self.root,[r[0] for r in prepared if not r[0].trace_ref])
        return ids

    @staticmethod
    def _identical(db, env, signature):
        if not signature:
            return None
        return db.execute(
            "SELECT id, phase FROM jobs WHERE env=? AND signature=? AND source IS NULL "
            "AND phase IN ('waiting', 'active', 'done') "
            "ORDER BY CASE phase WHEN 'done' THEN 0 WHEN 'active' THEN 1 ELSE 2 END, id LIMIT 1",
            (env, signature),
        ).fetchone()

    def _read_result(self, source):
        receipt = json.loads(source["receipt"])
        try:
            data = self._path(source["name"], source["env"], "json").read_bytes()
        except FileNotFoundError:
            return None
        if sha256(data).hexdigest() != receipt.get("result_sha256"):
            return None
        return json.loads(data)

    def _settle_links(self, env):
        select = ("SELECT j.* FROM jobs j JOIN jobs s ON s.id=j.source "
                  "WHERE j.env=? AND j.phase='linked' AND s.phase IN ('done','failed')")
        with self._db() as db:
            if not db.execute(select + " LIMIT 1", (env,)).fetchone():
                return
        with self._db(write=True) as db:
            for job in db.execute(select, (env,)).fetchall():
                source = db.execute("SELECT * FROM jobs WHERE id=?", (job["source"],)).fetchone()
                origin = json.loads(source["receipt"])
                if source["phase"] == "failed":
                    rows, error = None, origin["error"]
                else:
                    rows, error = self._read_result(source), None
                    if rows is None:
                        # The receipt no longer covers a readable successful result.
                        db.execute("UPDATE jobs SET signature=NULL, basis=NULL WHERE id=?", (source["id"],))
                        db.execute("UPDATE jobs SET phase='waiting', source=NULL, mode=NULL WHERE id=?", (job["id"],))
                        other = self._identical(db, env, job["signature"])
                        if other and other["id"] != job["id"]:
                            mode = "exact-cache" if other["phase"] == "done" else "inflight"
                            db.execute("UPDATE jobs SET phase='linked', source=?, mode=? WHERE id=?",
                                       (other["id"], mode, job["id"]))
                        continue
                receipt = self._publish(db, job, rows, job["mode"], origin, source=source, error=error)
                self._complete(db, job["id"], receipt)

    def _covered(self, db, job, target):
        if not job["basis"] or not target or job["isolated"]:
            return False
        prior = db.execute(
            "SELECT * FROM jobs WHERE env=? AND basis=? AND phase='done' AND source IS NULL ORDER BY id DESC",
            (job["env"], job["basis"]),
        )
        partial = {}
        for source in prior:
            origin = json.loads(source["receipt"])
            if origin["kind"] not in ("scan", "union") and not origin["branch"].get("types"):
                continue
            shape = self._shape(source)
            if not shape or shape.count:
                continue
            wanted = json.loads(job["spec"])["output_types"]
            if wanted:
                if set(wanted) != {col for col, _ in target.fields}:
                    continue
                alias = target.fields[0][0]
                if target.count:
                    if str(wanted.get(alias, "")).lower() not in ("bigint", "long"):
                        continue
                else:
                    source_types = {expr: origin["branch"].get("types", {}).get(col) for col, expr in shape.fields}
                    if any(source_types.get(expr) != wanted.get(col) for col, expr in target.fields):
                        continue
            # A single physical scan can cover a later union of its logical samples.
            # Assign each requested key to just one branch, preserving all of that key's rows.
            remaining, collected, sources = partial.setdefault(origin["execution"], (target.domain, [], []))
            if not shape.covers(target):
                if not remaining or not shape.domain or not remaining.intersection(shape.domain):
                    continue
                selected = remaining.intersection(shape.domain)
            else:
                selected = remaining
            rows = self._read_result(source)
            if rows is None:
                continue
            subset = project_detail(shape, replace(target, domain=selected), rows)
            if subset is None:
                continue
            collected.extend(subset)
            sources.append({"job": source["name"], "branch": origin["branch"], "queryId": origin["queryId"]})
            if remaining and remaining - selected:
                partial[origin["execution"]] = (remaining - selected, collected, sources)
                continue
            if target.count:
                alias = target.fields[0][0]
                total = sum(int(row[alias]) for row in collected)
                collected = [{alias: total if wanted else str(total)}]
            receipt = self._publish(db, job, collected, "detail-cache", origin, source=source, branches=sources)
            db.execute("UPDATE jobs SET source=? WHERE id=?", (source["id"], job["id"]))
            self._complete(db, job["id"], receipt)
            return True
        return False

    @staticmethod
    def _union(waiting, first, shape, candidates, workers, single, peer):
        """Apply the same parallelism and cost limits to both UNION paths."""
        head = waiting[0]
        pending = [job["id"] for job in waiting]
        depth = len(pending)
        # Split the last wave evenly. A peer hint is only a size allowance:
        # never reserve jobs, bypass eligibility, or wait for the other slot.
        paired = workers == 2 and bool(peer) and (
            pending == peer or (len(peer) >= MAX_LOOKAHEAD - MAX_BRANCHES and pending[:len(peer)] == peer)
        )
        limit = MAX_BRANCHES if paired else min(MAX_BRANCHES, (depth + workers - 1) // workers)
        if paired:
            depth = max(depth, MAX_BRANCHES)
        reason = _cost_guard(shape, first, depth, workers)
        if reason or limit < 2:
            if depth > 1:
                single["reason"] = reason or "parallel_tail"
            return single
        group = [(head["id"], single["sql"], shape)]
        width, length = len(shape.aliases), len(single["sql"])
        earliest = latest = head["queued_ns"]
        tables = {shape.table} if hasattr(shape, "table") else set()
        for job, spec, other in candidates:
            other_sql = spec.get("execution_sql", spec["sql"])
            # Samples and grouped reads use the same row guard. Scalars must
            # return exactly one row and stay separate from variable-size output.
            if (not other or (other.kind == "scalar") != (shape.kind == "scalar")
                    or _cost_guard(other, spec, depth, workers)
                    or getattr(other, "table", None) in tables
                    or width + len(other.aliases) > MAX_BUNDLE_COLUMNS
                    or length + len(other_sql) > MAX_BUNDLE_INPUT):
                continue
            if shape.engine == "SPARK" and shape.kind != "scalar":
                lo, hi = min(earliest, job["queued_ns"]), max(latest, job["queued_ns"])
                if not lo or hi - lo > SPARK_BURST_NS:
                    single["reason"] = "spark_arrival_span"
                    continue
                earliest, latest = lo, hi
            group.append((job["id"], other_sql, other))
            if hasattr(other, "table"):
                tables.add(other.table)
            width += len(other.aliases)
            length += len(other_sql)
            if len(group) == limit:
                break
        if len(group) == 1:
            return single
        plan = union_plan(group)
        if workers == 2 and not paired:
            remaining = [i for i in pending if str(i) not in plan["branches"]]
            # Track a pair even when the first slot took a full pack: otherwise
            # 12 uniform reads can become 4+4 then 4+idle rather than 4+4 then 2+2.
            if len(remaining) >= 2 and (len(remaining) <= len(group) or len(group) == MAX_BRANCHES):
                plan["peer_tail"] = remaining
        return plan

    def _plan(self, db, env, engine, contenders_dir, workers, peer):
        while True:
            waiting = db.execute("SELECT * FROM jobs WHERE env=? AND engine=? AND phase='waiting' ORDER BY id LIMIT ?",
                                 (env, engine, MAX_LOOKAHEAD)).fetchall()
            if not waiting:
                return None
            head = waiting[0]
            first = json.loads(head["spec"])
            if self.generation and first.get("generation") != self.generation:
                raise Pending("Resume existing work with its original row fixture")
            shape = self._shape(head)
            if not self._covered(db, head, shape):
                if earlier_consumer(contenders_dir, self.database, env, engine, head["queued_ns"]):
                    return None
                break

        sql = first.get("execution_sql", first["sql"])
        single = {"kind": "packed" if first["members"] else "single", "sql": sql, "branches": {str(head["id"]): {}}}
        if _separate(head, first):
            return single
        if peer is None and workers == 2:
            active = db.execute("SELECT plan FROM batches WHERE env=? AND engine=? "
                                "AND phase IN ('prepared','sending','fetching') LIMIT 1", (env, engine)).fetchone()
            if active:
                peer = json.loads(active["plan"]).get("peer_tail")
        if not shape or not first["permission"]:
            if not first.get("dispatch_id"):
                return single
            shape = _bundle_read(head, first)
            if not shape:
                return single
            candidates = ((job, spec, _bundle_read(job, spec)) for job, spec in _compatible(waiting, first)
                          if not job["basis"] and spec.get("dispatch_id") and
                          not (spec["permission"] and self._shape(job)) and
                          (first.get("queue_group") or spec["dispatch_id"] == first["dispatch_id"]))
            return self._union(waiting, first, shape, candidates, workers, single, peer)

        same = [(head["id"], shape)]
        candidates = []
        covered = set()
        for job, spec in _compatible(waiting, first):
            other = self._shape(job)
            if not other:
                continue
            if self._covered(db, job, other):
                covered.add(job["id"])
                continue
            if other.basis == shape.basis and other.count == shape.count:
                same.append((job["id"], other))
                if len(same) == MAX_BRANCHES:
                    break
            elif first["lightweight"] and other.table != shape.table:
                candidates.append((job, spec, other))
        if len(same) > 1:
            return scan_plan(same)
        # Keep other ready same-scan pairs intact instead of consuming one in a UNION.
        counts = Counter((s.basis, s.count) for _, _, s in candidates)
        eligible = ((job, spec, other) for job, spec, other in candidates
                    if spec["lightweight"] and counts[other.basis, other.count] == 1)
        remaining = [job for job in waiting if job["id"] not in covered]
        plan = self._union(remaining, first, shape, eligible, workers, single, peer)
        if plan["kind"] == "union":
            return plan
        if first["snapshot"] and not shape.count and not first["output_types"]:
            return scan_plan(same)
        return single

    def _next_plan(self, db, env, engine, contenders_dir, workers=2, peer=None):
        plan = self._plan(db, env, engine, contenders_dir, workers, peer)
        if not plan:
            return None
        types = {j: json.loads(db.execute("SELECT spec FROM jobs WHERE id=?", (j,)).fetchone()[0])["output_types"]
                 for j in plan["branches"]}
        return typed_plan(plan, types, engine)

    def _claim(self, env, engine, slot, tried, contenders_dir, workers=2):
        with self._db(write=True) as db:
            run = db.execute("SELECT * FROM batches WHERE env=? AND engine=? AND slot=? AND phase NOT IN ('done','failed')",
                             (env, engine, slot)).fetchone()
            if run:
                return None if run["id"] in tried else run
            plan = self._next_plan(db, env, engine, contenders_dir, workers)
            if not plan:
                return None
            batch = db.execute("INSERT INTO batches (env, engine, slot, plan, phase, claimed_ns) "
                               "VALUES (?, ?, ?, ?, 'prepared', ?)",
                               (env, engine, slot, _encode(plan), time.time_ns())).lastrowid
            for job in map(int, plan["branches"]):
                db.execute("UPDATE jobs SET phase='active', batch=? WHERE id=?", (batch, job))
                db.execute("INSERT INTO attempts VALUES (?, ?)", (job, batch))
            return db.execute("SELECT * FROM batches WHERE id=?", (batch,)).fetchone()

    def _change_phase(self, batch, phase, qid=None, error=None):
        with self._db(write=True) as db:
            db.execute("UPDATE batches SET phase=?, qid=COALESCE(?, qid), error=? WHERE id=?",
                       (phase, qid, error, batch))

    @staticmethod
    def _attempts(db, job_id):
        attempts = [dict(row) for row in db.execute(
            "SELECT b.id AS execution, b.qid AS queryId, b.phase FROM attempts a JOIN batches b ON b.id=a.batch "
            "WHERE a.job=? ORDER BY b.id", (job_id,),
        )]
        # A completed physical read followed by an isolated retry means this
        # branch hit its row guard. Its first query ID is not complete evidence.
        for prior in attempts[:-1]:
            if prior["phase"] == "done":
                prior["phase"] = "row_limit"
        return attempts

    def _publish(self, db, job, rows, mode, origin, source=None, error=None, branches=None):
        name, env = job["name"], job["env"]
        request = json.loads(job["spec"])
        attempts = self._attempts(db, job["id"])
        receipt = {
            "job": name, "env": env, "engine": job["engine"], "mode": mode, "success": error is None,
            "sql_sha256": sha256(request["sql"].encode()).hexdigest(), "permission": request["permission"],
            "snapshot": request["snapshot"], "fresh": request["fresh"], "attempts": attempts,
            **{key: origin[key] for key in ("queryId", "execution", "kind", "branch", "physical_sql_sha256")},
        }
        if "fixture_query_ids" in origin:
            receipt["fixture_query_ids"] = origin["fixture_query_ids"]
        if attempts and not source:
            attempts[-1]["phase"] = "failed" if error else "done"
        if source:
            receipt["source"] = {"job": source["name"], "mode": origin["mode"],
                                 "execution": origin["execution"], "queryId": origin["queryId"],
                                 "sql_sha256": origin["sql_sha256"], "branch": origin["branch"]}
            if mode == "detail-cache":
                target = self._shape(job)
                receipt["branch"] = {"where": target.where, "columns": dict(target.fields)}
                receipt["source"]["branches"] = branches
        if error:
            receipt["error"] = error
        transport = "OneSQL"
        if self._direct(env, job["engine"]) and PRESTO_ID.fullmatch(receipt["queryId"] or ""):
            receipt.update(transport="presto-direct", cluster=self.presto.cluster)
            transport = "Presto " + self.presto.cluster
        log = f"{transport} trace execution {receipt['execution']} ({mode})\n"
        if source:
            log += f"Derived from {source['name']}\n"
        if error:
            log += error + "\n"
        if receipt["queryId"]:
            log += f"queryId: {receipt['queryId']}\n"
        _write_once(self._path(name, env, "log"), log.encode())
        if rows is not None:
            data = (_encode(rows) + "\n").encode()
            receipt.update(rows=len(rows), result_sha256=sha256(data).hexdigest())
            _write_once(self._path(name, env, "json"), data)
        _write_once(self.state / "receipts" / env / f"{name}.json", (_encode(receipt) + "\n").encode())
        return receipt

    @staticmethod
    def _complete(db, job, receipt):
        db.execute("UPDATE jobs SET phase=?, mode=?, receipt=? WHERE id=?",
                   ("done" if receipt["success"] else "failed", receipt["mode"], _encode(receipt), job))

    def _finish(self, run, plan, qid, rows=None, error=None):
        batch, kind = run["id"], plan["kind"]
        jobs = [int(job) for job in plan["branches"]]
        packed = None
        if error is None:
            try:
                rows = split_rows(plan, rows)
                if kind == "packed":
                    with self._db() as db:
                        request = json.loads(db.execute("SELECT spec FROM jobs WHERE id=?", (jobs[0],)).fetchone()[0])
                    packed = split_pack(request["members"], rows[str(jobs[0])])
            except (ValueError, KeyError, TypeError) as exc:
                error = f"结果拆分失败 {exc}"
        if error and kind in ("scan", "count", "union"):
            with self._db(write=True) as db:
                db.execute("UPDATE batches SET phase='failed', error=? WHERE id=?", (error, batch))
                db.execute("UPDATE jobs SET phase='waiting', isolated=1, batch=NULL WHERE batch=?", (batch,))
            return

        completed, oversized = [], []
        with self._db() as db:
            for job_id in jobs:
                branch = plan["branches"][str(job_id)]
                if error is None and "row_limit" in branch and len(rows[str(job_id)]) > branch["row_limit"]:
                    oversized.append(job_id)
                    continue
                job = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
                origin = {"queryId": qid, "execution": batch, "kind": kind, "branch": branch,
                          "physical_sql_sha256": sha256(plan["sql"].encode()).hexdigest()}
                if self.driver.identity.startswith("fixture:"):
                    source = self.driver.data.get("recordings", {}).get(job["env"], {}).get(origin["physical_sql_sha256"])
                    if source:
                        origin["fixture_query_ids"] = source["query_ids"]
                if packed is not None:
                    origin["branch"] = {"members": list(packed)}
                    for name, subset in packed.items():
                        branch = {**origin, "branch": {"job_key": name}}
                        self._publish(db, {**dict(job), "name": name}, subset, "packed-branch", branch)
                mode = "batched" if len(jobs) > 1 else "executed"
                result = rows[str(job_id)] if error is None else None
                receipt = self._publish(db, job, result, mode, origin, error=error)
                completed.append((job_id, receipt))
        with self._db(write=True) as db:
            db.execute("UPDATE batches SET phase=?, error=? WHERE id=?", ("failed" if error else "done", error, batch))
            # The other branches have complete results. Only requeue branches
            # that reached their sentinel, using their original, unlimited SQL.
            db.executemany("UPDATE jobs SET phase='waiting', isolated=1, batch=NULL WHERE id=?",
                           [(job_id,) for job_id in oversized])
            for job_id, receipt in completed:
                self._complete(db, job_id, receipt)
                if kind == "packed" and error:
                    db.execute("DELETE FROM reserved WHERE job=? AND name<>?", (job_id, receipt["job"]))

    def _execute(self, run, lease):
        batch, env, qid = run["id"], run["env"], run["qid"]
        plan = json.loads(run["plan"])
        if self.generation:
            with self._db() as db:
                spec = db.execute("SELECT spec FROM jobs WHERE batch=? LIMIT 1", (batch,)).fetchone()[0]
            if json.loads(spec).get("generation") != self.generation:
                raise Pending("Resume existing work with its original row fixture")
        work = self.state / "runs" / str(batch)
        work.mkdir(exist_ok=True)
        _write_once(work / "query.sql", plan["sql"].encode())
        direct = self._direct(env, run["engine"])
        try:
            if qid is None:
                if run["phase"] == "prepared":
                    self._change_phase(batch, "sending")
                    self.started.add(batch)
                recovering = run["phase"] != "prepared"
                if direct:
                    qid = self.presto.submit(work, recovering)
                else:
                    qid = self.driver.submit(work, env, run["engine"], lease, recovering=recovering)
                if not self._valid_id(run, qid):
                    raise Pending("执行端返回了无效 queryId")
                self._change_phase(batch, "fetching", qid)
            if direct and PRESTO_ID.fullmatch(qid):
                rows = self.presto.fetch(work, qid)
            else:
                rows = self.driver.fetch(work, env, qid, lease, run["engine"])
        except Pending as exc:
            self._change_phase(batch, "paused" if qid else "unknown", error=str(exc))
            return False
        except Terminal as exc:
            self._finish(run, plan, qid, error=str(exc))
        else:
            self._finish(run, plan, qid, rows=rows)
        return True

    @contextmanager
    def _slot(self, env, engine, number):
        with ExitStack() as locks:
            if engine == "SPARK" and not locks.enter_context(try_lock(self.root / f".fifo-{env}-{number}.lock")):
                # Pre-engine queue versions used this lock for their Spark submits and fetches.
                yield None
                return
            yield locks.enter_context(try_lock(self.root / f".fifo-{env}-{engine}-{number}.lock"))

    def _tick(self, env, engine, tried, contenders_dir, workers):
        for number in range(2):
            with self._slot(env, engine, number) as lease:
                if not lease:
                    continue
                with global_slot(self.quota_root, self.database, env, engine, number) as (free, slot):
                    if not free:
                        continue
                    run = self._claim(env, engine, number, tried, contenders_dir, workers)
                    if run is None:
                        continue
                    if slot:
                        slot.hold(run["id"])
                    if not self._execute(run, lease):
                        tried.add(run["id"])
                    elif slot:
                        slot.release()
                    return True
        return False

    def _results(self, db, ids, tried):
        """Return once the flow can advance, even if an unrelated remote query is slow."""
        out = {}
        for job in ids:
            row = db.execute(
                "SELECT j.name, j.env, j.engine, j.phase, j.receipt, b.id AS execution, b.qid, b.error, b.phase AS remote "
                "FROM jobs j LEFT JOIN jobs s ON j.source=s.id "
                "LEFT JOIN batches b ON b.id=COALESCE(j.batch,s.batch) WHERE j.id=?", (job,)
            ).fetchone()
            if row["receipt"]:
                item = json.loads(row["receipt"])
            else:
                stopped = [r[0] for r in db.execute(
                    "SELECT id FROM batches WHERE env=? AND engine=? AND phase IN ('unknown','paused')",
                    (row["env"], row["engine"])
                ) if r[0] in tried]
                if row["execution"] not in stopped and len(stopped) < 2:
                    return None
                item = {"success": None, "engine": row["engine"], "phase": row["remote"] or row["phase"], "attempts": self._attempts(db, job),
                        "execution": row["execution"], "queryId": row["qid"], "error": row["error"]}
            out[row["env"], row["name"]] = item
        return out

    def drive(self, flows, workers=2):
        """Each generator yields its next ready requests and receives just their receipts."""
        if workers not in (1, 2):
            raise ValueError("每个环境和引擎组合的本地 worker 数应为 1 或 2")
        running, pools, tried = {}, {}, set()
        interests = {}
        waiting, answers = {}, [None] * len(flows)
        ready = {i: None for i in range(len(flows))}
        try:
            while ready or waiting:
                issued = []
                for index, receipts in ready.items():
                    try:
                        requests = flows[index].send(receipts)
                        issued.append((index, requests))
                    except StopIteration as done:
                        answers[index] = done.value
                ready.clear()
                # Register a simultaneous arrival in one transaction before taking free slots.
                fresh = [r for _, group in issued for r in group if isinstance(r, Ready)]
                tickets = iter(self.enqueue(fresh) if fresh else [])
                for index, group in issued:
                    waiting[index] = [next(tickets) if isinstance(r, Ready) else r for r in group]
                if not waiting:
                    break
                progressed = False
                for key, future in list(running.items()):
                    if future.done():
                        progressed |= future.result()
                        del running[key]
                with self._db() as db:
                    lanes = {tuple(db.execute("SELECT env,engine FROM jobs WHERE id=?", (job,)).fetchone())
                             for jobs in waiting.values() for job in jobs}
                for env in {env for env, engine in lanes}:
                    self._settle_links(env)
                with self._db() as db:
                    for index, ids in list(waiting.items()):
                        results = self._results(db, ids, tried)
                        if results is not None:
                            ready[index] = results
                            del waiting[index]
                if ready:
                    continue
                for lane in interests.keys() - lanes:
                    interests.pop(lane)[0].close()
                for lane in lanes:
                    if lane not in interests:
                        stack = ExitStack()
                        directory = stack.enter_context(contenders(self.quota_root, self.database, *lane, workers))
                        interests[lane] = stack, directory
                    if lane not in pools:
                        pools[lane] = ThreadPoolExecutor(workers)
                    for worker in range(workers):
                        key = lane, worker
                        if key not in running:
                            running[key] = pools[lane].submit(self._tick, *lane, tried, interests[lane][1], workers)
                if not progressed:
                    # Poll only while waiting for a busy slot or another process's receipt.
                    done, busy = wait(running.values(), timeout=self.poll, return_when=FIRST_COMPLETED)
                    if done and not any(f.result() for f in done):
                        if busy:
                            wait(busy, timeout=self.poll, return_when=FIRST_COMPLETED)
                        else:
                            time.sleep(self.poll)
            for future in running.values():
                future.result()
            if self.root.name=="evidence":
                from migration_ledger import DB, sync
                if (self.root.parent/DB).is_file() or (self.root.parent/"source_rows.json").is_file():
                    sync(self.root,jobs_only=True)
            return answers
        finally:
            for stack, _ in interests.values():
                stack.close()
            for pool in pools.values():
                pool.shutdown(wait=True)

    def dispatch(self, ready, workers=2):
        def one():
            return (yield list(ready))
        return self.drive([one()], workers)[0]

    def wait(self, ids, workers=2):
        def one():
            return (yield list(ids))
        return self.drive([one()], workers)[0]

    def resume(self, envs=None, workers=2):
        with self._db() as db:
            ids = [row["id"] for row in db.execute("SELECT id, env FROM jobs WHERE phase NOT IN ('done','failed') ORDER BY id")
                   if envs is None or row["env"] in envs]
        return self.wait(ids, workers)

    def rows(self, receipt):
        data = self._path(receipt["job"], receipt["env"], "json").read_bytes()
        if sha256(data).hexdigest() != receipt["result_sha256"]:
            raise ValueError("Result no longer matches its receipt")
        return json.loads(data)

    def registered(self, env, name):
        with self._db() as db:
            return db.execute("SELECT 1 FROM jobs WHERE env=? AND name=?", (env, name)).fetchone() is not None

    def attempt_name(self, env, original, retry):
        """Resume the latest attempt, including a retry already completed in another process."""
        with self._db() as db:
            latest = db.execute(
                "SELECT name,phase FROM jobs WHERE env=? AND (name=? OR name GLOB ?) ORDER BY id DESC LIMIT 1",
                (env, original, original + "-" + "[0-9a-f]" * 12),
            ).fetchone()
        if not latest:
            return original
        if retry and latest["phase"] == "failed":
            return original + "-" + sha256(retry.encode()).hexdigest()[:12]
        return latest["name"]

    def reconcile(self, execution, *, query_id=None, rejected=False):
        """Resolve an unknown submit using an independently verified gateway receipt."""
        if bool(query_id) == bool(rejected):
            raise ValueError("需提供已核对的 queryId 或确认网关未受理")
        with self._db() as db:
            run = db.execute("SELECT * FROM batches WHERE id=?", (execution,)).fetchone()
        if not run or run["phase"] != "unknown":
            raise ValueError("该提交目前不处于未知状态")
        if query_id and not self._valid_id(run, query_id):
            raise ValueError("queryId 与原环境或引擎不符")
        with self._slot(run["env"], run["engine"], run["slot"]) as lease:
            if not lease:
                raise Pending("该提交正在恢复")
            with self._db() as db:
                current = db.execute("SELECT phase FROM batches WHERE id=?", (execution,)).fetchone()[0]
            if current != "unknown":
                raise ValueError("该提交状态已变化")
            if query_id:
                self._change_phase(execution, "fetching", query_id)
            else:
                self._finish(run, json.loads(run["plan"]), None, error="已核对网关未受理")
