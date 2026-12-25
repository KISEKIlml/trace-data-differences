"""Read-only local dashboard for TraceQueue, migration FIFO tickets and production lineage."""

from collections import defaultdict
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import hashlib
from pathlib import Path
import re
import sqlite3
import threading
import time
from urllib.parse import parse_qs, urlsplit

from trace_ledger import has_views
from trace_plans import sql_projection_inputs, sql_tables

from trace_presto import PRESTO_ID
from dashboard_lineage import ERRORS, IDENT, NAME, plan_edges, legacy_records, migration_records

QUEUE = "execution/dynamic-onesql/queue.sqlite3"
ASSET = Path(__file__).resolve().parents[1] / "assets" / "dashboard.html"


def readonly(path):
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    return closing(db)


def wait_time(queued, claimed):
    if queued and claimed and queued <= claimed:
        return round(claimed - queued, 4)
    return None


def physical_id(env, qid, fixture):
    transport = "fixture" if fixture else "presto-direct" if PRESTO_ID.fullmatch(qid or "") else "OneSQL"
    return [env, transport, qid]


def read_queue(path, label):
    executor = path.parent / "executor"
    fixture = executor.is_file() and executor.read_text().startswith("fixture:")
    with readonly(path) as db:
        columns = {r["name"] for r in db.execute("PRAGMA table_info(batches)")}
        fields = ["id", "env", "qid", "phase"] + [k for k in ("engine", "claimed_ns") if k in columns]
        batches = {r["id"]: dict(r) for r in db.execute("SELECT " + ",".join(fields) + " FROM batches")}
        attempts = defaultdict(list)
        for r in db.execute("SELECT job,batch FROM attempts ORDER BY batch"):
            attempts[r["job"]].append(r["batch"])
        jobs = [dict(row) for row in db.execute("SELECT * FROM jobs ORDER BY id")]
    runs = {}
    for number, b in batches.items():
        claimed = (b.get("claimed_ns") or 0) / 1e9
        estimated = not claimed
        if estimated:
            try:
                stamp = (path.parent / "runs" / str(number) / "query.sql").stat()
                claimed = getattr(stamp, "st_birthtime", stamp.st_mtime)
            except FileNotFoundError:
                claimed = None
        runs[number] = dict(id=f"{label}/{number}", phase=b["phase"], engine=b.get("engine", "SPARK"),
                            key=physical_id(b["env"], b["qid"], fixture), claimed=claimed, estimated=estimated)
    rows = []
    for job in jobs:
        spec = json.loads(job["spec"])
        receipt = json.loads(job["receipt"] or "{}")
        engine = job.get("engine", "SPARK")
        sql = spec.get("execution_sql", spec["sql"])
        tables = spec["read_tables"] if "read_tables" in spec else sql_tables(sql, engine)
        queued = (job.get("queued_ns") or 0) / 1e9
        history = [runs[i] for i in attempts[job["id"]]]
        delay = wait_time(queued, history[0]["claimed"]) if history else None
        qid = receipt.get("queryId") or (history[-1]["key"][2] if history else None)
        members = (receipt.get("branch") or {}).get("members") if receipt.get("kind") == "packed" else None
        rows.append(dict(name=job["name"], env=job["env"], engine=engine, work=label, state=job["phase"],
                         _members=members if isinstance(members,list) else [],
                         _ref=spec.get("trace_ref"),
                         _columns=[c for c in (spec.get("output_types") or {}) if IDENT.fullmatch(c)
                                   and c not in (spec.get("schema") or {}).get("sampleKeys", [])],
                         mode=job["mode"], queued=queued or None, wait=delay, tables=tables or [],
                         estimated=bool(history and history[0]["estimated"]), unresolved=tables is None,
                         attempts=[r["id"] for r in history], qid=qid, source=receipt.get("source", {}).get("job"),
                         rows=receipt.get("rows"), transport=physical_id(job["env"], qid, fixture)[1]))
        if job["phase"] not in ("done", "failed"):
            rows[-1]["readColumns"] = sql_projection_inputs(sql, engine)
    return rows, list(runs.values())


def read_fifo(root, label):
    rows, runs = [], []
    for f in (root / "execution/fifo").glob("*.json"):
        item = json.loads(f.read_bytes())
        name, env = item["job"], item["env"]
        if not all(re.fullmatch(r"[\w.-]+", key) for key in (name, env)):
            raise ValueError("Invalid FIFO identifier")
        engine = item.get("engine") or item.get("details", {}).get("engine") or "SPARK"
        phase = {"claimed":"active", "queued_engine":"waiting", "reconciling":"paused"}.get(item["state"], item["state"])
        prefix = root / "sql"
        files = [prefix / f"{name}.{env}.{engine.lower()}.sql", prefix / f"{name}.{env}.sql", prefix / f"{name}.sql"]
        sql = next((p.read_text() for p in files if p.is_file()), None)
        tables = sql_tables(sql, engine) if sql else None
        ids = list(dict.fromkeys(item.get("query_ids") or []))
        if not ids:
            log = prefix / f"{name}.{env}.log"
            if log.is_file():
                ids = list(dict.fromkeys(re.findall(r"queryId:\s*([\w-]+)", log.read_text())))
        history = []
        for i, qid in enumerate(ids or ([None] if item.get("claimed") else [])):
            ident = f"{label}/fifo/{f.stem}/{i}"
            history.append(ident)
            runs.append(dict(id=ident, phase=phase if i == len(ids)-1 or not ids else "failed", engine=engine,
                             key=physical_id(env, qid, False), claimed=item.get("claimed"), estimated=False))
        rows.append(dict(name=name, env=env, engine=engine, work=label, state="active" if phase=="paused" else phase,
                         mode="fifo", queued=item.get("queued"), wait=wait_time(item.get("queued"), item.get("claimed")),
                         estimated=False, tables=tables or [], unresolved=tables is None, attempts=history,
                         qid=ids[-1] if ids else None, transport=physical_id(env, ids[-1] if ids else None, False)[1]))
        if sql and phase not in ("done", "failed"):
            rows[-1]["readColumns"] = sql_projection_inputs(sql, engine)
    return rows, runs


def read_ledger(path, jobs, warnings, archive_scope=None):
    """One read transaction. Old databases without projections use the legacy reader."""
    items, graph, managed = [], [], False
    if not path:
        return items,graph,managed
    names=defaultdict(set)
    for i,j in enumerate(jobs):
        source={'zero-trace/private':'双零','.':'迁移','evidence':'迁移'}.get(j['work'])
        if source:
            for name in [j['name'],*j.get('_members',[])]:
                names[source,j['env'],name].add(i)
    try:
        with readonly(path) as db:
            if archive_scope:
                from trace_archive import current
                if not current(*archive_scope,db,jobs):
                    warnings.append("历史来源有变化，已回到原档读取")
                    return [],[],False
            modern=has_views(db)
            if modern:
                managed=bool(db.execute("SELECT 1 FROM local_config WHERE key='migration_batch'").fetchone())
                for row in db.execute("SELECT source,row_id,payload FROM trace_views ORDER BY source,row_id"):
                    item=json.loads(row["payload"])
                    if item["source"]=="账本":
                        for edge in item["fieldEdges"]:
                            edge[2]=list(map(tuple,edge[2]))
                    indices=set()
                    for env,name,qid in item.pop("_requests",[]):
                        candidates=names[item["source"],env,name]
                        if len(candidates)==1:
                            idx=next(iter(candidates))
                            if not qid or jobs[idx]["qid"]==qid:
                                indices.add(idx)
                    if not archive_scope:
                        item["jobIds"]=sorted(indices)
                    items.append(item)
                for row in db.execute("SELECT edges FROM trace_dependencies ORDER BY producer"):
                    graph.extend(json.loads(row[0]))
            # Old database upgraded in place may still have fields without a materialized view.
            skip={i["row"] for i in items if i["source"]=="账本"}
            if not modern or db.execute("SELECT count(*) FROM fields").fetchone()[0]>len(skip):
                items.extend(legacy_records(db,skip))
            sql="SELECT metadata,sql FROM producers"
            if modern:
                sql+=" WHERE id NOT IN (SELECT producer FROM trace_dependencies)"
            for row in db.execute(sql):
                meta=json.loads(row["metadata"])
                if meta.get("kind")=="as_run" and meta.get("status")=="succeeded":
                    graph.extend([t,meta["table"],f'{meta["environment"]} · {meta["instance"]}']
                                 for t in sql_tables(row["sql"],meta["dialect"]) or [])
    except ERRORS:
        warnings.append("追溯账本读取不完整")
    return items,graph,managed


def get_edges(root, graph, queried, warnings, traces, managed):
    sources=[] if managed else [(f,plan_edges) for directory in (root/"evidence/plans",root/"plans")
                               for f in directory.glob("*writers*.json") if f.is_file()]
    sources.append((graph,iter))
    queried.update(t["table"] for t in traces)
    edges = defaultdict(set)
    for path, extract in sources:
        try:
            for source, target, ref in extract(path):
                a, b = source.lower(), target.lower()
                if a != b and NAME.fullmatch(a) and NAME.fullmatch(b):
                    edges[a, b].add(ref)
        except (OSError, sqlite3.Error, TypeError, ValueError, KeyError, AttributeError):
            warnings.append(f"{path.name} 血缘索引读取不完整")
    # Show only the connected components reachable from tables in this batch.
    neighbors = defaultdict(set)
    for a, b in edges:
        neighbors[a].add(b)
        neighbors[b].add(a)
    seen, todo = set(queried), list(queried)
    while todo:
        for other in neighbors[todo.pop()] - seen:
            seen.add(other)
            todo.append(other)
    return [[a, b, sorted(refs)] for (a, b), refs in sorted(edges.items()) if a in seen]


def discover(root):
    roots = root / "batches"
    if roots.is_dir():
        options = {p.name:p for p in sorted(roots.iterdir(), reverse=True)
                   if p.is_dir() and not p.is_symlink() and (workspaces(p) or (p/"progress_state.json").is_file() or (p/"trace/private/trace.db").is_file() or (p/"trace.db").is_file())}
        archive = root/"cache"
        if not archive.is_symlink() and (archive/"progress_state.json").is_file():
            options.setdefault("历史 · cache", archive)
        if options:
            return options
    return {root.name or "工作目录": root}


def workspaces(folder):
    result = []
    for suffix in (".", "evidence", "zero-trace/private", "private", "private/work", "trace/private/work", "work"):
        work = folder / suffix
        if (work / QUEUE).is_file() or (work / "execution/fifo").is_dir():
            result.append(work)
    demo=folder/"private/demo"
    if (not result and not any((folder/p).exists() for p in ("trace.db","trace/private/trace.db","private/trace.db","work/trace.db","progress_state.json"))
            and not demo.is_symlink() and (demo/QUEUE).is_file()):
        result.append(demo)
    return result


def snapshot(root, ledger=None, batch=None, *, use_archive=True):
    choices = discover(root)
    batch = batch or next(iter(choices))
    scope = choices[batch]
    rows, runs, warnings, labels = [], [], [], []
    for directory in workspaces(scope):
        label = directory.relative_to(scope).as_posix() if directory != scope else directory.name
        labels.append(label)
        for enabled, reader, path in [((directory/QUEUE).is_file(), read_queue, directory/QUEUE),
                                      ((directory/"execution/fifo").is_dir(), read_fifo, directory)]:
            if not enabled:
                continue
            try:
                jobs, executions = reader(path, label)
            except (sqlite3.Error, OSError, KeyError, TypeError, ValueError) as exc:
                raise ValueError(f"{label} 队列读取失败") from exc
            rows.extend(jobs)
            runs.extend(executions)
    if not labels:
        warnings.append("历史批次没有队列索引，回执覆盖见字段详情" if (scope/"progress_state.json").is_file() else "当前目录尚无追溯队列，等待首次入队")
    tables = {t for row in rows for t in row["tables"]}
    if not ledger:
        paths=[scope/"trace/private/trace.db",scope/"trace.db",scope/"private/trace.db",scope/"work/trace.db"]
        if labels==["private/demo"]:
            paths.append(scope/"private/demo.db")
        if scope.name in ("work","evidence"):
            paths.extend([scope.parent/"trace.db", scope.parent/"trace/private/trace.db"])
        ledger=next((p for p in paths if p.is_file() and not p.is_symlink()),None)
    archive_scope=None
    if not ledger and use_archive and scope!=root:
        from trace_archive import destination
        candidate=destination(root,scope)
        if candidate.is_file() and not candidate.is_symlink():
            ledger,archive_scope=candidate,(root,scope)
    native,graph,managed=read_ledger(ledger,rows,warnings,archive_scope)
    zero_managed=any(t["source"]=="双零" for t in native)
    legacy=[] if managed and (zero_managed or not (scope/"zero-trace/进度状态.json").is_file()) else list(
        migration_records(scope,rows,warnings,zero_only=managed,skip_zero=zero_managed))
    traces=legacy+native
    edges=get_edges(scope,graph,tables,warnings,traces,managed)
    # Expose only the matched public row ID, never the field contract or its hash.
    progress = scope/"progress_state.json"
    if not managed and progress.is_file() and not progress.is_symlink():
        from dashboard_coverage import coverage
        try:
            records = json.loads(progress.read_bytes())
            if isinstance(records,dict):
                coverage(scope/"evidence", records, traces, edges, root)
        except (OSError, ValueError, KeyError, AttributeError, TypeError):
            warnings.append("回执覆盖范围读取不完整")
    owners = {t.pop("_ref"): t for t in traces if "_ref" in t}
    for i, job in enumerate(rows):
        job.pop("_members", None)
        ref = job.pop("_ref", None)
        columns = job.pop("_columns", [])
        if isinstance(ref, str) and ref in owners:
            owner = owners[ref]
            owner["jobIds"].append(i)
            job["traceRow"] = owner["row"]
            if len(job["tables"]) == 1:
                job["fields"] = [job["tables"][0]+"."+col for col in columns]
    return dict(batch=batch, batches=list(choices), works=labels, jobs=rows, runs=runs, edges=edges, traces=traces,
                warnings=list(dict.fromkeys(warnings)), now=time.time())


def encode(data):
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False).replace("<", "\\u003c")


def run_dashboard(args):
    root = args.work.expanduser().resolve(strict=True)
    db = args.db.expanduser().resolve(strict=True) if args.db else None
    lock = threading.Lock()

    class Dashboard(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.headers.get("Host") not in (f"127.0.0.1:{self.server.server_port}", f"localhost:{self.server.server_port}"):
                return self.send_error(403)
            url = urlsplit(self.path)
            tag = None
            if url.path == "/":
                content, mime = ASSET.read_bytes(), "text/html"
            elif url.path == "/api":
                batch = parse_qs(url.query).get("batch", [None])[0]
                try:
                    with lock:
                        data = snapshot(root, db, batch)
                    now = data.pop("now")
                    content = encode(data).encode()
                    tag = '"' + hashlib.sha256(content).hexdigest() + '"'
                    if self.headers.get("If-None-Match") == tag:
                        self.send_response(304)
                        self.send_header("X-Trace-Time", str(now))
                        self.end_headers()
                        return
                    content = content[:-1] + b',"now":' + str(now).encode() + b'}'
                    mime = "application/json"
                except KeyError:
                    return self.send_error(404)
                except ValueError:
                    return self.send_error(503)
            else:
                return self.send_error(404)
            self.send_response(200)
            self.send_header("Content-Type", mime + "; charset=utf-8")
            if tag:
                self.send_header("ETag", tag)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(content)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'none'; connect-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'")
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", args.port), Dashboard) as server:
        print(f"http://127.0.0.1:{server.server_port}/", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
