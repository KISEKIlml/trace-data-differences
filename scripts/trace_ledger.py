"""Transactional, redacted read model shared by native and migration traces."""
from collections import defaultdict
import json
import re
from pathlib import Path

from trace_plans import IDENT, NAME, sql_tables

SCHEMA="""
CREATE TABLE IF NOT EXISTS trace_views (
    source TEXT, row_id TEXT, revision INTEGER, payload TEXT NOT NULL,
    PRIMARY KEY(source,row_id));
CREATE TABLE IF NOT EXISTS trace_dependencies (
    producer TEXT PRIMARY KEY, edges TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS migration_events (
    revision INTEGER PRIMARY KEY, row_id TEXT NOT NULL, payload TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS migration_by_row ON migration_events(row_id,revision);
CREATE TABLE IF NOT EXISTS migration_jobs (
    env TEXT, name TEXT, receipt TEXT, tables_json TEXT, PRIMARY KEY(env,name));
CREATE TABLE IF NOT EXISTS migration_requests (
    env TEXT, name TEXT, row_id TEXT, PRIMARY KEY(env,name,row_id));
"""


def encode(data):
    return json.dumps(data,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False)


def publish(db,item,revision):
    db.execute("""INSERT INTO trace_views VALUES(?,?,?,?)
        ON CONFLICT(source,row_id) DO UPDATE SET revision=excluded.revision,payload=excluded.payload
        WHERE revision<=excluded.revision AND (payload<>excluded.payload OR revision<>excluded.revision)""",
        (item["source"],item["row"],revision,encode(item)))


def producer_edges(db,key,meta,sql):
    edges=[[name,meta["table"],meta["environment"]+" · "+str(meta["instance"])]
           for name in sql_tables(sql,meta["dialect"]) or []]
    db.execute("INSERT OR IGNORE INTO trace_dependencies VALUES(?,?)",(key,encode(edges)))


def record(row, table, field, partition, source):
    if not NAME.fullmatch(table) or not IDENT.fullmatch(field):
        raise ValueError("invalid field")
    if isinstance(partition, dict):
        partition = " ".join(f"{k}={v}" for k, v in partition.items() if IDENT.fullmatch(k)
                             and re.fullmatch(r"[\d:/ -]+", str(v)))
    # Only display dates from legacy predicates. Never export sample keys or raw conditions.
    dates = list(dict.fromkeys(re.findall(r"\b\d{4}-\d\d-\d\d\b|\b\d{8}\b", partition or "")))
    return dict(row=str(row), table=table.lower(), field=field, dates=dates, source=source,
                first=None, extent=None, status="", checks=[], reads=[], jobIds=[], fieldEdges=[])


def project_report(ident,contract,report):
    from trace import digest
    table, field = report["target"].rsplit(".", 1)
    item = record(ident, table, field, report["partition"], "账本")
    item["_ref"] = digest(contract)
    if report["first"] and report["state"] in ("confirmed_selection", "confirmed_partition"):
        item.update(first=report["first"].rsplit(".", 1)[0].lower(),
                    origin=report["first"], extent=report["state"].split("_")[1])
    elif report["findings"]:
        item["status"] = "多处首差待复核"
    links = defaultdict(set)
    for step in report["steps"]:
        if not step["linked_from_target"]:
            continue
        scope = step["scope"]
        result = step["comparison"]["status"] if step["query_bound"] else "no_readback"
        if step["block"]:
            result = "blocked"
        target = scope["table"].lower()
        column = scope["field"]
        item["checks"].append([target, column, result])
        if not step["as_run"]:
            continue
        for side, profile in step["lineage"].items():
            for edge in profile["inputs"]:
                src, col = edge["table"].lower(), edge["field"]
                # A row-set dependency (*) is not an identified upstream column.
                if not NAME.fullmatch(src) or not IDENT.fullmatch(col):
                    continue
                roles = edge.get("roles") or ["input"]
                pair = (src+"."+col, target+"."+column)
                links[pair].update((side, role) for role in roles)
    item["fieldEdges"] = [[a, b, sorted(roles)] for (a, b), roles in sorted(links.items())]
    item["decision"]=report["state"]
    item["ledger"]=True
    item["reads"]=sorted({t for t,_,state in item['checks'] if state not in ('no_readback','blocked')})
    return item


def publish_report(db,row,report):
    contract=db.execute("SELECT contract FROM fields WHERE id=?",(row,)).fetchone()[0]
    revision=max((s["revision"] for s in report["steps"]),default=0)
    publish(db,project_report(row,contract,report),revision)


def has_views(db):
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='trace_views'").fetchone())


def finish_auto(db,row,report,result):
    revision=max((s["revision"] for s in report["steps"]),default=0)
    current=db.execute("SELECT revision,payload FROM trace_views WHERE source='账本' AND row_id=?",(row,)).fetchone()
    if not current or current[0]!=revision:
        raise ValueError("Trace changed while finalizing")
    item=json.loads(current[1])
    item["decision"]=result["state"]
    if result["state"] in ("blocked","handoff"):
        item.update(first=None,extent=None,status="受阻" if result["state"]=="blocked" else "待分析")
        item.pop("origin",None)
    publish(db,item,revision)
    db.execute("INSERT OR REPLACE INTO local_config VALUES(?,?)",("decision:"+row,encode(dict(revision=revision,result=result))))


def structured_prior(folder, item, doc, read):
    """Trace only explicit references with matching field, original verdict and receipt identity."""
    base=folder.parent.parent
    current=folder.parent.name
    if not re.fullmatch(r"\d{4}-\d\d-\d\d",current):
        return
    evidence=(doc or {}).get("evidence")
    ev=evidence if isinstance(evidence,dict) else {}
    ref=ev.get("previous") or ev.get("prior")
    if isinstance(ref,dict):
        m=re.fullmatch(r"\.\./(\d{4}-\d\d-\d\d)/(work_state|progress_state)\.json",str(ref.get("file")))
        if not m or m[1]>=current:
            return
        key=str(ref.get("row"))
        old=read(base,Path(m[1])/(m[2]+".json")).get(key)
        if not key.isdecimal() or not old or not ref.get("receipts") or not ref.get("reason") or old.get("receipts")!=ref.get("receipts") or old.get("sampleSummary")!=ref.get("reason"):
            return
        if old["table"]!=item["table"] or old["field"]!=item["field"] or old["firstDiffTarget"]!=item["origin"]:
            return
        samples=ev.get("samples") or []
        return dict(batch=m[1],row=key,unbound=bool(samples and not any(x.get("matchedParams") for x in samples)))
    if isinstance(ref,str):
        m=re.fullmatch(r"\.\./\.\./(\d{4}-\d\d-\d\d)/evidence/proof/(\d+)\.json",ref)
        if not m or m[1]>=current:
            return
        old=read(base,Path(m[1])/"evidence/proof"/(m[2]+".json"))
        if (old and old.get("jobs") and old["jobs"]==ev.get("receipts") and old["field"]==item["field"]
                and old["table"]==item["table"] and old["verdict"]==item["origin"]):
            return dict(batch=m[1],row=m[2])
