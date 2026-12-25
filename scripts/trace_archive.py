"""Offline archive import. Compatibility files are never modified by this command."""
from hashlib import sha256
from pathlib import Path
import json
import os
import tempfile
from contextlib import closing

from migration_ledger import Plans, load
from trace_ledger import encode, publish


def destination(root,scope):
    return root/"trace/private/history"/(scope.name+".db")


def stamp(root,scope):
    """Detect new, replaced and deleted inputs, including references into earlier batches."""
    digest=sha256()
    folders={root/"evidence/upstream-reviews",root/"evidence/retest-archive/sql",root/"cache/trace-archive",
             root/"cache/sql",root/"cache/queries",scope/"evidence/plans",scope/"evidence/execution/fifo"}
    folders.add(scope/"zero-trace")
    folders.add(scope/"evidence")
    previous=[scope]
    if scope.parent==root/"batches":
        previous=[d for d in scope.parent.iterdir() if d.name<=scope.name and d.is_dir() and not d.is_symlink()]
    for batch in previous:
        folders.add(batch)
        for suffix in ("","plans","proof","sql","queries","execution","execution/dynamic-onesql/receipts/alpha",
                       "execution/dynamic-onesql/receipts/beta"):
            folders.add(batch/"evidence"/suffix)
    for folder in sorted(folders):
        if not folder.is_dir() or folder.is_symlink():
            continue
        digest.update(os.fsencode(folder.relative_to(root)))
        with os.scandir(folder) as files:
            for f in sorted(files,key=lambda x:x.name):
                if f.name.endswith((".json",".plan.txt",".sql",".log")):
                    stat=f.stat(follow_symlinks=False)
                    digest.update(os.fsencode(f.name))
                    digest.update(f"/{stat.st_ino}/{stat.st_size}/{stat.st_mtime_ns}/{stat.st_ctime_ns}".encode())
    return digest.hexdigest()


def job_stamp(jobs):
    return sha256(encode([[j[k] for k in ("work","env","name","qid","state","tables")] for j in jobs]).encode()).hexdigest()


def current(root,scope,db,jobs):
    values=dict(db.execute("SELECT key,value FROM local_config WHERE key LIKE 'archive_%'"))
    return values.get("archive_jobs")==job_stamp(jobs) and values.get("archive_files")==stamp(root,scope)


def archive_reviews(folder,rows,plans,replays):
    """Compare trusted offline producer outputs to the original, scoped inputs."""
    from migration_ledger import (check_replay_files, project, queue_index, replay_status,
                                  target_issues)
    if replays.keys()-rows.keys():
        raise ValueError("Unknown archived replay row")
    pairs=load(folder/"pairs.json",{})
    routes=load(folder/"retry-routes.json",{})
    issues=target_issues(folder,rows,pairs,routes)
    jobs=queue_index(folder)
    results={}
    verified={}
    for k,replayed in replays.items():
        if not k.isdecimal():
            raise ValueError("Invalid replay row")
        doc=load(folder/"proof"/(k+".json"),{})
        item,event=project(folder,rows[k],pairs.get(k,{}),doc,plans,jobs,[],routes,issues.get(k))
        if item["decision"]!="registered" or not doc or item.get("targetIssue"):
            results[k]={"replayIssue":"scope"}
            continue
        try:
            check_replay_files(folder,event,verified)
        except (OSError,ValueError):
            results[k]={"replayIssue":"receipt"}
            continue
        if item.get("receiptGaps") or item["first"] not in item["coverage"]["both"]:
            results[k]={"replayIssue":"unbound"}
            continue
        try:
            result=replay_status(item,event,replayed)
        except ValueError:
            results[k]={"replayIssue":"mismatch"}
            continue
        results[k]={"ruleReplay":result}
    return results


def existing_reviews(file,root,scope,jobs):
    """Reuse verified results only for the same archive inputs and queue."""
    from dashboard import readonly
    if not file.is_file() or file.is_symlink():
        return {}
    with readonly(file) as db:
        if not current(root,scope,db,jobs):
            return {}
        return {key:{k:v[k] for k in ("ruleReplay","replayIssue") if k in v}
                for key,raw in db.execute("SELECT row_id,payload FROM trace_views WHERE source='迁移'")
                if (v:=json.loads(raw)).get("ruleReplay") or v.get("replayIssue")}


def archive(root,which=None,*,replays=None):
    from dashboard import discover,snapshot
    from trace import connect
    root=root.resolve()
    if replays is not None and not which:
        raise ValueError("Replay requires a single archive batch")
    choices=discover(root)
    if which and which not in choices:
        raise ValueError("Unknown batch")
    report={}
    for key,scope in choices.items():
        if which and which!=key or not (scope/"progress_state.json").is_file():
            continue
        if any((scope/p).is_file() for p in ("trace/private/trace.db","trace.db","private/trace.db")):
            continue
        initial=stamp(root,scope)
        data=snapshot(root,None,key,use_archive=False)
        jobs=data["jobs"]
        if any(j["state"] not in ("done","failed") for j in jobs):
            report[key]="live"
            continue
        if any("读取不完整" in s or "无法识别" in s for s in data["warnings"]):
            raise ValueError("Incomplete legacy input: "+key)
        file=destination(root,scope)
        file.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
        folder=scope/"evidence"
        plans=Plans(folder)
        rows=load(scope/"progress_state.json")
        reviews=existing_reviews(file,root,scope,jobs)
        if replays:
            by_id={str(row["row"]):row for row in (rows.values() if isinstance(rows,dict) else rows)}
            reviews.update(archive_reviews(folder,by_id,plans,replays))
        count=0
        zeros=load(scope/"zero-trace/进度状态.json",{})
        with tempfile.TemporaryDirectory(dir=file.parent) as tmp:
            temp=Path(tmp)/"new.db"
            with closing(connect(temp)) as db,db:
                db.execute("BEGIN IMMEDIATE")
                db.executemany("INSERT INTO local_config VALUES(?,?)",[
                    ("migration_batch",encode(scope.name)),("archive_jobs",job_stamp(jobs)),("archive_files",initial)])
                graph=[[a,b,v] for a,b,refs in data["edges"] for v in refs]
                db.execute("INSERT INTO trace_dependencies VALUES('migration',?)",(encode(graph),))
                for item in data["traces"]:
                    k=item["row"]
                    if item["source"]=="双零":
                        entry=zeros[k]
                        rev=db.execute("INSERT INTO migration_events(row_id,payload) VALUES(?,?)",
                                       ("zero/"+k,encode(dict(registration=entry)))).lastrowid
                        item.update(ledger=True,archived=True,decision="zero")
                        publish(db,item,rev)
                        continue
                    entry=rows[k] if isinstance(rows,dict) else next(r for r in rows if str(r["row"])==k)
                    doc=load(folder/"proof"/(k+".json"),{}) if k.isdecimal() else {}
                    sources={}
                    files=doc["production"] if item.get("coverage",{}).get("hasPlans") and doc else []
                    if not files and item.get("first") and not doc:
                        files=plans.legacy_files(item,entry)
                    if files:
                        edges,sources,_=plans.path(item,files)
                        # The scoped walk supersedes the legacy same-day projection.
                        item["fieldEdges"]=edges
                    event=dict(contract={f:entry.get(f) for f in ("row","table","field","part")},
                               registration=entry,proof=doc,plans=sources,origin=item.get("origin"),
                               coverage=item.get("coverage"),edges=item["fieldEdges"],checks=item["checks"])
                    receipt_keys=[[jobs[i][f] for f in ("work","env","name","qid")] for i in item["jobIds"]]
                    event["requests"]=receipt_keys
                    if item.get("first") and k in reviews:
                        event.update(reviews[k])
                        item.update(reviews[k])
                    rev=db.execute("INSERT INTO migration_events(row_id,payload) VALUES(?,?)",(k,encode(event))).lastrowid
                    item.update(ledger=True,archived=True,decision=item.get("decision") or ("registered" if item.get("first") else "historical"))
                    publish(db,item,rev)
                    count+=1
                if count!=len(rows) or stamp(root,scope)!=initial:
                    raise ValueError("Incomplete or changing batch, retained existing index: "+key)
            os.replace(temp,file)
        report[key]=count
    return report
