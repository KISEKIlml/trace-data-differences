"""Write migration evidence once, at execution and publication boundaries.

Only the writer reads batch artifacts. No field-name rules, inferred matches by
query ID, production calls or writes into the batch's original evidence files.
"""
from collections import defaultdict
from contextlib import closing
from hashlib import sha256
from functools import lru_cache
import json
from pathlib import Path
import re
import sqlite3

from target_scope import check, transport_matches
from trace_ledger import encode, publish, record, structured_prior
from trace_plans import NAME, SCAN, WRITE, write_days, plan_edges, projected_columns, spark_plan, sql_tables, walk_columns

DB = "trace/private/trace.db"
QUEUE = "execution/dynamic-onesql/queue.sqlite3"
SIDES = ("alpha","beta")


def load(path, fallback=None):
    if path.is_symlink():
        raise ValueError("Unexpected symbolic link: "+path.name)
    return json.loads(path.read_bytes()) if path.is_file() else fallback


def records(e):
    source=load(e.parent/"source_rows.json",{}).get("rows",[])
    rows={str(r["row"]):r for r in source}
    progress=load(e.parent/"progress_state.json",{})
    for r in progress.values() if isinstance(progress,dict) else progress:
        key=str(r["row"])
        if key in rows and not matches(rows[key],r):
            raise ValueError("Batch contract changed for row "+key)
        rows[key]=r
    return rows


def matches(a,b):
    return all(a.get(k)==b.get(k) for k in ("table","field","part"))


def target_rows(e, requests):
    """The producer owns the field list. No matching by table, column alias or SQL text."""
    targets=load(e/"targets.json",{})
    for req in requests:
        keys=set(map(str,req.trace_rows))
        for name in (req.name,*req.members):
            target=targets.get(name,{})
            if isinstance(target,dict):
                keys.update(map(str,target.get("keys",[])))
                for group in target.get("sets",[]):
                    keys.update(map(str,group))
        for k in sorted(keys):
            yield req.env,req.name,str(k)


def _target(env,name,targets,routes):
    logical=[n for n in targets if routes.get(env,{}).get(n,n)==name]
    if len(logical)>1:
        raise ValueError("目标重试路由不唯一 "+name)
    return targets[logical[0]] if logical else None


def preflight(e,prepared):
    """Check the rendered SQL for each target before any ticket is created."""
    if e.name!="evidence" or not (e/"targets.json").is_file():
        return
    targets=load(e/"targets.json")
    routes=load(e/"retry-routes.json",{})
    rows=records(e)
    for request,names,engine,raw,*_ in prepared:
        if request.trace_ref:
            continue
        sql=json.loads(raw)["execution_sql"]
        for name in names:
            target=_target(request.env,name,targets,routes)
            if target is None:
                continue
            if not isinstance(target,dict) or not (target.get("keys") or target.get("sets")):
                raise ValueError("目标查询缺少字段绑定 "+name)
            keys=list(target.get("keys",[]))
            for g in target.get("sets",[]):
                keys.extend(g)
            for k in keys:
                row=rows.get(str(k))
                reason=check(row,target,sql,engine) if row else "unknown_row"
                if reason:
                    raise ValueError(f"目标查询未入队 · 行 {k} · {request.env} / {name} · {reason}")


def target_issues(e,rows,pairs,routes):
    """Recheck legacy or recovered targets against the actual attempt, not a job label."""
    if not pairs:
        return {}
    targets=load(e/"targets.json",{})
    wanted=defaultdict(list)
    issues={}
    for k,pair in pairs.items():
        if k not in rows:
            continue
        if not isinstance(pair,dict) or not pair.get("job"):
            issues[k]="contract"
            continue
        name=pair["job"]
        ids=pair.get("ids") or []
        if not matches(pair,rows[k]) or len(ids)!=2:
            issues[k]="contract"
            continue
        for side,qid in zip(SIDES,ids):
            actual=routes.get(side,{}).get(name,name)
            wanted[side,actual].append((k,qid,name))
    path=e/QUEUE
    if path.is_file():
        with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True)) as q:
            q.row_factory=sqlite3.Row
            for env,name,job,spec,engine,receipt,plan,batch,qid,parent,original in q.execute("""
                SELECT j.env,j.name,s.id,j.spec,j.engine,j.receipt,b.plan,b.id,b.qid,s.name,s.receipt
                FROM jobs j JOIN jobs s ON s.id=coalesce(j.source,j.id)
                JOIN batches b ON s.batch=b.id AND s.env=b.env AND s.engine=b.engine
                WHERE j.phase='done' AND s.phase='done' AND b.phase='done' AND s.source IS NULL
                  AND j.env=s.env AND j.engine=s.engine AND
                  (j.source IS NULL OR (j.mode IN ('inflight','exact-cache') AND j.signature=s.signature))"""):
                group=wanted.pop((env,name),None)
                if not group:
                    continue
                spec,rec,plan=map(json.loads,(spec,receipt,plan))
                src=json.loads(original)
                shared=(parent==name or ((rec.get("source") or {}).get("job")==parent and src.get("success")
                         and all(src.get(f)==rec.get(f) for f in ("execution","queryId","engine","env","permission",
                                                                  "snapshot","physical_sql_sha256","branch","result_sha256"))))
                ok=(shared and rec.get("execution")==batch and rec.get("queryId")==qid and rec.get("success")
                    and (rec.get("env"),rec.get("job"),rec.get("engine"))==(env,name,engine)
                    and transport_matches(q,spec,rec,plan,job))
                for k,expected,logical in group:
                    target=targets.get(logical)
                    if not ok or not expected or expected!=qid:
                        issues[k]="receipt"
                    elif not target:
                        issues[k]="unbound"
                    else:
                        reason=check(rows[k],target,spec.get("execution_sql",spec["sql"]),engine)
                        if reason:
                            issues[k]=reason
    for group in wanted.values():
        for k,_,_ in group:
            issues[k]="receipt"
    return issues


def register(e,requests):
    if e.name!="evidence" or not requests:
        return
    links=list(target_rows(e,requests))
    if not links and not (e.parent/"source_rows.json").is_file():
        return
    from trace import connect
    rows=records(e)
    if not rows:
        return
    if not (e.parent/DB).exists() and (e.parent/"progress_state.json").is_file():
        sync(e)
    with closing(connect(e.parent/DB)) as db,db:
        db.execute("BEGIN IMMEDIATE")
        marker=db.execute("SELECT value FROM local_config WHERE key='migration_batch'").fetchone()
        if marker and marker[0]!=encode(e.parent.name):
            raise ValueError("Ledger belongs to another batch")
        if not marker:
            db.execute("INSERT INTO local_config VALUES('migration_batch',?)",(encode(e.parent.name),))
            for k,r in rows.items():
                item=record(k,r["table"],r["field"],r.get("part"),"迁移")
                item.update(ledger=True,decision="pending",status="待核查")
                publish(db,item,0)
        for env,name,k in links:
            if k not in rows:
                continue
            db.execute("INSERT OR IGNORE INTO migration_requests VALUES(?,?,?)",(env,name,k))
            old=db.execute("SELECT revision,payload FROM trace_views WHERE source='迁移' AND row_id=?",(k,)).fetchone()
            r=rows[k]
            item=json.loads(old[1]) if old else record(k,r["table"],r["field"],r.get("part"),"迁移")
            if not old:
                item.update(status="待核查",ledger=True,decision="pending")
            links0=item.setdefault("_requests",[])
            if not any(x[:2]==[env,name] for x in links0):
                links0.append([env,name,None])
                publish(db,item,old[0] if old else 0)



def _timestamp(value):
    return isinstance(value,str) and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}GMT",value)


@lru_cache(maxsize=512)
def scan_partitions(path,stamp,size):
    """Bind only exact, unambiguous scan filters. Multiple partitions are not a point read."""
    scans=defaultdict(set)
    for block in re.split(r"(?m)^\(\d+\) ",path.read_text(errors="replace").replace(chr(96),"")):
        scan=SCAN.match(block)
        if not scan:
            continue
        line=re.search(r"^PartitionFilters: (.+)",block,re.M)
        filters=line[1] if line and not re.search(r"\b(?:OR|NOT)\b",line[1],re.I) else ""
        days=set(re.findall(r"\((?:logymd|ds|dt|day)#\d+ = (\d{4}-\d\d-\d\d)\)",filters,re.I))
        scans[scan[1].lower()].add(next(iter(days)) if len(days)==1 else None)
    return {t:next(iter(days)) for t,days in scans.items() if len(days)==1 and None not in days}


class Plans:
    def __init__(self,e):
        self.root=e/"plans"
        self.graph=[]
        self.by_day=defaultdict(set)
        self.index={}
        self.parsed={}
        self.paths={}
        self.references=defaultdict(set)
        self.tasks=defaultdict(set)
        self.history=None
        self.starts={}
        self.invalid=set()
        for index in sorted(self.root.glob("*writers*.json")):
            if index.is_symlink():
                continue
            self.graph.extend(plan_edges(index))
            for entry in load(index):
                if not isinstance(entry,dict) or not entry.get("file") or not entry.get("table"):
                    continue
                path=self._file(entry["file"])
                if not path:
                    continue
                name=str(path.relative_to(self.root.parent.parent.parent.resolve())) if path.is_absolute() and path.is_relative_to(self.root.parent.parent.parent.resolve()) else path.name
                if path.parent==self.root.resolve():
                    name=path.name
                self.paths[name]=path
                table=entry["table"].lower()
                raw=path.read_bytes()
                if entry.get("sha256") and entry["sha256"]!=sha256(raw).hexdigest():
                    self.invalid.add(name)
                    continue
                writes=WRITE.findall(raw.decode(errors="replace").replace(chr(96),""))
                physical=write_days(writes[0]) if len(writes)==1 else set()
                declared=set(entry.get("days") or [])
                if declared and physical and declared!=physical:
                    self.invalid.add(name)
                    continue
                dates=physical or declared or {entry.get("business_date")}
                if name in self.index and self.index[name]!=(table,dates):
                    self.invalid.add(name)
                    continue
                task=entry.get("task") or entry.get("task_id")
                if task:
                    self.tasks[table].add(str(task))
                self.starts[name]=entry.get("start") or entry.get("start_time")
                self.index[name]=(table,dates)
                for day in dates:
                    if day:
                        self.by_day[table,day].add(name)
                identity=(str(entry.get("task_id") or entry.get("task")),
                          str(entry.get("application","")).split("_")[-1],str(entry.get("execution")))
                self.references[identity].add(name)

    def _file(self,filename):
        # Legacy indices carry absolute paths. Rebase only within this project's batch hierarchy.
        path=Path(filename)
        if not path.name.endswith(".plan.txt"):
            return
        if path.name==filename:
            path=self.root.resolve()/filename
        elif path.is_absolute():
            batch=path.parents[2].name if len(path.parents)>2 else ""
            here=self.root.parent.parent
            if (not re.fullmatch(r"\d{4}-\d\d-\d\d",batch) or batch>here.name or here.parent.name!="batches"
                    or path.parent.parts[-2:]!=("evidence","plans")):
                return
            path=here.parent.resolve()/batch/"evidence/plans"/path.name
        else:
            return
        if path.is_file() and path.resolve()==path:
            return path

    def earlier(self,table,day,before):
        """Recover a missing intermediate writer from a prior batch, never by table name alone."""
        here=self.root.parent.parent
        if (not before or here.parent.name!="batches" or not re.fullmatch(r"\d{4}-\d\d-\d\d",here.name)):
            return ()
        tasks=self.tasks.get(table,set())
        if not tasks:
            return ()
        if self.history is None:
            self.history=defaultdict(list)
            for d in sorted(here.parent.iterdir()):
                if d.name>=here.name or not re.fullmatch(r"\d{4}-\d\d-\d\d",d.name) or d.is_symlink():
                    continue
                for idx in (d/"evidence/plans").glob("*writers*.json"):
                    if idx.is_symlink() or idx.resolve()!=idx.absolute():
                        continue
                    for w in load(idx):
                        if isinstance(w,dict) and w.get("table") and w.get("file"):
                            self.history[w["table"].lower()].append((idx.parent,w))
        hits={}
        for folder,w in self.history[table]:
            finish=w.get("finish") or w.get("end_time")
            if (str(w.get("task") or w.get("task_id")) not in tasks or not _timestamp(finish) or finish>=before
                    or (w.get("scheduled") or w.get("business_date"))!=day):
                continue
            path=self._file(str(folder.absolute()/w["file"]))
            if not path or path.parents[2].name>=here.name:
                continue
            data=path.read_bytes()
            digest=sha256(data).hexdigest()
            if w.get("sha256",digest)!=digest or (w.get("days") and set(w["days"])!={day}):
                continue
            writes=WRITE.findall(data.decode(errors="replace").replace(chr(96),""))
            if len(writes)!=1 or write_days(writes[0])!={day}:
                continue
            name=str(path.relative_to(here.parent.resolve()))
            self.paths[name]=path
            self.index[name]=(table,{day})
            self.starts[name]=w.get("start") or w.get("start_time")
            hits[digest]=name
        return list(hits.values()) if len(hits)==1 else ()

    def legacy_files(self,item,entry):
        if len(item["dates"])!=1:
            return []
        date=item["dates"][0]
        files=set()
        for key in re.findall(r"(?<!\d)(\d+)/(\d+)/(\d+)(?!\d)",str(entry.get("receipts",""))):
            hits=self.references.get(key,set())
            if len(hits)!=1:
                continue
            name=next(iter(hits))
            if name not in self.invalid and date in self.index[name][1]:
                files.add(name)
        if not any(self.index[name][0]==item["table"] for name in files):
            return []
        return sorted(files)

    def path(self,item,files):
        day=item["dates"][0] if len(item["dates"])==1 else None
        explicit=defaultdict(set)
        used={}
        missing=set()

        def parse(name,day=day):
            if not isinstance(name,str) or name in self.invalid:
                return None,{},()
            path=self.paths.get(name) or self._file(name)
            if not path:
                return None,{},()
            stat=path.stat()
            stamp=(path,stat.st_mtime_ns,stat.st_size)
            if (name,day) not in self.parsed:
                table,cols,apps=projected_columns(*stamp,day=day,branches=True)
                raw=spark_plan(*stamp)
                self.parsed[name,day]=(table or (raw[0].lower() if raw else None),cols,apps,
                                       sha256(path.read_bytes()).hexdigest())
            table,cols,apps,h=self.parsed[name,day]
            used[name]=h
            return table,cols,apps

        for name in files:
            table,_,_=parse(name)
            if table:
                explicit[table].add(name)

        scopes=defaultdict(set)

        def lookup(table,column):
            options=scopes[table+"."+column]
            days={date for date,_ in options}
            if len(days)>1:
                return [{},{}]
            requested=next(iter(days),day)
            names=explicit.get(table) or self.by_day.get((table,requested),())
            if requested and options:
                names=[n for n in names if requested in self.index.get(n,(None,{requested}))[1]
                       or not any(self.index.get(n,(None,()))[1])]
            archived=False
            if not names and requested and requested!=day and options and all(s for _,s in options):
                names=self.earlier(table,requested,min(s for _,s in options))
                archived=bool(names)
            columns=[]
            for name in sorted(names):
                actual,cols,apps=parse(name,requested)
                registered,dates=self.index.get(name,(actual,[]))
                if (table!=actual or registered!=actual or (any(dates) and requested not in dates) or len(apps)>1):
                    cols={}
                if not cols:
                    missing.add(table)
                values=cols.get(column,set())
                if values:
                    path=self.paths.get(name) or self._file(name)
                    st=path.stat()
                    filters=scan_partitions(path,st.st_mtime_ns,st.st_size)
                    start=self.starts.get(name)
                    output=set()
                    for src,roles in values:
                        source=src.rsplit(".",1)[0]
                        read_day=filters.get(source,requested)
                        if source!=table:
                            scopes[src].add((read_day,start if _timestamp(start) and source in filters else ""))
                        if archived:
                            roles+=("prior_plan",)
                        if read_day!=requested:
                            roles+=("scan_date",)
                            item.setdefault("scanDates",{})[src]=read_day
                        output.add((src,roles))
                    columns.append({column:output})
                else:
                    columns.append({})
            return columns

        gaps={}
        edges=list(walk_columns(item,lookup,gaps,scoped=True))
        item["pathStops"]=gaps
        return edges,used,sorted(missing)


def packed_inputs(sql,engine):
    """Only a unique, literal job_key identifies a branch of a packed read."""
    from sqlglot import exp, parse_one
    from sqlglot.errors import SqlglotError
    try:
        tree=parse_one(sql,read=engine.lower())
        if not isinstance(tree,exp.Union) or any(u.args.get("distinct") for u in tree.find_all(exp.Union)):
            return {}
        result={}
        for arm in tree.flatten():
            if not isinstance(arm,exp.Select):
                return {}
            labels=[p.this for p in arm.expressions if isinstance(p,exp.Alias) and p.alias.lower()=="job_key"]
            # UNION maps columns by position. The packer emits job_key first.
            if (len(labels)!=1 or arm.expressions[0].this is not labels[0]
                    or not labels[0].is_string or labels[0].this in result):
                return {}
            result[labels[0].this]=sorted({".".join(p.name for p in t.parts).lower()
                for t in arm.find_all(exp.Table) if t.db and isinstance(t.this,exp.Identifier)})
        return result
    except (SqlglotError, ValueError, RecursionError):
        return {}


def packed_bindings(e,receipt,spec):
    """Reproduce the split from the hashed parent. Never inherit its entire read set."""
    from trace_sql import split_pack
    name,env=receipt["job"],receipt["env"]
    if env not in SIDES or not re.fullmatch(r"[\w.-]+",name):
        return {}
    query=spec.get("execution_sql",spec["sql"])
    if sha256(query.encode()).hexdigest()!=receipt.get("physical_sql_sha256"):
        return {}
    inputs=packed_inputs(query,receipt["engine"])
    members=receipt["branch"]["members"]
    if len(inputs)!=len(members) or not inputs or set(inputs)!=set(members) or set(members)!=set(spec.get("members",[])):
        return {}
    path=e/"sql"/f"{name}.{env}.json"
    if path.is_symlink() or not path.is_file():
        return {}
    raw=path.read_bytes()
    if sha256(raw).hexdigest()!=receipt.get("result_sha256"):
        return {}
    try:
        parts=split_pack(members,json.loads(raw))
        return {key:(inputs[key],sha256((encode(rows)+"\n").encode()).hexdigest()) for key,rows in parts.items()}
    except (KeyError,ValueError,TypeError,AttributeError):
        return {}


def queue_index(e,bindings=None):
    path=e/QUEUE
    jobs={}
    if not path.is_file():
        return jobs
    with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True)) as q:
        q.execute("PRAGMA query_only=ON")
        for env,name,raw,spec,engine in q.execute("SELECT env,name,receipt,spec,engine FROM jobs"):
            s=json.loads(spec)
            if bindings is not None and not s.get("trace_ref"):
                from types import SimpleNamespace
                bindings.append(SimpleNamespace(name=name,env=env,trace_rows=s.get("trace_rows",[]),members=s.get("members",[])))
            if not raw:
                continue
            receipt=json.loads(raw)
            if (receipt.get("job"),receipt.get("env"),receipt.get("engine"))!=(name,env,engine):
                continue
            tables=s["read_tables"] if "read_tables" in s else sql_tables(s.get("execution_sql",s["sql"]),engine)
            jobs[env,name]=(receipt,tables or [])
            if receipt.get("kind")=="packed" and receipt.get("success"):
                inputs=packed_bindings(e,receipt,s)
                for branch in receipt["branch"]["members"]:
                    if branch not in s.get("members",[]) or not re.fullmatch(r"[\w.-]+",branch):
                        continue
                    child=load(e/"execution/dynamic-onesql/receipts"/env/(branch+".json"),{})
                    if (child.get("job")==branch and child.get("env")==env and child.get("engine")==engine
                            and child.get("queryId")==receipt["queryId"] and child.get("execution")==receipt["execution"]
                            and child.get("branch")=={"job_key":branch}):
                        names,digest=inputs.get(branch,([],None))
                        if (digest and child.get("result_sha256")==digest and
                                child.get("physical_sql_sha256")==receipt.get("physical_sql_sha256")):
                            jobs[env,branch]=(child,names)
    return jobs


def inventory(db,e):
    bindings=[]
    jobs=queue_index(e,bindings)
    # Recover the enqueue/ledger boundary after interruption, without resubmission.
    db.executemany("INSERT OR IGNORE INTO migration_requests VALUES(?,?,?)",target_rows(e,bindings))
    for (env,name),(receipt,tables) in jobs.items():
        db.execute("""INSERT INTO migration_jobs VALUES(?,?,?,?)
                      ON CONFLICT(env,name) DO UPDATE SET receipt=excluded.receipt,tables_json=excluded.tables_json
                      WHERE receipt<>excluded.receipt OR tables_json<>excluded.tables_json""",
                   (env,name,encode(receipt),encode(tables)))
    return jobs


def project(e,r,pair,doc,plans,jobs,requests,routes,issue=None):
    k=str(r["row"])
    if issue:
        pair={}
    item=record(k,r["table"],r["field"],r.get("part"),"迁移")
    item.update(ledger=True,status=r.get("status","待核查"),decision="pending")
    origin=r.get("firstDiffTarget") or ""
    conflict=bool(issue)
    if issue:
        item['targetIssue']=issue
    if pair and not matches(pair,r):
        conflict=True
        pair={}
    if doc and (not matches(doc,r) or str(doc.get("row"))!=k or doc.get("verdict")!=origin):
        conflict=True
        doc={}
    edges,plans_used,unresolved=plans.path(item,doc.get("production",[]))
    item["fieldEdges"]=edges
    item["unresolvedPlans"]=unresolved
    links={(env,name):None for env,name in requests}
    reads=defaultdict(set)
    paired={}
    attached={}
    gaps={pair.get('job')} if issue else set()
    denied=False

    def bind(name,ids,required_table=None):
        nonlocal denied
        if not name or not isinstance(ids,dict):
            return False
        parts={}
        for env in SIDES:
            actual=routes.get(env,{}).get(name,name)
            qid=ids.get(env)
            rec,tables=jobs.get((env,actual),({},[]))
            if (not qid or rec.get("queryId")!=qid or not rec.get("success") or not rec.get("result_sha256")
                    or (required_table and required_table not in tables)):
                gaps.add(name)
                denied|=bool(re.search(r"403|PERMISSION_DENIED",str(rec.get("error",""))))
                continue
            links[env,actual]=qid
            reads[env].update(tables)
            parts[env]=set(tables)
            attached[env+"/"+actual]=[qid,rec.get("result_sha256"),rec.get("physical_sql_sha256")]
        if len(parts)!=2:
            return False
        paired[name]=parts[SIDES[0]] & parts[SIDES[1]]
        return True

    if pair and not issue and len(pair.get("ids",[]))==2 and bind(pair.get("job"),dict(zip(SIDES,pair["ids"])),item["table"]):
        state={"diff":"different","fixed":"equal","empty":"equal","tail":"tail"}.get(pair.get("verdict"))
        if state:
            item["checks"].append([item["table"],item["field"],state])
            item["decision"]=state
            if state!="different" and NAME.fullmatch(origin):
                conflict=True
    for name,ids in doc.get("jobs",{}).items():
        bind(name,ids)
    for env,name in list(links):
        receipt,_=jobs.get((env,name),({},[]))
        if receipt.get("queryId") and not links[env,name]:
            links[env,name]=receipt["queryId"]
        if receipt.get("success") is False:
            denied|=bool(re.search(r"403|PERMISSION_DENIED",str(receipt.get("error",""))))
            gaps.add(name)
    item["_requests"]=[[env,name,qid] for (env,name),qid in sorted(links.items())]
    item["reads"]=sorted(set().union(*reads.values()))
    if conflict:
        item.update(status="记录不一致，待复核",decision="conflict")
    elif r.get("status")=="✅ 已完成" and NAME.fullmatch(origin):
        item.update(first=origin.rsplit(".",1)[0].lower() if origin.count(".")==2 else origin.lower(),
                    origin=origin,extent="registered",decision="registered")
        if re.fullmatch(r"[\w -]{1,32}",r.get("firstDiffLayer") or ""):
            item["firstLayer"]=r["firstDiffLayer"]
        item["otherOrigins"]=[v for v in r.get("additionalFirstDiffTargets",[]) if NAME.fullmatch(v)]
    if gaps or denied:
        item["receiptGaps"]=len(gaps)
    if item["first"]:
        upstream={s.lower() for s,t,_ in plans.graph if t.lower()==item["first"]}-{item["first"],item["table"]}
        both=set.intersection(*(reads[s] for s in SIDES))
        item["coverage"]=dict(both=sorted(both),single=sorted(set.union(*(reads[s] for s in SIDES))-both),
            direct=sorted(upstream & both),known=len(upstream),missing=sorted(upstream-both),identical=[],
            unpaired=sorted(both-set().union(*paired.values())),structured=bool(doc.get("evidence")),
            hasPlans=bool(plans_used),pairs=len(paired),restricted=denied)
    payload=dict(contract={f:r.get(f) for f in ("row","table","field","part")},status=item["status"],
                 decision=item["decision"],target=pair,proof=doc,plans=plans_used,receipts=attached,
                 requests=item["_requests"],edges=edges,checks=item["checks"],origin=item.get("origin"),
                 otherOrigins=item.get("otherOrigins",[]))
    return item,payload


def bind_history(e,k,rows,projections,plans):
    """Historical reads are separate from this batch's comparisons and query count."""
    item,event=projections[k]
    doc=event["proof"]
    ev=doc.get("evidence")
    if not isinstance(ev,dict):
        return
    cv=item["coverage"]
    parents={s.lower() for s,t,_ in plans.graph if t.lower()==item["first"]}-{item["first"],item["table"]}
    source=str(ev.get("sourceSheetRow"))
    old=rows.get(source)
    if (old and source!=k and old.get("table")!=item["table"] and old.get("field")==item["field"]
            and old.get("part") and old["part"]==rows[k]["part"] and old.get("receipts")
            and old["receipts"]==ev.get("sourceReceipts") and old.get("sampleSummary")
            and old["sampleSummary"]==ev.get("sourceProof")):
        src=projections[source][0]
        if src.get("origin")==item["origin"]:
            ref=src["coverage"]
            tables=set(ref["both"])-set(ref["unpaired"])
            cv["source"]=dict(row=source,tables=sorted(tables),direct=sorted(parents & tables))

    def safe_read(base,relative):
        path=base/relative
        return load(path,{}) if path.resolve()==base.resolve()/relative else {}
    try:
        prior=structured_prior(e,item,doc,safe_read)
    except (ValueError,KeyError,AttributeError,OSError,TypeError):
        prior=None
    if not prior:
        return
    cv["prior"]=prior
    path=e.parent.parent/prior["batch"]/DB
    if prior.get("unbound") or not path.is_file() or path.resolve()!=path:
        return
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as previous:
        if not previous.execute("SELECT 1 FROM sqlite_master WHERE name='migration_events'").fetchone():
            return
        head=previous.execute("SELECT payload FROM migration_events WHERE row_id=? ORDER BY revision DESC LIMIT 1",
                              (prior["row"],)).fetchone()
        if head:
            old=json.loads(head[0])
            if (old.get("origin")==item["origin"] and old["contract"]["table"]==item["table"]
                    and old["contract"]["field"]==item["field"] and old.get("proof")
                    and old["proof"]==safe_read(e.parent.parent,Path(prior["batch"])/"evidence/proof"/(prior["row"]+".json"))):
                coverage=old.get("coverage",{})
                prior["direct"]=sorted(parents.intersection(coverage.get("both",[]))-set(coverage.get("unpaired",[])))



def sync_zero(work):
    """Keep double-zero checks in a separate namespace, even for a shared sheet row."""
    from trace import connect
    zero=work.parent
    batch=zero.parent
    raw=load(zero/"进度状态.json")
    jobs=queue_index(work)
    changed=0
    with closing(connect(batch/DB)) as db,db:
        db.execute("BEGIN IMMEDIATE")
        for key,r in raw.items():
            k=str(r.get("row",key))
            item=record(k,r["table"],r["field"],r.get("scope"),"双零")
            item.update(ledger=True,decision="zero",status=r.get("status",""))
            refs=[]
            receipts={}
            tables=set()
            for path in r.get("query_refs",[]):
                m=re.fullmatch(r"private/execution/dynamic-onesql/receipts/([\w.-]+)/([\w.-]+)\.json",path)
                if not m or m.groups() not in jobs:
                    continue
                receipt,inputs=jobs[m.groups()]
                receipts[path]=receipt
                refs.append([*m.groups(),receipt.get("queryId")])
                if receipt.get("success"):
                    tables.update(inputs)
            item.update(_requests=refs,reads=sorted(tables))
            event=encode(dict(registration=r,receipts=receipts))
            ident="zero/"+k
            old=db.execute("SELECT revision,payload FROM migration_events WHERE row_id=? ORDER BY revision DESC LIMIT 1",(ident,)).fetchone()
            if old and event==old[1]:
                rev=old[0]
            else:
                rev=db.execute("INSERT INTO migration_events(row_id,payload) VALUES(?,?)",(ident,event)).lastrowid
                changed+=1
            publish(db,item,rev)
    return {"fields":len(raw),"changed":changed}


def replay_status(item,event,replayed):
    """Compare a trusted producer's fresh replay with the bound proof, never with a status string."""
    proof=event["proof"]
    if (item["decision"]!="registered" or item.get("receiptGaps") or item.get("targetIssue")
            or not event["receipts"] or proof.get("additionalFirstDiffTargets",[])!=item["otherOrigins"]
            or not proof.get("evidence") or not proof.get("jobs") or not isinstance(replayed,dict)
            or event["target"].get("verdict")!="diff" or proof.get("target")!=event["target"]
            or not {item["table"],item["first"]}.issubset(item["coverage"]["both"])
            or any(x not in item["coverage"]["both"] for x in
                   (".".join(s.split(".")[:2]) for s in item["otherOrigins"]))):
        raise ValueError("Incomplete migration replay: "+item["row"])
    # A changed conclusion, scope, sample or branch must never count as a replay.
    differences={k for k in proof.keys()|replayed.keys() if
                 k not in proof or k not in replayed or encode(proof[k])!=encode(replayed[k])}
    if differences-{"production","reason","jobs"}:
        raise ValueError("Migration replay differs: "+item["row"])
    return {"matched":not differences,"changed":sorted(differences)}


def check_replay_files(e,event,cache):
    # Only verify files when accepting a new replay. Subsequent dashboard reads
    # use the stored event, even if the producer has archived its working files.
    for key,(qid,result_hash,sql_hash) in event["receipts"].items():
        env,name=key.split("/",1)
        if env not in SIDES or not re.fullmatch(r"[\w.-]+",name):
            raise ValueError("Invalid replay job")
        receipt=load(e/"execution/dynamic-onesql/receipts"/env/(name+".json"),{})
        run=str(receipt.get("execution"))
        if (not run.isdecimal() or receipt.get("queryId")!=qid or not receipt.get("success")
                or receipt.get("result_sha256")!=result_hash or receipt.get("physical_sql_sha256")!=sql_hash
                or receipt.get("job")!=name or receipt.get("env")!=env):
            raise ValueError("Missing replay receipt")
        for path,expected in ((e/"sql"/f"{name}.{env}.json",result_hash),
                              (e/"execution/dynamic-onesql/runs"/run/"query.sql",sql_hash)):
            if path not in cache:
                if path.resolve()!=path:
                    raise ValueError("Unexpected replay file")
                cache[path]=sha256(path.read_bytes()).hexdigest()
            if not expected or cache[path]!=expected:
                raise ValueError("Replay input changed")


def sync(e,*,jobs_only=False,replays=None):
    """Idempotent replay after a crash. Never writes or resubmits a queue request."""
    from trace import connect
    e=Path(e).resolve()
    if replays and (jobs_only or e.name!="evidence"):
        raise ValueError("Replay requires migration evidence")
    if e.name=="private" and e.parent.name=="zero-trace":
        return sync_zero(e)
    if e.name!="evidence":
        raise ValueError("Expected a batch evidence directory")
    with closing(connect(e.parent/DB)) as db,db:
        db.execute("BEGIN IMMEDIATE")
        jobs=inventory(db,e)
        if jobs_only:
            return {"jobs":len(jobs)}
        rows=records(e)
        if replays and replays.keys()-rows.keys():
            raise ValueError("Unknown replay row")
        verified_files={}
        persisted={key for key, in db.execute("SELECT row_id FROM trace_views WHERE source='迁移'")}
        if persisted-rows.keys():
            raise ValueError("Incomplete batch input, preserving committed rows")
        if not rows:
            return {"jobs":len(jobs),"fields":0}
        marker=encode(e.parent.name)
        db.execute("INSERT OR IGNORE INTO local_config VALUES('migration_batch',?)",(marker,))
        if db.execute("SELECT value FROM local_config WHERE key='migration_batch'").fetchone()[0]!=marker:
            raise ValueError("Ledger belongs to another batch")
        pairs=load(e/"pairs.json",{})
        plans=Plans(e)
        routes=load(e/"retry-routes.json",{})
        requests=defaultdict(list)
        for env,name,key in db.execute("SELECT env,name,row_id FROM migration_requests"):
            requests[key].append((env,name))
        db.execute("INSERT OR REPLACE INTO trace_dependencies VALUES('migration',?)",(encode(plans.graph),))
        issues=target_issues(e,rows,pairs,routes)
        projections={}
        for k,r in rows.items():
            if not k.isdecimal():
                raise ValueError("Invalid migration row")
            proof=load(e/"proof"/(k+".json"),{}) if r.get("firstDiffTarget") else {}
            projections[k]=project(e,r,pairs.get(k,{}),proof,plans,jobs,requests[k],routes,issues.get(k))

        changed=0
        for k,(item,event) in projections.items():
            if item["first"]:
                bind_history(e,k,rows,projections,plans)
                event["coverage"]=item["coverage"]
            event["pathStops"]=item["pathStops"]
            event["scanDates"]=item.get("scanDates",{})
            if k in issues:
                event["targetIssue"]=issues[k]
            previous=db.execute("SELECT revision,payload FROM migration_events WHERE row_id=? ORDER BY revision DESC LIMIT 1",(k,)).fetchone()
            old=json.loads(previous[1]) if previous else {}
            if previous and not matches(event["contract"],old["contract"]):
                raise ValueError("Use a new row ID for a different field or partition")
            # Do not infer a replay from proof presence. Keep a prior result only
            # while its complete event (including receipt and plan hashes) is unchanged.
            saved=old.pop("ruleReplay",None)
            if replays and k in replays:
                replay=replay_status(item,event,replays[k])
                check_replay_files(e,event,verified_files)
            else:
                replay=saved if saved and encode(old)==encode(event) else None
            if replay:
                item["ruleReplay"]=event["ruleReplay"]=replay
            raw=encode(event)
            if previous and previous[1]==raw:
                revision=previous[0]
            else:
                revision=db.execute("INSERT INTO migration_events(row_id,payload) VALUES(?,?)",(k,raw)).lastrowid
                changed+=1
            publish(db,item,revision)
        return {"fields":len(rows),"jobs":len(jobs),"changed":changed,"target_issues":issues}
