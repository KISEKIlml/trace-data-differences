"""Evidence inventory. Job membership and table reads do not prove a field comparison."""
from collections import defaultdict
from functools import lru_cache
from hashlib import sha256
from pathlib import Path
import json
import re

QID = re.compile(r'(?<![\da-zA-Z])(?:[0-9a-f]{32}|\d{8}_\d{6}_\d{5}_[a-z0-9]{5})(?![a-zA-Z\d])')
ENVS = ("alpha","beta")


def query_tables(s):
    s = re.sub(r"(?s)'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/"," ",s.lower()).replace(chr(96),'').replace('"','')
    return set(re.findall(r'\b(?:from|join)\s+(?:\w+\.)?(\w+\.\w+)\b',s))


def _stamp(file):
    if not file.is_file() or file.is_symlink():
        return None
    s = file.stat()
    return s.st_mtime_ns, s.st_size


@lru_cache(maxsize=16384)
def _read(log, sql, result, receipt, stamps):
    ids = QID.findall(log.read_text(errors="replace"))
    if not ids or stamps[2][1] < 2:
        return
    qid = ids[-1]
    raw = result.read_bytes()
    job,env,_ = log.name.rsplit(".",2)
    if stamps[3]:
        rec = json.loads(receipt.read_bytes())
        if not (rec.get("success") and rec.get("job")==job and rec.get("env")==env
                and rec.get("queryId")==qid and rec.get("result_sha256")==sha256(raw).hexdigest()):
            return
    if not raw.lstrip().startswith(b"[") or not raw.rstrip().endswith(b"]"):
        return
    tables = query_tables(sql.read_text(errors="replace"))
    # Equal hashes are sufficient for byte equality only. Non-matching hashes do not imply business differences.
    return qid,tables,sha256(raw).digest()


def job_result(folder,job,env):
    log=folder/f"{job}.{env}.log"
    receipt=folder.parent/"execution/dynamic-onesql/receipts"/env/(job+".json")
    sql=next((p for p in (log.with_suffix(".sql"),folder/(job+".sql"),folder/f"{job}.{env}.presto.sql")
              if _stamp(p)),None)
    if not sql or receipt.is_symlink():
        return
    files=(log,sql,log.with_suffix(".json"),receipt)
    stamps=tuple(map(_stamp,files))
    if all(stamps[:3]):
        return _read(*files,stamps)


def files_index(roots):
    index = defaultdict(list)
    pairs = defaultdict(dict)
    for folder in roots:
        if not folder.is_dir() or folder.is_symlink():
            continue
        for log in sorted(folder.glob("*.log")):
            m = re.fullmatch(r"([\w.-]+)\.(alpha|beta)\.log",log.name)
            if not m:
                continue
            job,env=m.groups()
            try:
                entry=job_result(folder,job,env)
                if entry:
                    index[entry[0]].append((folder,job,env))
                    pairs[folder,job][env]=entry
            except (OSError,ValueError,AttributeError):
                continue
    return index,pairs


def bind(r,doc,index,pairs,recovered=None):
    linked=defaultdict(set)
    def select(qid, label, side=None):
        keys=[v for v in index.get(qid,()) if not side or side==v[2]]
        names=[v for v in keys if re.search(r'(?<![\w.-])'+re.escape(v[1])+r'(?![\w.-])',label)]
        if not names and side:
            names=[v for v in keys if v[1].startswith(label+"-") or v[1].endswith("-"+label)]
        for folder,job,env in names if len(names)==1 else keys if len(keys)==1 and not side else []:
            linked[folder,job].add(env)
    if doc:
        for name,refs in doc["jobs"].items():
            if not isinstance(refs,dict):continue
            for env,qid in refs.items():
                if not isinstance(qid,str):continue
                select(qid,name,env)
    text=str(r.get("receipts") or "")
    for m in QID.finditer(text):
        label=re.split('[；;\n]',text[:m.start()])[-1]
        select(m[0],label)
    sides={env:set() for env in ENVS}
    reads,identical={},set()
    for k,envs in linked.items():
        if len(envs)==1 and not doc and re.search(r'(?<![\w.-])'+re.escape(k[1])+r'(?![\w.-])',text):
            try:
                if _branch(*k,pairs[k],pairs):
                    envs.update(ENVS)
                    if recovered is not None:
                        recovered[k[1]]=sorted(pairs[k]["alpha"][1])
            except (OSError,ValueError,KeyError,TypeError,AttributeError):
                pass
        for env in envs:
            sides[env].update(pairs[k][env][1])
        if len(envs)==2:
            a,v=[pairs[k][env] for env in ENVS]
            common=a[1]&v[1]
            reads[k[1]]=sorted(common)
            if a[2]==v[2] and len(a[1])==len(v[1])==1:
                identical.update(common)
    a,v=sides.values()
    return reads,sorted(a^v),sorted(a&v),sorted(identical)



@lru_cache(maxsize=80)
def _json(path, stamp):
    return json.loads(path.read_bytes())


def _local(root, relative):
    file = root / relative
    stamp = _stamp(file)
    if not stamp or file.resolve()!=root.resolve()/relative:
        return {}
    return _json(file, stamp)


def prior_link(folder, row, item, doc):
    from trace_ledger import structured_prior
    evidence=(doc or {}).get("evidence")
    if isinstance(evidence,dict) and (evidence.get("previous") or evidence.get("prior")):
        return structured_prior(folder,item,doc,_local)
    base=folder.parent.parent
    current=folder.parent.name
    if not re.fullmatch(r"\d{4}-\d\d-\d\d",current):
        return
    text=row.get("receipts","")
    proof=re.search(r"(?<![\w.-])(historic-ab|ab-carry\d+)\.proof\.json",text)
    prev=re.search(r"\.\./(\d{4}-\d\d-\d\d)/progress_state\.json",text)
    if not proof or not prev or prev[1]>=current:
        return
    archived=_local(base,Path(current)/"evidence"/proof[0])
    ledger=_local(base,Path(prev[1])/"progress_state.json")
    for key,entry in archived.items():
        if not key.isdecimal() or not entry.get("keys"):
            continue
        previous=str(entry.get("source",key))
        old=ledger.get(previous)
        if (old and old.get("receipts") and entry.get("receipts")==old["receipts"]
                and old["field"]==item["field"] and old["firstDiffTarget"]==item["origin"]
                and entry.get("first",item["origin"])==item["origin"]):
            return dict(batch=prev[1],row=previous)



def _branch(folder, job, pair, pairs):
    """Rejoin a legacy split only if both archived parents independently reproduce this branch."""
    if set(pair)!=set(ENVS) or pair["alpha"][1]!=pair["beta"][1]:
        return False
    sql=folder/(job+".sql")
    if not _stamp(sql) or any((folder/f"{job}.{s}.sql").exists() for s in ENVS):
        return False
    body=sql.read_text().strip().rstrip(";")
    names=set()
    for side in ENVS:
        log=(folder/f"{job}.{side}.log").read_text()
        m=re.fullmatch(r"Derived from ([\w.-]+)\s+queryId:\s*(\w+)\s*",log)
        if not m or (folder,m[1]) not in pairs:
            return False
        parent=m[1]
        names.add(parent)
        entry=pairs[folder,parent].get(side)
        if not entry or entry[0]!=pair[side][0] or entry[0]!=m[2]:
            return False
        p=folder/f"{parent}.{side}.sql"
        if not p.exists():
            p=folder/(parent+".sql")
        if not _stamp(p):
            return False
        arms=re.split(r"(?i)\bselect\s+'([\w.-]+)'\s+(?:as\s+)?job_key\b",p.read_text())
        matches=[arm for key,arm in zip(arms[1::2],arms[2::2]) if key==job]
        if len(matches)!=1 or not re.search(r"(?i:\bfrom)\s*\(\s*"+re.escape(body)+r"\s*\)",matches[0]):
            return False
        rows=_json(folder/f"{parent}.{side}.json",entry[2])
        part=[json.loads(bytes.fromhex(x['payload'])) for x in rows if x['job_key']==job]
        child=_json(folder/f"{job}.{side}.json",pair[side][2])
        if not part or [{k:str(v) if v is not None else None for k,v in x.items()} for x in part]!=child:
            return False
    return len(names)==1


def linked_source(folder, rows, r, doc, index, pairs):
    """A publication can reuse its source row, without inheriting a verdict from a similar name."""
    entries=[]
    for name in set(re.findall(r"(?<![\w./-])[\w-]+\.proof\.json",str(r.get("receipts","")))):
        data=_local(folder,Path(name))
        if isinstance(data,dict):
            entries.append(data.get(str(r.get("row"))))
    entries.append((doc or {}).get("evidence"))
    for entry in entries:
        if not isinstance(entry,dict) or not entry.get("sourceSheetRow"):
            continue
        key=str(entry["sourceSheetRow"])
        old=rows.get(key)
        if (not key.isdecimal() or not old or old["table"]==r["table"] or not old.get("receipts")
                or not old.get("sampleSummary") or not old.get("part") or "已完成" not in old.get("status","")
                or any(r.get(k)!=old[k] for k in ("part","field","firstDiffTarget"))
                or entry.get("sourceReceipts")!=old["receipts"] or entry.get("sourceProof")!=old["sampleSummary"]):
            continue
        both=sorted(set().union(*bind(old,None,index,pairs)[0].values()))
        if both:
            return dict(row=key,tables=both)


def row_hash(r):
    keys=("row","table","part","field","firstDiffTarget","receipts","sampleSummary","status")
    return sha256(json.dumps([r.get(k) for k in keys],ensure_ascii=False).encode()).hexdigest()


@lru_cache(maxsize=1024)
def _digest(p, stamp):
    return sha256(p.read_bytes()).hexdigest()


def review_link(root,batch,key,r,rows):
    """Read optional offline review metadata. Never add archived jobs to today's plan or queue."""
    if not re.fullmatch(r"\d{4}-\d\d-\d\d",batch):
        return
    meta=_local(root,Path("evidence/upstream-reviews")/(batch+".json"))
    if not meta or meta.get("batch")!=batch:
        return
    item=meta["records"].get(key)
    if not item or item["record"]!=row_hash(r) or not item["files"]:
        return
    for other,h in item.get("sources",{}).items():
        if other not in rows or row_hash(rows[other])!=h:
            return
    for path in item["files"]:
        rel=Path(path)
        if rel.is_absolute() or ".." in rel.parts or rel.parts[0] not in ("batches","cache","evidence"):
            return
        p=root/rel
        s=_stamp(p)
        if not s or p.resolve()!=root.resolve()/rel or _digest(p,s)!=meta["hashes"][path]:
            return
    if (item["kind"] in ("branch","source","previous","window","partial","daily","proxy","denied","carried")
            and all(re.fullmatch(r"\w+\.\w+",t) for t in item["tables"])
            and all(QID.fullmatch(q) for q in item["ids"])
            and all(isinstance(item[k],str) and len(item[k])<=300 for k in ("summary","detail"))):
        return {k:item[k] for k in ("kind","tables","summary","detail","ids")}


def prior_inputs(folder, item, doc, ref, upstream):
    # Only look up named jobs in the verified prior proof. Never copy old jobs into the live queue.
    if not upstream or ref.get("unbound") or not doc:
        return []
    ev=doc.get("evidence")
    if not isinstance(ev,dict):
        return []
    prev=ev.get("previous") or ev.get("prior")
    batch=folder.parent.parent/ref["batch"]
    key=ref["row"]
    old=_local(folder.parent.parent,Path(ref["batch"])/"evidence/proof"/(key+".json"))
    if (not old or str(old.get("row"))!=key or old.get("table")!=item["table"] or
            old.get("field")!=item["field"] or old.get("verdict")!=item["origin"]):
        return []
    if isinstance(prev,dict):
        original=_local(folder.parent.parent,Path(ref["batch"])/Path(prev["file"]).name).get(key,{})
        if (not old.get("part") or old["part"]!=original.get("part") or
                not original.get("receipts") or not original.get("sampleSummary")):
            return []
    elif not isinstance(prev,str):
        return []
    jobs=old.get("jobs")
    if not isinstance(jobs,dict):
        return []
    paired=set()
    for name,ids in jobs.items():
        if not re.fullmatch(r"[\w.-]+",name) or not isinstance(ids,dict):
            continue
        for directory in ("sql","queries"):
            base=batch/"evidence"/directory
            if not base.is_dir() or base.resolve()!=batch.parent.resolve()/batch.name/"evidence"/directory:
                continue
            tables=set(upstream)
            for side in ENVS:
                qid=ids.get(side)
                if not qid or (isinstance(prev,dict) and qid not in QID.findall(prev["receipts"])):
                    break
                result=job_result(base,name,side)
                if not result or result[0]!=qid:
                    break
                tables.intersection_update(result[1])
            else:
                paired.update(tables)
    return sorted(paired)

def coverage(folder, rows, traces, edges, root):
    parents=defaultdict(set)
    for src,dst,_ in edges:
        if src!=dst:
            parents[dst].add(src)
    folders=[folder/"sql",folder/"queries"]
    if (folder.parent.parent == root/"batches" or folder.parent == root/"cache") and any("evidence/retest-archive/" in str(r.get("receipts")) for r in rows.values()):
        folders.append(root/"evidence/retest-archive/sql")
    if folder.parent==root/"cache":
        folders.extend([root/"cache/sql", root/"cache/trace-archive"])
    index,pairs=files_index(folders)
    for item in traces:
        if not item.get("first") or item["source"]!="迁移":
            continue
        r=rows.get(item["row"])
        if not r or r.get("firstDiffTarget")!=item["origin"]:
            continue
        path=folder/"proof"/(item["row"]+".json")
        doc=None
        if item["row"].isdecimal() and path.is_file() and not path.is_symlink():
            try:
                candidate=json.loads(path.read_bytes())
            except (OSError, ValueError):
                continue
            if not isinstance(candidate,dict):
                continue
            if (str(candidate.get("row"))==item["row"] and candidate.get("verdict")==item["origin"]
                    and all(candidate.get(k)==r.get(k) for k in ("table","field","part"))
                    and isinstance(candidate.get("jobs"),dict)):
                doc=candidate
        recovered={}
        reads,single,both,same=bind(r,doc,index,pairs,recovered)
        upstream=parents[item["first"]]-{item["table"]}
        item["coverage"]=dict(both=both, single=single, identical=same, direct=sorted(upstream & set(both)),
                              known=len(upstream), pairs=len(reads), structured=bool(doc and doc.get("evidence")),
                              missing=sorted(upstream-set(both)), hasPlans=bool(doc and doc.get("production")),
                              restricted=bool(re.search(r"(?<!\d)403(?!\d)|缺权|无权|未获授权|被拒|权限受限|支付日表受限", str(r.get("sampleSummary","")))))

        try:
            ref=prior_link(folder,r,item,doc)
            if ref:
                item['coverage']['prior']=ref
                ref["direct"]=prior_inputs(folder,item,doc,ref,upstream)
        except (KeyError,TypeError,ValueError,OSError,AttributeError):
            pass
        c=item['coverage']
        unpaired=sorted(set(both)-set().union(*reads.values()))
        if unpaired:
            c['unpaired']=unpaired
        if recovered:
            c['branches']=recovered
        try:
            source=linked_source(folder,rows,r,doc,index,pairs)
            if source:
                source['direct']=sorted(upstream.intersection(source['tables']))
                c['source']=source
        except (OSError,ValueError,KeyError,TypeError,AttributeError):
            pass
        try:
            checked=review_link(root,folder.parent.name,item['row'],r,rows)
            if checked:
                c['review']=checked
        except (OSError,ValueError,KeyError,TypeError,AttributeError,IndexError):
            pass
