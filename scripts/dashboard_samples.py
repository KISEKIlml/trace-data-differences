"""Recheck scoped migration witnesses from their receipts; only export safe summaries."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re

from dashboard_history import read_local, signature


ENVS = ("alpha", "beta")
JOB = re.compile(r"[\w.-]+")
TABLE = re.compile(r"[\w$]+\.[\w$]+")


def _single(values):
    result, = values
    return result


def _path(folder, rel):
    path = folder / rel
    if path.resolve() != folder.resolve() / rel or path.stat().st_size > 8_000_000:
        raise ValueError("invalid sample file")
    return path


def _same(rows, skip=()):
    # Bag equality preserves multiplicity and distinguishes empty strings from NULL.
    def bag(records):
        return Counter(json.dumps({k:v for k,v in x.items() if k not in skip}, sort_keys=True)
                       for x in records)
    return bag(rows[0]) == bag(rows[1])


def _current(folder, proof, linked):
    tables = {}
    for name, refs in proof["jobs"].items():
        if not JOB.fullmatch(name) or set(refs) != set(ENVS):
            raise ValueError("incomplete pair")
        rows, sources = [], set()
        for env in ENVS:
            job = _single(j for j in linked if (j["name"] == name or name in j.get("_members",[])) and j["env"] == env
                          and j["state"] == "done" and j["qid"] == refs[env])
            rec = read_local(folder, Path("execution/dynamic-onesql/receipts") / env / (name+".json"))
            data = _path(folder, f"sql/{name}.{env}.json").read_bytes()
            if not (rec["success"] and rec["job"] == name and rec["env"] == env
                    and rec["queryId"] == refs[env] and rec["result_sha256"] == sha256(data).hexdigest()):
                raise ValueError("receipt mismatch")
            rows.append(json.loads(data))
            if job["name"] == name:
                sources.add(_single(job["tables"]))
            else:
                if not JOB.fullmatch(job["name"]) or rec["branch"]["job_key"] != name:
                    raise ValueError("unbound branch")
                packed = _path(folder, f"sql/{job['name']}.{env}.json").read_bytes()
                parent = read_local(folder, Path("execution/dynamic-onesql/receipts") / env / (job["name"]+".json"))
                if not (parent["success"] and parent["env"] == env and parent["queryId"] == refs[env]
                        and parent["execution"] == rec["execution"] and name in parent["branch"]["members"]
                        and sha256(packed).hexdigest() == parent["result_sha256"]):
                    raise ValueError("packed receipt mismatch")
                if rows[-1] != [json.loads(bytes.fromhex(x["payload"])) for x in json.loads(packed)
                                if x["job_key"] == name]:
                    raise ValueError("packed output mismatch")
                sql = _path(folder, f"sql/{name}.sql").read_text()
                table = _single(set(re.findall(r"(?i)\bfrom\s+([\w$]+\.[\w$]+)\b", sql)))
                if table not in job["tables"]:
                    raise ValueError("branch source mismatch")
                sources.add(table)
            if not isinstance(rows[-1], list) or len(rows[-1]) != rec["rows"]:
                raise ValueError("incomplete result")
        table = _single(sources)
        if not TABLE.fullmatch(table):
            raise ValueError("unknown source")
        tables.setdefault(table, []).append(rows)
    return tables


def _tie(item, ev, tables):
    origin = item["origin"]
    upstream = {source.rsplit(".", 1)[0] for source, target, roles in item["fieldEdges"]
                if target == origin and ["plan", "row_number"] in roles}
    if len(upstream) < 2 or set(tables) != upstream | {item["first"], item["table"]}:
        return
    if not any(a == origin and b == item["table"]+"."+item["field"]
               for a,b,_ in item["fieldEdges"]):
        return
    daily = [_single(rows) for rows in _single(tables[item["first"]])]
    def key(x):
        return [x[k] for k in ("a", "z", "app", "pkg")]

    if (not re.fullmatch(r"\d{4}-\d\d-\d\d", daily[0]["dt"]) or daily[0]["dt"] > item["dates"][0]
            or key(daily[0]) != key(daily[1]) or signature(key(daily[0])[:2]) != ev["key"]
            or daily[0]["d"] == daily[1]["d"] or daily[0]["dt"] != daily[1]["dt"]):
        return
    for rows, sample in zip(_single(tables[item["table"]]), daily):
        if not any(x["dt"] in item["dates"] and dict(x, dt=sample["dt"]) == sample for x in rows):
            return
    candidates = []
    for table in sorted(upstream):
        pair = _single(tables[table])
        if not _same(pair):
            return
        for row in pair[0]:
            if key(row) != key(daily[0]) or row["dt"] != daily[0]["dt"]:
                return
            if "event" not in row or row["event"] in (
                    "setup", "start", "session_open", "registration",
                    "initial_check", "login", "logout"):
                candidates.append(row)
    stamp = min(int(x["tm"]) for x in candidates)
    options = {x["d"] for x in candidates if int(x["tm"]) == stamp}
    if (len(options) != ev["options"] or stamp != int(ev["time"])
            or not all(x["d"] in options and int(x["tm"]) == stamp for x in daily)):
        return
    return dict(kind="tie", day=daily[0]["dt"], count=len(options),
                sources={k: "equal" if tables[k][0][0] else "empty" for k in sorted(upstream)})


def _legacy_pair(folder, name, ids, retries, groups):
    tables, pair = set(), []
    for env, qid in zip(ENVS, ids):
        job = retries.get(env+"."+name, groups.get(name, name))
        if not JOB.fullmatch(job):
            raise ValueError("invalid job")
        rec = read_local(folder, Path("execution") / f"{job}.{env}.json")
        if not rec or not (rec["success"] and rec["env"] == env and rec["job"] == job
                           and qid in rec["query_ids"] and JOB.fullmatch(rec["file"])):
            return
        sql = _path(folder, "sql/"+rec["file"]).read_bytes()
        if sha256(sql).hexdigest() != rec["sha256"]:
            return
        rows = json.loads(_path(folder, f"sql/{job}.{env}.json").read_bytes())
        if len(rec["members"]) > 1:
            if name not in rec["members"]:
                return
            rows = [json.loads(bytes.fromhex(x["payload"])) for x in rows if x["job_key"] == name]
            sql = _path(folder, "sql/"+name+".sql").read_bytes()
            if rows != read_local(folder, Path("sql") / f"{name}.{env}.json"):
                return
        names = set(re.findall(r"(?i)\bfrom\s+([\w$]+\.[\w$]+)\b", sql.decode().replace(chr(96),"")))
        if len(names) != 1 or not rows:
            return
        tables.update(names)
        pair.append(rows)
    if len(tables) == 1:
        return _single(tables), pair


def _historical_inputs(folder, receipts):
    retries = read_local(folder, Path("execution/retry9.json")) or {}
    groups = {}
    for path in folder.glob("*.manifest.json"):
        members = read_local(folder, Path(path.name))
        if isinstance(members, list):
            for name in members:
                if isinstance(name, str):
                    groups[name] = path.name[:-len(".manifest.json")]
    for name, alpha, beta in re.findall(r"(?:^|；)([\w.-]+) ([a-f0-9]{32}) / ([a-f0-9]{32})(?=；|$)", receipts):
        try:
            result = _legacy_pair(folder, name, [alpha, beta], retries, groups)
            if result:
                yield result
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            continue



def _network(item, tables, sample, entries, batch, row):
    a,z,_ = sample["key"]
    day,detail,values = sample["attributionDay"],sample["detail"],sample["originalValues"]
    col="f"+item["row"]
    if len(set(values))!=2 or set(detail["candidates"])!=set(values):
        return
    dim=_single(k for k in tables if len(tables[k])==2)
    carry=_single(k for k in tables if k not in (item["table"],item["first"],dim))
    for i,expected in enumerate(values):
        target=_single(x for x in _single(tables[item["table"]])[i] if x["a"]==a and x["z"]==z)
        if target["dt"] not in item["dates"] or target[col]!=expected:
            return
        if not all(any(x["a"]==a and x[col]==expected for x in pair[i]) for pair in tables[dim]):
            return
        if not any(x["a"]==a and x["dt"]==target["dt"] and x[col]==expected for pair in tables[dim] for x in pair[i]):
            return
        for table in (item["first"],carry):
            rec=_single(x for x in _single(tables[table])[i] if x["dt"]==day and x["a"]==a)
            if rec["net"].lower()!=expected or rec["tm"][:19]!=detail["first"]:
                return
    sdk,installs=_single((t,g) for t,g in entries if all({"client_key","activity_kind","raw_ms","network_name"}<=x.keys() for rows in g for x in rows))
    if not _same(installs,{"tm"}):
        return
    candidates=[r for r in installs[0] if r["client_key"]==a and r["activity_kind"]=="install"]
    first=min(int(r["raw_ms"])//1000 for r in candidates)
    tied=[r for r in candidates if int(r["raw_ms"])//1000==first]
    raw=[str(r["raw_ms"]) for r in tied]
    if (len(set(raw))<2 or sorted(raw)!=sorted(map(str,detail["rawMillis"]))
            or {x["network_name"].lower() for x in tied}!=set(values)):
        return
    return dict(kind="network",batch=batch,row=row,day=day,count=len(tied),dimension=dim,
                sources={sdk:"sdk",dim:"matched",carry:"matched"},
                route=[item["table"]+"."+item["field"],dim+"."+item["field"],carry+"."+sample["field"],item["origin"]])

def _attribution(folder, item, ev, tables):
    ref = ev["prior"]
    path = re.fullmatch(r"\.\./\.\./(\d{4}-\d\d-\d\d)/evidence/([\w.-]+\.proof\.json)", ev["source"])
    if not re.fullmatch(r"\d{4}-\d\d-\d\d", folder.parent.name):
        return
    if not path or ref["file"] != f"../{path[1]}/work_state.json" or path[1] >= folder.parent.name:
        return
    batch, filename = path.groups()
    base, row = folder.parent.parent, str(ref["row"])
    prev = read_local(base, Path(batch)/"work_state.json")[row]
    if not (row.isdecimal() and str(prev["row"]) == row and prev["status"] == "✅ 已完成"
            and (prev["table"], prev["field"], prev["firstDiffTarget"]) ==
                (item["table"], item["field"], item["origin"])
            and prev["receipts"] == ref["receipts"] and prev["sampleSummary"] == ref["reason"]):
        return
    day, col = ev["date"], "f"+item["row"]
    if not re.fullmatch(r"\d{4}-\d\d-\d\d", day) or day > item["dates"][0]:
        return
    history = read_local(base, Path(batch)/"evidence"/filename)
    sample = _single(s for s in history[row] if s["attributionDay"] == day and
                     signature(s["key"][:2]) == ev["key"] and item["first"]+"."+s["field"] == item["origin"])
    if sample["field"] == "source_network_name" and item["field"].endswith("network_name"):
        return _network(item,tables,sample,list(_historical_inputs(base/batch/"evidence",prev["receipts"])),batch,row)
    a,z,_ = sample["key"]
    values, detail = sample["originalValues"],sample["detail"]
    if sample["field"] != "source_region" or values[0] == values[1] or values != [detail["enriched"], detail["callback"]]:
        return
    dim = _single(k for k in tables if k not in (item["table"],item["first"]))
    if len(tables[dim]) != 2:
        return
    for i, v in enumerate(values):
        target = _single(x for x in _single(tables[item["table"]])[i] if x["a"] == a and x["z"] == z)
        daily = _single(x for x in _single(tables[item["first"]])[i] if x["a"] == a and x["dt"] == day)
        if (target["dt"] not in item["dates"] or target[col] != v or daily["ad"].lower() != v
                or daily["tm"][:19] != detail["time"]
                or not all(any(x["a"] == a and x[col] == v for x in pair[i]) for pair in tables[dim])
                or not any(x["a"] == a and x[col] == v and x["dt"] == target["dt"]
                           for pair in tables[dim] for x in pair[i])):
            return
    archive = base/batch/"evidence"
    if archive.resolve() != base.resolve()/batch/"evidence":
        return
    entries = list(_historical_inputs(archive, prev["receipts"]))
    def dataset(keys):
        return _single((t,pair) for t,pair in entries if all(keys <= x.keys() for g in pair for x in g))
    sdk, installs = dataset({"activity_kind","source_key","raw_ms","network_name","country"})
    callback, callbacks = dataset({"device_key","reference_key","tm","country"})
    if sdk == callback or not _same(installs, {"tm"}) or not _same(callbacks):
        return
    # Only the derived display time differs in format on a millisecond retry.
    raw = _single(pair for t,pair in entries if t == item["first"] and
                  all({"a","time","device_key","source_key",sample["field"]} <= x.keys() for g in pair for x in g))
    origins = [_single(x for x in g if x["a"] == a and x["dt"] == day) for g in raw]
    ident = origins[0]["source_key"]
    if not ident or not origins[0]["device_key"] or not all(
            x["add_step"] == "10" and x["source_key"] == ident and x["device_key"] == origins[0]["device_key"]
            and x["time"][:19] == detail["time"] and x[sample["field"]].strip().lower() == v
            for x,v in zip(origins, values)):
        return
    matches = [x for x in callbacks[0] if x["device_key"] == origins[0]["device_key"]
               and x["reference_key"] == ident and x["tm"] == detail["time"]]
    hits = [x for x in installs[0] if x["source_key"] == ident and x["activity_kind"] == "install"]
    def countries(rows):
        return {(x["country"] or "unknown").lower().strip() for x in rows}

    if (len(matches) != detail["matchedCallbacks"] or len(hits) != detail["matchedInstalls"]
            or countries(matches) != {values[1]} or countries(x for x in hits if x["network_name"]) != {values[0]}):
        return
    sources = {sdk:"sdk",callback:"callback"}
    for t, pair in entries:
        if all(any(x.get("a") == a and x.get("event_day") == day and x.get("time","")[:19] == detail["time"]
                   and (x.get(sample["field"]) or "").strip().lower() == v for x in g)
               for g,v in zip(pair, values)):
            sources[t] = "carry"
    return dict(kind="attribution",batch=batch,row=row,day=day,sources=sources,dimension=dim)


def sample_proof(folder, proof, item, linked):
    ev = proof.get("evidence")
    if len(item["dates"]) != 1:
        return
    if item["field"] in ("example_window_total","example_running_total"):
        from dashboard_payments import payment_proof
        return payment_proof(folder,proof,item,linked,_current)
    if not isinstance(ev,dict) or not isinstance(ev.get("key"),str):
        return
    if not item["origin"].startswith(item["first"]+"."):
        return
    if {"source","date","prior"} <= ev.keys():
        return _attribution(folder, item, ev, _current(folder,proof,linked))
    if {"time","options"} <= ev.keys():
        return _tie(item, ev, _current(folder,proof,linked))
