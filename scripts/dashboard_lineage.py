"""Project local trace evidence into read-only field records and a separate table dependency index."""

from collections import defaultdict
from contextlib import closing
from functools import lru_cache
import json
from pathlib import Path
import re
import sqlite3

from dashboard_samples import sample_proof
from dashboard_history import cross_batch_evidence, history_match, reference_path

from trace_plans import (NAME, IDENT, _BLOCKED, spark_plan, plan_edges, projected_columns,
                         direct_projection, proof_edges)
from trace_ledger import record, project_report
ERRORS = (OSError, sqlite3.Error, TypeError, ValueError, KeyError, AttributeError, IndexError)


def legacy_records(db,skip=()):
    from trace import describe
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='fields'").fetchone():
        return
    # describe can populate the parser cache. Only allow it to write to an in-memory copy.
    with closing(sqlite3.connect(":memory:")) as copy:
        db.backup(copy)
        for ident, contract in copy.execute("SELECT id,contract FROM fields ORDER BY id"):
            if ident in skip:
                continue
            report = describe(copy, ident)
            item=project_report(ident,contract,report)
            item['legacy']=True
            yield item


def matches(row, candidate):
    return all(row.get(k) == candidate.get(k) for k in ("table", "field", "part"))


@lru_cache(maxsize=2048)
def proof_index(path, stamp, size):
    proof = json.loads(path.read_bytes())
    return ({k: proof.get(k) for k in ("row", "table", "field", "part", "verdict")},
            [(name, env, qid) for name, refs in proof.get("jobs", {}).items()
             if isinstance(refs, dict) for env, qid in refs.items() if isinstance(qid, str) and qid],
            proof.get("production") if isinstance(proof.get("production"), list) else [],
            cross_batch_evidence(proof), proof)


def migration_records(root, jobs, warnings, *, zero_only=False, skip_zero=False):
    evidence = root / "evidence" if (root / "evidence").is_dir() else root
    batch = root.parent if root.name == "evidence" else root
    # Snapshot-local indices support several fields sharing one logical request.
    receipts, paired, zero = defaultdict(list), defaultdict(list), defaultdict(list)
    for i, j in enumerate(jobs):
        if j["state"] != "done" or not j["qid"]:
            continue
        if j["work"] == evidence.name:
            receipts[j["name"], j["env"], j["qid"]].append(i)
            for branch in set(k for k in j.get("_members", []) if isinstance(k,str)):
                if branch != j["name"]:
                    receipts[branch, j["env"], j["qid"]].append(i)
            paired[j["name"], j["qid"]].append(i)
        elif j["work"] == "zero-trace/private":
            zero[j["env"], j["name"]].append(i)
    pairs = {}
    path = evidence / "pairs.json"
    if not zero_only and path.is_file():
        try:
            pairs = json.loads(path.read_bytes())
            if not isinstance(pairs, dict):
                pairs = {}
        except ERRORS:
            warnings.append("目标回执读取不完整")
    for source, path in [("迁移", batch / "progress_state.json"), ("双零", batch / "zero-trace/进度状态.json")]:
        if (zero_only and source=="迁移") or (skip_zero and source=="双零"):
            continue
        if not path.is_file():
            continue
        try:
            rows = json.loads(path.read_bytes())
        except ERRORS:
            warnings.append(f"{path.name} 读取不完整")
            continue
        if not isinstance(rows, (dict, list)):
            warnings.append(f"{path.name} 格式无法识别")
            continue
        issues={}
        if (source=="迁移" and pairs and isinstance(rows,dict) and (evidence/"targets.json").is_file()
                and (evidence/"execution/dynamic-onesql/queue.sqlite3").is_file()):
            from migration_ledger import target_issues,load
            issues=target_issues(evidence,rows,pairs,load(evidence/"retry-routes.json",{}))
        for key, r in rows.items() if isinstance(rows, dict) else enumerate(rows):
            try:
                item = record(r.get("row", key), r["table"], r["field"], r.get("part", r.get("scope")), source)
                status = r.get("status") or ""
                item["status"] = status
                if source == "双零":
                    linked = set()
                    for ref in r.get("query_refs", []):
                        m = re.fullmatch(r"private/execution/dynamic-onesql/receipts/([\w.-]+)/([\w.-]+)\.json", ref)
                        if m:
                            linked.update(zero.get(m.groups(), []))
                    item["jobIds"] = sorted(linked)
                    item["reads"] = sorted({t for i in linked for t in jobs[i]["tables"]})
                    yield item
                    continue
                row = item["row"]
                if row in issues:
                    item.update(targetIssue=issues[row],decision="conflict",status="目标回执不匹配，待复核")
                    yield item
                    continue
                pair = pairs.get(row) or {}
                verdict = pair.get("verdict") if matches(r, pair) else None
                linked = set()
                if verdict and isinstance(pair.get("ids"), list):
                    for qid in pair["ids"]:
                        ids = paired.get((pair.get("job"), qid), [])
                        if len(ids) == 1 and item["table"] in jobs[ids[0]]["tables"]:
                            linked.add(ids[0])
                origin = r.get("firstDiffTarget") or ""
                done = status == "✅ 已完成"
                result = {"diff": "different", "fixed": "equal", "tail": "tail"}.get(verdict)
                if status == "✅ 已一致(已修复)" and not result:
                    result = "equal"
                if r.get("firstDiffLayer") == "聚合尾差" and done:
                    result = "tail"
                if result:
                    item["checks"].append([item["table"], item["field"], result])
                conflict = result in ("equal", "tail") and NAME.fullmatch(origin)
                historical = None
                sample = None
                proof = evidence / "proof" / (row + ".json")
                if row.isdecimal() and proof.is_file() and not proof.is_symlink():
                    try:
                        stat = proof.stat()
                        meta, keys, files, ref, doc = proof_index(proof, stat.st_mtime_ns, stat.st_size)
                        if matches(r, meta) and str(meta["row"]) == row:
                            conflict = conflict or (meta["verdict"] and meta["verdict"] != origin)
                            branches = [(k[0], receipts[k][0]) for k in keys if len(receipts.get(k, ())) == 1]
                            linked.update(i for _, i in branches)
                            if any(jobs[i]["name"] != k for k, i in branches):
                                item["branchCount"] = len(branches) - len({i for _,i in branches})
                            if not conflict:
                                if meta["verdict"] == origin:
                                    historical = ref
                                    sample = doc if keys else None
                                try:
                                    item["fieldEdges"] = list(proof_edges(evidence/"plans", files, item))
                                except OSError:
                                    warnings.append("部分字段投影读取不完整")
                    except ERRORS:
                        warnings.append(f"第 {row} 行证据读取不完整")
                        conflict = True
                item["jobIds"] = sorted(linked)
                item["reads"] = sorted({t for i in linked for t in jobs[i]["tables"]})
                if done and conflict:
                    item["status"] = "记录不一致，待复核"
                elif done and NAME.fullmatch(origin):
                    item.update(first=".".join(origin.lower().split(".")[:2]), origin=origin, extent="registered")
                    item["otherOrigins"] = list(dict.fromkeys(x for x in r.get("additionalFirstDiffTargets", [])
                        if isinstance(x,str) and NAME.fullmatch(x) and x != origin))
                    layer = r.get("firstDiffLayer")
                    if isinstance(layer, str) and re.fullmatch(r"[\w -]{1,32}", layer):
                        item["firstLayer"] = layer.strip()
                    if sample:
                        try:
                            summary = sample_proof(evidence, sample, item,
                                                   [jobs[i] for i in linked])
                            if summary:
                                item["sampleProof"] = summary
                        except ERRORS + (ArithmeticError,):
                            # The stored verdict stays registered if an optional witness is incomplete.
                            pass
                    if historical:
                        try:
                            match = history_match(evidence, item, historical)
                            if match:
                                item["history"], app = match
                                if (len(item["dates"]) == 1 and item["dates"][0] not in item["history"]["days"]
                                        and not any(e[0] == origin for e in item["fieldEdges"])):
                                    day = item["dates"][0]
                                    route = reference_path(evidence/"plans", item, day, app, projected_columns)
                                    if route:
                                        item["reference"] = dict(day=day, steps=route)
                        except ERRORS:
                            warnings.append(f"第 {row} 行历史样本或参考计划读取不完整")
                yield item
            except ERRORS:
                warnings.append(f"{path.name} 有无法识别的字段记录")
