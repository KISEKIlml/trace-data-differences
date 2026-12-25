"""Read-only historical sample matching. Reference paths never enter confirmed field edges."""

from collections import defaultdict
from functools import lru_cache
from hashlib import sha256
import json
from pathlib import Path
import re


def signature(value):
    # Mirrors the legacy proof generator, including its JSON separators.
    return sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()[:16]


def cross_batch_evidence(proof):
    ev = proof.get("evidence")
    if not isinstance(ev, dict) or not isinstance(ev.get("prior"), dict):
        return None
    prior = ev["prior"]
    path = re.fullmatch(r"\.\./\.\./(\d{4}-\d\d-\d\d)/evidence/([\w.-]+\.proof\.json)",
                        str(ev.get("historicalFile", "")))
    if not path or prior.get("file") != f"../{path[1]}/work_state.json":
        return None
    row = str(prior.get("row", ""))
    if not row.isdecimal() or not prior.get("receipts") or not prior.get("reason"):
        return None
    samples = set()
    if not isinstance(ev.get("samples"), list) or not isinstance(ev.get("dates"), list):
        return None
    for sample in ev["samples"]:
        if not isinstance(sample, dict):
            return None
        day = sample.get("day")
        if (re.fullmatch(r"\d{4}-\d\d-\d\d", str(day)) and day in (ev.get("dates") or [])
                and sample.get("matchedParams") and all(re.fullmatch(r"[a-f0-9]{16}", str(sample.get(k)))
                                                       for k in ("key", "values"))):
            samples.add((day, sample["key"], sample["values"]))
        else:
            return None
    if samples:
        return path[1], path[2], row, signature([prior["reason"], prior["receipts"]]), samples


@lru_cache(maxsize=16)
def _load(path, stamp, size):
    return json.loads(path.read_bytes())


def read_local(root, relative):
    path = root/relative
    if not path.is_file() or path.resolve() != root.resolve()/relative:
        return None
    stat = path.stat()
    return _load(path, stat.st_mtime_ns, stat.st_size)


def history_match(folder, item, ref):
    """Verify the referenced record, keys, values, field and day before showing a sample."""
    batch, filename, row, seal, expected = ref
    base = folder.parent.parent
    if not re.fullmatch(r"\d{4}-\d\d-\d\d", folder.parent.name) or batch >= folder.parent.name:
        return None
    previous = read_local(base, Path(batch)/"work_state.json") or {}
    prior = previous.get(row, {})
    if not (str(prior.get("row")) == row and prior.get("table") == item["table"]
            and prior.get("field") == item["field"] and prior.get("status") == "✅ 已完成"
            and prior.get("firstDiffTarget") == item["origin"]
            and signature([prior.get("sampleSummary"), prior.get("receipts")]) == seal):
        return None
    history = read_local(base, Path(batch)/"evidence"/filename) or {}
    matches, apps, ties = set(), set(), set()
    origin_field = item["origin"].rsplit(".", 1)[-1]
    for ident, group in history.items():
        if isinstance(group, dict):
            if ident != row or group.get("first") != item["origin"]:
                continue
            records = group.get("keys", [])
        elif isinstance(group, list):
            records = [s for s in group if s.get("field") == origin_field]
        else:
            continue
        for old in records:
            key = old.get("key")
            values = old.get("originalValues", old.get("day"))
            day = old.get("attributionDay", old.get("dt"))
            if not (isinstance(key, list) and len(key) >= 2 and isinstance(values, list)
                    and len(values) == 2 and values[0] != values[1]):
                continue
            sample = day, signature(key[:2]), signature(values)
            if sample not in expected:
                continue
            matches.add(sample)
            if len(key) > 2:
                apps.add(str(key[2]))
            detail = old.get("detail") or {}
            ms = detail.get("rawMillis") or []
            if (detail.get("candidates") == values and len(ms) == 2
                    and all(re.fullmatch(r"\d{13}", str(v)) for v in ms)
                    and int(ms[0]) != int(ms[1]) and int(ms[0])//1000 == int(ms[1])//1000):
                ties.add(sample)
    if matches != expected or len(apps) > 1:
        return None
    return (dict(batch=batch, row=row, samples=len(matches), days=sorted({m[0] for m in matches}),
                 sameSecond=len(ties)), next(iter(apps), None))


@lru_cache(maxsize=16)
def _writers(path, stamp, size):
    result = defaultdict(set)
    for item in json.loads(path.read_bytes()):
        if not isinstance(item, dict):
            continue
        name = item.get("file", "")
        if isinstance(name, str) and re.fullmatch(r"[\w.-]+\.plan\.txt", name):
            result[item.get("scheduled"), item.get("table")].add(name)
    return result


def reference_path(folder, item, day, app, parse):
    """Search one scheduled day's plans for an unambiguous candidate route to the registered field."""
    index = folder/"writers.json"
    if not index.is_file() or folder.is_symlink() or index.is_symlink() or not item["fieldEdges"]:
        return []
    stat = index.stat()
    writers = _writers(index, stat.st_mtime_ns, stat.st_size)
    origin = item["origin"]
    start = item["fieldEdges"][-1][0]
    pending, results = [(start, [], {start})], []
    visited = 0
    while pending:
        target, route, seen = pending.pop()
        visited += 1
        if visited > 128:
            return []
        table, column = target.rsplit(".", 1)
        candidates = set()
        for name in sorted(writers.get((day, table), ())):
            path = folder/name
            if not path.is_file() or path.is_symlink():
                continue
            stat = path.stat()
            actual, columns, apps = parse(path, stat.st_mtime_ns, stat.st_size, True, day)
            if actual != table or (apps and (app,) != apps):
                continue
            for source, roles in columns.get(column, ()):
                if source not in seen:
                    candidates.add((source, roles, name))
        for source, roles, name in sorted(candidates):
            steps = route + [dict(source=source, target=target, roles=list(roles), plan=name)]
            if source == origin:
                results.append(steps)
                if len(results) > 1:
                    return []
            else:
                pending.append((source, steps, seen | {source}))
    return results[0] if results else []
