"""Bridge dated migration batches to the installed public scheduler."""

import json
import os
from pathlib import Path
import subprocess


def use_scheduler(root, options):
    if options or any(os.environ.get(k) for k in ("TRACE_SCOPES", "TRACE_OFFLINE_FIXTURE")) or os.environ.get("TRACE_DYNAMIC") == "1":
        return True
    # Existing fifo tickets belong to their original workers. An empty directory can be
    # created merely by importing the legacy batch scripts.
    if next((root / "execution/fifo").glob("*.json"), None):
        return False
    return (root / "execution/dynamic-onesql/queue.sqlite3").is_file() or not next((root / "sql").glob("*.log"), None)


def command():
    if os.environ.get("TRACE_COMMAND"):
        return Path(os.environ["TRACE_COMMAND"]).expanduser()
    return Path(__file__).resolve().parents[1] / "trace"


def dispatch(root, cli, names, envs, workers=2, *, scopes=None, lightweight=(), solo=(), fresh=False,
             engine=None, engines=None, long=(), trace_rows=None):
    if scopes is None and os.environ.get("TRACE_SCOPES"):
        scopes = json.loads(Path(os.environ["TRACE_SCOPES"]).read_bytes())
    scopes = scopes or {}
    requests = []
    names = list(names)
    for env in envs:
        context = scopes.get(env, {})
        for name in names:
            selected = (engines or {}).get(name, engine or context.get("engine"))
            path = root / "sql" / f"{name}.{env}.sql"
            if not path.is_file():
                path = root / "sql" / f"{name}.sql"
            if selected and selected.upper() == "PRESTO":
                for suffix in ("prepared.sql", "presto.sql"):
                    native = root / "sql" / f"{name}.{env}.{suffix}"
                    if native.is_file():
                        path = native
                        break
            manifest = root / f"{name}.manifest.json"
            members = json.loads(manifest.read_bytes()) if manifest.is_file() else []
            requests.append(dict(
                name=name, env=env, sql=path.read_text(), members=members,
                engine=selected, trace_rows=(trace_rows or {}).get(name,[]),
                permission=context.get("permission"), snapshot=context.get("snapshot"),
                lightweight=lightweight is True or bool(lightweight and name in lightweight),
                solo=solo is True or bool(solo and name in solo),
                long=long is True or bool(long and name in long),
                fresh=fresh is True or bool(fresh and name in fresh),
            ))
    args = [str(command()), "dispatch", "-", "--work", str(root), "--workers", str(workers)]
    fixture = os.environ.get("TRACE_OFFLINE_FIXTURE")
    if fixture:
        args.extend(["--fixture", fixture])
    else:
        args.extend(["--onesql", "--cli", cli])
    process = subprocess.run(args, input=json.dumps({"requests": requests}), text=True, capture_output=True)
    if process.returncode:
        raise RuntimeError(process.stderr.strip() or f"trace returned {process.returncode}")
    results = json.loads(process.stdout)
    for item in results["receipts"]:
        print("trace", item["env"], item["engine"], item["job"], item.get("mode", "pending"), item.get("queryId"),
              item.get("error", "")[:250], flush=True)
    return {(item["env"], item["job"]): item for item in results["receipts"]}
