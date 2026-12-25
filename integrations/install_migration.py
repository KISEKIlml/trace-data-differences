"""Install the shared write hooks in a batch_core-style migration runner (idempotent)."""
from pathlib import Path
import argparse


def install_zero(path):
    """Wire a zero-trace ledger writer without copying any business rules."""
    source=path.read_text()
    if "def sync_zero_ledger():" in source:
        return
    point=" save(ROOT/'进度状态.json',stats)"
    if source.count(point)!=1:
        raise ValueError("Unknown zero-trace writer")
    index=source.index("def ")
    source=source[:index]+"""def sync_zero_ledger():
 import os, subprocess
 home=Path(os.environ.get('CODEX_HOME',Path.home()/'.codex'))
 command=os.environ.get('TRACE_COMMAND') or next(base/'skills/trace-data-differences/trace' for base in
      (home,Path.home()/'.gemini/config') if (base/'skills/trace-data-differences/trace').is_file())
 subprocess.run([str(command),'ledger','--work',str(WORK)],check=True,stdout=subprocess.DEVNULL)

"""+source[index:]
    source=source.replace(point,point+"\n sync_zero_ledger()")
    compile(source,str(path),"exec")
    path.write_text(source)


def install(directory):
    if Path(directory).is_file():
        return install_zero(Path(directory))
    path=Path(directory)/"batch_core.py"
    original=path.read_text()
    if "def sync_trace_ledger():" in original:
        return
    source=original
    changes=[
        ("    tmp.replace(p)\n",'''    tmp.replace(p)
    if p in (B/'progress_state.json', E/'pairs.json'):
        sync_trace_ledger()


def sync_trace_ledger():
    subprocess.run([str(trace),'ledger','--work',str(E)],check=True,stdout=subprocess.DEVNULL)
'''),
        ("def dispatch(jobs,envs=regions):","def dispatch(jobs,envs=regions,*,trace_rows=None):"),
        ("requests.append(dict(name=name,env=env,engine=engine,",
         "requests.append(dict(name=name,env=env,engine=engine,trace_rows=(trace_rows or {}).get(name,[]),"),
    ]
    for before,after in changes:
        if source.count(before)!=1:
            raise ValueError("Unknown batch template, no changes made")
        source=source.replace(before,after)
    compile(source,str(path),"exec")
    path.write_text(source)


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("evidence",type=Path,help="Batch evidence directory or zero-trace ledger writer file")
    install(parser.parse_args().evidence)
