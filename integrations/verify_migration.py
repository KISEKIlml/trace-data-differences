"""Fresh-batch smoke test for a copied migration runner with a local stub transport."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from install_migration import install

SKILL=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(SKILL/"scripts"))
from dashboard import snapshot


def main(template, *, sql_day=None):
    with tempfile.TemporaryDirectory() as temp:
        root=Path(temp).resolve()
        batch=root/"batches/2031-08-12"
        e=batch/"evidence"
        for part in ("plans","sql","sheet"):
            (e/part).mkdir(parents=True,exist_ok=True)
        for name in ("batch_core.py","ledger.py","batch_resolve.py"):
            shutil.copyfile(template/name,e/name)
        install(e)
        install(e)
        def save(path,data):
            path.write_text(json.dumps(data))
        save(batch/"source_rows.json",dict(rows=[dict(row=73,table="ads.training",field="score",
             part="logymd='2031-08-11'",type="bigint",category="test")]))
        save(e/"sheet/initial.json",dict(head=dict(revision=1)))
        save(e/"targets.json",{"total":{"kind":"scalar","keys":["73"]}})
        writers=[]
        for table,col,parent,inp in (("ads.training","score","stage.events","points"),
                                      ("stage.events","points","raw.actions","amount")):
            name=table+".plan.txt"
            (e/"plans"/name).write_text(
                f"(1) Scan hive {parent}\nOutput [1]: [{inp}#1]\n(2) Project\nOutput [1]: [{inp}#1 AS {col}#2]\n"
                f"(3) Execute InsertIntoHiveTable\nInput [1]: [{col}#2]\nArguments: {table}, serde\n")
            writers.append(dict(table=table,file=name,days=["2031-08-11"]))
        save(e/"plans/writers.json",writers)
        # Force the real dispatch entry through the fixture transport, including nested subprocesses.
        save(root/"fixture.json",dict(rows={env:{"ads.training":[dict(score=i,logymd="2031-08-10"),
                    dict(score=42 if sql_day else i,logymd="2031-08-11")],"raw.actions":[dict(amount=2)]}
                                             for i,env in enumerate(("alpha","beta"))}))
        shim=root/"fixture-trace"
        shim.write_text("#!"+sys.executable+"\n"+r'''
import sys,os
argv=sys.argv[1:]
if argv[0]=="dispatch":
    del argv[argv.index("--onesql"):]
    argv+=["--fixture",os.environ["TEST_FIXTURE"]]
else:
    assert argv[0]=="ledger"
os.execv(os.environ["TEST_TRACE"],[os.environ["TEST_TRACE"],*argv])
''')
        shim.chmod(0o700)
        runner=r'''
import batch_core as c,os
c.trace=c.Path(os.environ["TEST_SHIM"])
import ledger
c.stmt("total","SELECT SUM(score) AS s73, COUNT(score) AS n73, COUNT(*) AS n FROM ads.training WHERE logymd='2031-08-11'")
c.dispatch({"total":"SPARK"})
ledger.refresh()
from batch_resolve import finish,commit
c.stmt("details","SELECT amount FROM raw.actions")
c.dispatch({"details":"SPARK"},trace_rows={"details":["73"]})
assert finish("73","stage.events.points","synthetic comparison",["details"],{"scope":"sample"})
commit()
'''
        env=dict(os.environ,TEST_SHIM=str(shim),TEST_TRACE=str(SKILL/"trace"),TEST_FIXTURE=str(root/"fixture.json"),
                 PYTHONDONTWRITEBYTECODE="1",UV_OFFLINE="1",XDG_STATE_HOME=str(root/"state"))
        if sql_day:
            probe=runner.split("from batch_resolve import finish")[0].replace("2031-08-11",sql_day)
            result=subprocess.run([sys.executable,"-B","-c",probe],cwd=e,env=env,timeout=60,
                                  text=True,capture_output=True)
            state=snapshot(root)
            if sql_day=="2031-08-10":
                output=result.stdout+result.stderr
                assert result.returncode and "目标查询未入队" in output and "partition" in output,output
                assert not state["jobs"] and not (e/"pairs.json").exists()
                print("Wrong day rejected before dispatch, zero jobs and no verdict")
            else:
                assert result.returncode==0,result.stderr
                item,=state["traces"]
                assert item["dates"]==[sql_day] and item["checks"]==[["ads.training","score","equal"]]
                print("Correct day equal on both sides, ledger readback OK")
            return
        subprocess.run([sys.executable,"-B","-c",runner],cwd=e,env=env,check=True,timeout=60)
        assert (batch/"trace/private/trace.db").is_file()
        for path in (e/"proof",e/"plans",batch/"progress_state.json",e/"pairs.json",e/"sql"):
            path.rename(root/path.name)
        data=snapshot(root)
        t,=data["traces"]
        assert t["ledger"] and t["first"]=="stage.events" and t["extent"]=="registered"
        assert t["coverage"]["direct"]==["raw.actions"] and len(t["jobIds"])==4
        assert len(t["fieldEdges"])==2 and t["checks"]==[["ads.training","score","different"]]
        print("Fresh migration runner, ledger-only readback OK")


if __name__=="__main__":
    for day in ("2031-08-10","2031-08-11",None):
        main(Path(sys.argv[1]).resolve(),sql_day=day)
