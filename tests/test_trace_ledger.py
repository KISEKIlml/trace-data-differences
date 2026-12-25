"""Both writer paths commit public views. No SQL, plan or legacy parse on dashboard reads."""
import json
from contextlib import closing
from pathlib import Path
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SKILL=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(SKILL/"scripts"))
import dashboard
import migration_ledger as ledger
from sample import automatic,fixture
from trace_plans import projected_columns,walk_columns
from trace_queue import TraceQueue,Ready
from dispatch import Fixture


def write(path,value):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(value))


def plan(table,inputs,expr):
    return "".join(f"({i}) Scan hive {t}\nOutput [1]: [{c}#{i}]\n"
                   for i,(t,c) in enumerate(inputs,1))+(
        f"(7) Project\nOutput [1]: [{expr} AS value#9]\n"
        f"(8) Execute InsertIntoHiveTable\nInput [1]: [value#9]\nArguments: {table}, serde\n")


class LedgerTest(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name).resolve()
        self.batch=self.root/"batches/2032-02-05"
        self.e=self.batch/"evidence"
        self.db=self.batch/ledger.DB
        self.plans=self.e/"plans"
        self.plans.mkdir(parents=True)
        self.row=dict(row=41,table="dm.score",field="value",part="logymd='2032-02-04'")
        write(self.batch/"source_rows.json",dict(rows=[self.row]))
        write(self.e/"targets.json",{"metric":{"keys":["41"]}})
        write(self.root/"fixture",dict(rows={env:{"dm.score":[{"value":n,"logymd":"2032-02-04"}],"raw.input":[{"v":2}]}
                                           for n,env in enumerate(ledger.SIDES)}))

    def cli(self,*args):
        return json.loads(subprocess.check_output([str(SKILL/"trace"),*args],env=dict(os.environ,UV_OFFLINE="1")))

    def publish(self):
        reqs=[dict(name=name,env=env,sql=sql,permission="access-private",snapshot="frozen-123")
              for env in ledger.SIDES for name,sql in [
                 ("metric","SELECT value FROM dm.score WHERE logymd='2032-02-04'"),("origin","SELECT v FROM raw.input")]]
        write(self.root/"jobs",dict(requests=reqs))
        out=self.cli("dispatch",self.root/"jobs","--work",self.e,"--fixture",self.root/"fixture")
        ids={(r["job"],r["env"]):r["queryId"] for r in out["receipts"]}
        target=dict(self.row,job="metric",ids=[ids["metric",s] for s in ledger.SIDES],verdict="diff")
        write(self.e/"pairs.json",{"41":target})
        self.row.update(status="✅ 已完成",firstDiffTarget="stage.mid.value")
        write(self.batch/"progress_state.json",{"41":self.row})
        self.proof=dict(self.row,verdict=self.row["firstDiffTarget"],jobs={
            "origin":{s:ids["origin",s] for s in ledger.SIDES}},production=["score.plan.txt"],
            evidence={"sample":"never public"})
        write(self.e/"proof/41.json",self.proof)
        writers=[]
        for name,src,col in [("dm.score","stage.mid","value"),("stage.mid","raw.input","v")]:
            file=name.split(".")[-1]+".plan.txt"
            (self.plans/file).write_text(plan(name,[(src,col)],col+"#1"))
            writers.append(dict(file=file,table=name,days=["2032-02-04"]))
        write(self.plans/"writers.json",writers)
        self.cli("ledger","--work",self.e)

    def test_projection_survives_archive_removal_and_replay(self):
        self.publish()
        self.assertEqual(ledger.sync(self.e)["changed"],0)
        with sqlite3.connect(self.db) as db:
            self.assertEqual(db.execute("select count(*) from migration_jobs").fetchone()[0],4)
            self.assertIn("never public",db.execute("select payload from migration_events order by revision desc").fetchone()[0])
        for name in ("proof","plans","sql","pairs.json"):
            (self.e/name).rename(self.root/name)
        (self.batch/"progress_state.json").unlink()
        with patch("dashboard.plan_edges",side_effect=AssertionError),patch("dashboard.sql_tables",side_effect=AssertionError):
            data=dashboard.snapshot(self.root)
        self.assertEqual(data["warnings"],[])
        self.assertNotIn("never public",str(data))
        self.assertNotIn("access-private",str(data))
        t,=data["traces"]
        self.assertEqual(len(t["jobIds"]),4)
        self.assertEqual(t["coverage"]["direct"],["raw.input"])
        self.assertEqual(t["extent"],"registered")
        self.assertEqual(len(t["fieldEdges"]),2)
        self.assertEqual(t["checks"],[["dm.score","value","different"]])

    def test_replay_is_separate_bound_to_inputs_and_invalidated_on_change(self):
        self.publish()
        proof=dict(self.proof,target=json.loads((self.e/"pairs.json").read_text())["41"],
                   verdict="raw.input.v",reason="private reason")
        self.row["firstDiffTarget"]=proof["verdict"]
        write(self.batch/"progress_state.json",{"41":self.row})
        write(self.e/"proof/41.json",proof)
        ledger.sync(self.e)
        def view():
            return dashboard.snapshot(self.root)["traces"][0]
        self.assertNotIn("ruleReplay",view())
        with self.assertRaisesRegex(ValueError,"replay differs"):
            ledger.sync(self.e,replays={"41":dict(proof,evidence={"sample":"other"})})
        self.assertNotIn("ruleReplay",view())
        ledger.sync(self.e,replays={"41":dict(proof,production=[])})
        self.assertEqual(view()["ruleReplay"],{"matched":False,"changed":["production"]})
        ledger.sync(self.e,replays={"41":proof.copy()})
        self.assertEqual(ledger.sync(self.e)["changed"],0)
        item=view()
        self.assertEqual(item["ruleReplay"],{"matched":True,"changed":[]})
        self.assertEqual((item["decision"],item["extent"]),("registered","registered"))
        self.assertNotIn("private reason",str(item))
        write(self.e/"proof/41.json",dict(proof,reason="updated"))
        ledger.sync(self.e)
        self.assertNotIn("ruleReplay",view())
        write(self.e/"sql/origin.alpha.json",[])
        with self.assertRaisesRegex(ValueError,"input changed"):
            ledger.sync(self.e,replays={"41":dict(proof,reason="updated")})
        self.assertNotIn("ruleReplay",view())

    def test_conflict_and_wrong_date_do_not_promote_or_link(self):
        self.publish()
        writers=json.loads((self.plans/"writers.json").read_bytes())
        writers[1]["days"]=["2032-02-03"]
        write(self.plans/"writers.json",writers)
        self.proof["jobs"]["origin"]["beta"]="stale"
        write(self.e/"proof/41.json",self.proof)
        self.assertEqual(ledger.sync(self.e)["changed"],1)
        t,=dashboard.snapshot(self.root)["traces"]
        self.assertEqual(len(t["fieldEdges"]),1)
        self.assertFalse(t["coverage"]["direct"])
        self.assertEqual(t["receiptGaps"],1)
        write(self.e/"proof/41.json",dict(self.proof,field="another"))
        ledger.sync(self.e)
        t,=dashboard.snapshot(self.root)["traces"]
        self.assertEqual(t["decision"],"conflict")
        self.assertIsNone(t["first"])
        write(self.batch/"progress_state.json",{"41":dict(self.row,part="other")})
        with self.assertRaises(ValueError):
            ledger.sync(self.e)
        self.assertEqual(dashboard.snapshot(self.root)["traces"],[t])

    def test_automatic_live_binding_and_resume(self):
        q=TraceQueue(self.e,Fixture(self.root/"fixture"))
        q.enqueue([Ready("metric","alpha","SELECT value FROM dm.score WHERE logymd='2032-02-04'"),
                   Ready("extra","beta","SELECT v FROM raw.input",trace_rows=["41"])])
        data=dashboard.snapshot(self.root)
        self.assertEqual(data["traces"][0]["jobIds"],[0,1])
        self.assertEqual([r["state"] for r in data["jobs"]],["waiting","waiting"])
        q.resume()
        self.assertTrue(all(r["qid"] for r in dashboard.snapshot(self.root)["jobs"]))
        self.assertEqual(self.cli("resume","--work",self.e,"--fixture",self.root/"fixture")["summary"]["new_executions"],0)
        self.assertEqual(len(dashboard.snapshot(self.root)["jobs"]),2)

    def test_auto_default_without_db_no_runtime_analysis(self):
        write(self.root/"cfg",automatic())
        write(self.root/"data",fixture())
        cmd=("auto",self.root/"cfg","--work",self.e,"--fixture",self.root/"data")
        self.assertEqual(self.cli(*cmd)["summary"]["new_executions"],6)
        self.assertEqual(self.cli(*cmd)["summary"]["new_executions"],0)
        with patch("trace.describe",side_effect=AssertionError),patch("dashboard.sql_tables",side_effect=AssertionError):
            data=dashboard.snapshot(self.root)
        t,=data["traces"]
        self.assertTrue(t["ledger"])
        self.assertEqual(t["decision"],"confirmed_selection")
        self.assertEqual(sum(("left","value") in v for _,_,v in t["fieldEdges"]),2)
        self.assertEqual([c[-1] for c in t["checks"]],["different","different","equal"])
        self.assertEqual(len(t["jobIds"]),6)
        self.assertNotIn("fixture-reader-v1",str(data))

    def test_branched_projection_and_cycle(self):
        outputs={}
        for i,(table,src,expr) in enumerate([
            ("dm.score",[("dim.left","value"),("dim.right","value")],"coalesce(value#1, value#2)"),
            ("dim.left",[("raw.source","k")],"HiveSimpleUDF#example.Transform(k#1,[1,2,3],0)"),
            ("dim.right",[("raw.other","amount")],"cast(amount#1 as decimal(20,2))"),
            ("raw.source",[("dm.score","value")],"value#1")]):
            path=self.plans/(str(i)+".plan.txt")
            path.write_text(plan(table,src,expr))
            target,cols,_=projected_columns(path,i,0,branches=True)
            outputs[target]=[cols]
        edges=list(walk_columns(self.row,outputs.get))
        self.assertEqual({a for a,b,_ in edges},{"dim.left.value","dim.right.value","raw.source.k","raw.other.amount"})
        self.assertTrue(any(["plan","udf_input"] in roles for a,b,roles in edges))
        outputs["raw.source"]=[{"k":{("dm.score.value",("projection",))}}]
        self.assertEqual(len(list(walk_columns(self.row,outputs.get))),5)
        outputs["dim.left"].append({})
        self.assertEqual(len(list(walk_columns(self.row,outputs.get))),3)
        path.write_text(plan("dm.score",[("raw.a","k")],"HiveSimpleUDF#example.F(k#1,other#4)"))
        self.assertFalse(projected_columns(path,33,0,branches=True)[1]["value"])

    def test_archive_validates_replay_and_invalidates_on_receipt_change(self):
        from trace_archive import archive
        self.publish()
        self.db.rename(self.root/"native.db")
        proof=dict(self.proof,target=json.loads((self.e/"pairs.json").read_text())["41"],
                   verdict="raw.input.v",reason="private reason")
        self.row["firstDiffTarget"]=proof["verdict"]
        write(self.batch/"progress_state.json",{"41":self.row})
        write(self.e/"proof/41.json",proof)
        def rebuild(result=None):
            archive(self.root,self.batch.name,replays={"41":result} if result else None)
            return dashboard.snapshot(self.root)["traces"][0]
        self.assertEqual(rebuild(dict(proof,evidence={"sample":"different"}))["replayIssue"],"mismatch")
        item=rebuild(proof.copy())
        self.assertTrue(item["ruleReplay"]["matched"])
        self.assertEqual(item["extent"],"registered")
        self.assertNotIn("private reason",str(item))
        self.assertEqual(item,rebuild())
        write(self.e/"sql/origin.alpha.json",[])
        self.assertNotIn("ruleReplay",rebuild())
        self.assertEqual(rebuild(proof.copy())["replayIssue"],"receipt")

    def test_packed_branch_requires_own_table_and_reproducible_split(self):
        from hashlib import sha256
        sql="SELECT 'one' AS job_key, x FROM db.a UNION ALL SELECT 'two' AS job_key, y FROM db.b"
        self.assertFalse(ledger.packed_inputs(sql.replace("'two'","'one'"),"spark"))
        self.assertFalse(ledger.packed_inputs(sql.replace("'two'","col"),"spark"))
        self.assertFalse(ledger.packed_inputs(sql.replace("'two' AS job_key, y","y, 'two' AS job_key"),"spark"))
        members=["one","two"]
        env="alpha"
        path=self.e/"sql/pack.alpha.json"
        write(path,[{"job_key":"one","payload":b'{"x":1}'.hex()}])
        rec=dict(job="pack",env=env,kind="packed",engine="spark",execution=1,queryId="shared",success=True,
                 physical_sql_sha256=sha256(sql.encode()).hexdigest(),branch=dict(members=members),
                 result_sha256=sha256(path.read_bytes()).hexdigest())
        queue=self.e/ledger.QUEUE
        queue.parent.mkdir(parents=True,exist_ok=True)
        with closing(sqlite3.connect(queue)) as db,db:
            db.execute("CREATE TABLE jobs(env,name,receipt,spec,engine)")
            db.execute("INSERT INTO jobs VALUES(?,?,?,?,?)",(env,"pack",json.dumps(rec),
                json.dumps(dict(sql=sql,members=members,read_tables=["db.a","db.b"])),"spark"))
        for key,rows in [("one",[{"x":"1"}]),("two",[])]:
            digest=sha256((ledger.encode(rows)+"\n").encode()).hexdigest()
            write(queue.parent/"receipts"/env/(key+".json"),dict(rec,job=key,branch={"job_key":key},result_sha256=digest))
        jobs=ledger.queue_index(self.e)
        self.assertEqual(jobs[env,"one"][1],["db.a"])
        self.assertEqual(jobs[env,"two"][1],["db.b"])
        write(path,[])
        self.assertNotIn((env,"one"),ledger.queue_index(self.e))

    def test_archive_reads_view_until_source_changes(self):
        row=dict(self.row,status="✅ 已完成",firstDiffTarget="stage.events.value")
        progress=self.batch/"progress_state.json"
        write(progress,{"41":dict(row,additionalFirstDiffTargets=["raw.log.id","raw.log.id","invalid"])})
        self.assertEqual(self.cli("archive","--work",self.root),{"2032-02-05":1})
        with patch("dashboard.plan_edges",side_effect=AssertionError):
            item,=dashboard.snapshot(self.root)["traces"]
        self.assertTrue(item["archived"])
        self.assertEqual(item["otherOrigins"],["raw.log.id"])
        write(progress,{"41":dict(row,firstDiffTarget="stage.elsewhere.value")})
        d=dashboard.snapshot(self.root)
        self.assertNotIn("archived",d["traces"][0])
        self.assertEqual(d["traces"][0]["first"],"stage.elsewhere")
        self.assertTrue(any("历史来源" in s for s in d["warnings"]))

    def test_missing_permissions_do_not_become_a_confirmation(self):
        cfg=automatic()
        cfg["reads"][0].pop("permission")
        write(self.root/"cfg",cfg)
        write(self.root/"data",fixture())
        self.cli("auto",self.root/"cfg","--work",self.e,"--fixture",self.root/"data")
        t,=dashboard.snapshot(self.root)["traces"]
        self.assertEqual(t["decision"],"blocked")
        self.assertIsNone(t["first"])

    def test_prior_is_separate_and_must_match_receipt(self):
        self.publish()
        now=self.root/"batches/2032-02-06"
        e=now/"evidence"
        shutil.copytree(self.plans,e/"plans")
        row=dict(self.row,part="logymd='2032-02-05'")
        write(now/"progress_state.json",{"41":row})
        proof=dict(row,verdict=row["firstDiffTarget"],jobs={},evidence=dict(
            previous="../../2032-02-05/evidence/proof/41.json",receipts=self.proof["jobs"]))
        write(e/"proof/41.json",proof)
        ledger.sync(e)
        item,=dashboard.snapshot(self.root)["traces"]
        self.assertFalse(item["jobIds"])
        self.assertFalse(item["coverage"]["direct"])
        self.assertEqual(item["coverage"]["prior"]["direct"],["raw.input"])
        proof["evidence"]["receipts"]["origin"]["alpha"]="bad"
        write(e/"proof/41.json",proof)
        ledger.sync(e)
        item,=dashboard.snapshot(self.root)["traces"]
        self.assertNotIn("prior",item["coverage"])

    def test_expand_is_not_a_global_veto_or_a_mapping(self):
        path=self.plans/"branch.plan.txt"
        text=plan("dm.score",[("raw.events","code")],"code#1")
        expand="(3) Expand\nInput [1]: [code#1]\nArguments: [[code#1], [null]], [code#1]\n"
        path.write_text(expand+text)
        self.assertFalse(projected_columns(path,1,0,branches=True)[1]["value"])
        path.write_text(expand.replace("code#1","other#5")+text)
        self.assertTrue(projected_columns(path,2,0,branches=True)[1]["value"])

    def test_same_row_zero_keeps_separate_queue(self):
        self.publish()
        z=self.batch/"zero-trace/private"
        TraceQueue(z,Fixture(self.root/"fixture")).dispatch([Ready("metric","alpha","SELECT v FROM raw.input")])
        write(z.parent/"进度状态.json",{"41":dict(table="raw.input",field="v",status="核对中",
             query_refs=["private/execution/dynamic-onesql/receipts/alpha/metric.json"])})
        self.assertEqual(self.cli("ledger","--work",z)["changed"],1)
        d=dashboard.snapshot(self.root)
        states={t["source"]:t for t in d["traces"]}
        self.assertEqual(len(states["迁移"]["jobIds"]),4)
        job,=states["双零"]["jobIds"]
        self.assertEqual(d["jobs"][job]["work"],"zero-trace/private")
        self.assertEqual(states["双零"]["reads"],["raw.input"])

    def test_recovery_rebuilds_attribution_from_queue_and_checks_table(self):
        self.publish()
        with sqlite3.connect(self.db) as db:
            db.execute("DELETE FROM migration_requests")
        p=self.e/"pairs.json"
        row=json.loads(p.read_bytes())["41"]
        ids=[self.proof["jobs"]["origin"][side] for side in ledger.SIDES]
        write(p,{"41":dict(row,job="origin",ids=ids)})
        ledger.sync(self.e)
        item,=dashboard.snapshot(self.root)["traces"]
        self.assertFalse(item["checks"])
        self.assertEqual(item["receiptGaps"],1)
        self.assertEqual(len(item["jobIds"]),4)
        with sqlite3.connect(self.db) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM migration_requests").fetchone()[0],2)

    def test_replay_concurrency_does_not_duplicate_events(self):
        from concurrent.futures import ThreadPoolExecutor
        self.publish()
        with ThreadPoolExecutor(3) as pool:
            totals=list(pool.map(ledger.sync,[self.e]*3))
        self.assertEqual([v["changed"] for v in totals],[0,0,0])
        with sqlite3.connect(self.db) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM migration_events").fetchone()[0],1)

    def test_reject_target_before_submission_and_quarantine_stale_pair(self):
        queue=TraceQueue(self.e,Fixture(self.root/"fixture"))
        for stmt in ("SELECT value FROM dm.score WHERE logymd='2032-02-03'",
                     "SELECT value FROM dm.score WHERE logymd='2032-02-04' OR 1=1",
                     "SELECT value FROM dm.score WHERE logymd='2032-02-04' AND id=4",
                     "SELECT value FROM dm.score",
                     "SELECT other AS value FROM dm.score WHERE logymd='2032-02-04'"):
            with self.subTest(sql=stmt),self.assertRaises(ValueError):
                queue.enqueue([Ready("metric","alpha",stmt)])
        self.assertEqual(dashboard.snapshot(self.root)["jobs"],[])
        self.publish()
        # Both sides still have real successful receipts, but for another partition.
        self.db.unlink()
        self.row["part"]="logymd='2032-02-05'"
        write(self.batch/"source_rows.json",dict(rows=[self.row]))
        write(self.batch/"progress_state.json",{"41":self.row})
        write(self.e/"proof/41.json",dict(self.proof,part=self.row["part"]))
        pairs=json.loads((self.e/"pairs.json").read_bytes())
        pairs["41"]["part"]=self.row["part"]
        write(self.e/"pairs.json",pairs)
        ledger.sync(self.e)
        t,=dashboard.snapshot(self.root)["traces"]
        self.assertEqual(t["targetIssue"],"partition")
        self.assertFalse(t["checks"])
        self.assertIsNone(t["first"])

    def test_grouped_values_and_tag_must_correspond_to_declared_row(self):
        from target_scope import check
        target=dict(kind="group",sets=[["40","41"],["42"]])
        stmt=("SELECT '40' AS fid, ARRAY(SUM(amount),SUM(value)) AS vals, "
              "ARRAY(COUNT(amount),COUNT(value)) AS counts FROM dm.score WHERE logymd='2032-02-04' "
              "UNION ALL SELECT '42' AS fid, ARRAY(SUM(other)) AS vals, ARRAY(COUNT(other)) AS counts "
              "FROM dm.other WHERE logymd='2032-02-01'")
        self.assertIsNone(check(self.row,target,stmt,"SPARK"))
        for bad in (stmt.replace("SUM(value)","SUM(other)"),stmt.replace("'40'","'42'"),
                    stmt.replace("COUNT(value)","COUNT(other)"),stmt.replace("02-04","02-01"),
                    stmt.replace("dm.score","dm.other"),stmt+" LIMIT 1",
                    stmt.replace("ARRAY(SUM(other)) AS vals, ARRAY(COUNT(other)) AS counts",
                                 "ARRAY(COUNT(other)) AS counts, ARRAY(SUM(other)) AS vals")):
            self.assertTrue(check(self.row,target,bad,"SPARK"))

    def test_exact_reuse_is_bound_to_source_branch(self):
        write(self.e/"targets.json",{"alias":{"keys":["41"]}})
        reqs=[dict(name=name,env=env,sql="SELECT value FROM dm.score WHERE logymd='2032-02-04'",
                   permission="scope",snapshot="frozen-123") for name in ("original","alias") for env in ledger.SIDES]
        write(self.root/"jobs",dict(requests=reqs))
        out=self.cli("dispatch",self.root/"jobs","--work",self.e,"--fixture",self.root/"fixture")
        aliases={r["env"]:r for r in out["receipts"] if r["job"]=="alias"}
        self.assertTrue(all(r["mode"] in ("inflight","exact-cache") for r in aliases.values()))
        pairs={"41":dict(self.row,job="alias",ids=[aliases[s]["queryId"] for s in ledger.SIDES],verdict="diff")}
        def issues():
            return ledger.target_issues(self.e,{"41":self.row},pairs,{})
        self.assertEqual(issues(),{})
        with closing(sqlite3.connect(self.e/ledger.QUEUE)) as db,db:
            db.execute("UPDATE jobs SET source=NULL WHERE name='alias'")
        self.assertEqual(issues(),{"41":"receipt"})

    def test_scan_partition_scopes_historical_intermediate_and_rejects_future_or_other_day(self):
        root=self.plans/"score.plan.txt"
        root.write_text(plan("dm.score",[("dim.stage","n")],"n#1").replace("Output [1]: [n#1]",
            "Output [1]: [n#1]\nPartitionFilters: [(ds#2 = 2032-02-03)]"))
        write(self.plans/"writers.json",[dict(table="dm.score",file=root.name,days=["2032-02-04"],
            start="2032-02-05T00:00:00.000GMT"),dict(table="dim.stage",task=12,file="now.plan.txt",days=["2032-02-04"])])
        (self.plans/"now.plan.txt").write_text(plan("dim.stage",[("raw.wrong","a")],"a#1").replace("value#9","n#9"))
        prior=self.root/"batches/2032-02-04/evidence/plans"
        prior.mkdir(parents=True)
        producer=prior/"old.plan.txt"
        entry=dict(table="dim.stage",file=producer.name,task=12,scheduled="2032-02-03")
        for date,end,count in (("2032-02-03","2032-02-04",2),("2032-02-02","2032-02-04",1),
                               ("2032-02-03","2032-02-06",1)):
            producer.write_text(plan("dim.stage",[("raw.events","a")],"a#1").replace("value#9","n#9")
                                .replace("serde","serde, [ds=Some("+date+")]"))
            write(prior/"writers.json",[dict(entry,finish=end+"T00:00:00.000GMT")])
            item=dict(self.row,dates=["2032-02-04"])
            edges,_,_=ledger.Plans(self.e).path(item,[root.name])
            self.assertEqual(len(edges),count)
            self.assertNotIn("raw.wrong",str(edges))
            if count==2:
                self.assertEqual(edges[1][0],"raw.events.a")
                self.assertIn(["plan","prior_plan"],edges[1][2])

    def test_value_arms_exclude_predicate_and_order_columns(self):
        for i,expr in enumerate(("max_by(amount#1, flag#2)#30","sum(if ((flag#2 = 1)) amount#1 else 0)#31",
                                 "sum(CASE WHEN (flag#2 > 0) THEN cast(amount#1 as double) END)#32",
                                 "cast(amount#1 as double) / 100.0",
                                 "get_json_object(amount#1, $.nested)")):
            path=self.plans/"derived.plan.txt"
            path.write_text(plan("dm.score",[("raw.values","amount"),("raw.tags","flag")],expr))
            _,cols,_=projected_columns(path,i,0,branches=True)
            self.assertEqual({name for name,_ in cols["value"]},{"raw.values.amount"},expr)

    def test_expanded_array_uses_declared_tag_and_bound_value(self):
        from target_scope import check
        meta=dict(kind="expanded",keys=["41","52"])
        sql="""SELECT '41' fid,'__scope__' ky,COUNT(value) nn,0 entries,0 ndist,0 val0,0 aux
               FROM dm.score WHERE logymd='2032-02-04'
               UNION ALL SELECT x.fid,u.pos ky,0 nn,COUNT(u.v) entries,COUNT(DISTINCT u.v) ndist,
               SUM(u.v) val0,SUM(u.v) aux FROM dm.score t
               CROSS JOIN UNNEST(ARRAY['41','52'],ARRAY[t.value,t.other]) AS x(fid,arr)
               CROSS JOIN UNNEST(x.arr) WITH ORDINALITY AS u(v,pos)
               WHERE logymd='2032-02-04' GROUP BY x.fid,u.pos"""
        self.assertIsNone(check(self.row,meta,sql,"PRESTO"))
        for bad in (sql.replace("x.arr","t.other"),sql.replace("t.value,t.other","t.other,t.value"),
                    sql.replace("SUM(u.v)","SUM(t.other)"),sql.replace("'41','52'","'52','41'")):
            self.assertTrue(check(self.row,meta,bad,"PRESTO"))
