"""Offline checks for physical UNION lineage and scoped, cross-batch results."""
from hashlib import sha256
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from dashboard_history import signature
from dashboard_lineage import migration_records, proof_edges
from dashboard_samples import ENVS, _tie


PLAN = """== Physical Plan ==
Execute InsertIntoHiveTable (9)
+- AdaptiveSparkPlan (8)
   +- == Final Plan ==
      * Project (7)
      +- Union (6)
         :- * Project (2)
         :  +- Scan hive app.summary (1)
         +- * Project (5)
            +- Scan hive app.daily (4)
   +- == Initial Plan ==
      Scan hive other.source (3)

(1) Scan hive app.summary
Output [2]: [k#1, device#2]

(2) Project
Output [2]: [k#1, device#2]

(3) Generate
Output [2]: [k#1, device#2]

(4) Scan hive app.daily
Output [2]: [device#3, k#4]

(5) Project
Output [2]: [k#4, device#3]

(6) Union

(7) Project
Output [1]: [device#2 AS device#7]

(8) AdaptiveSparkPlan
Output [1]: [device#7]

(9) Execute InsertIntoHiveTable
Input [1]: [device#7]
Arguments: app.summary, [logymd=Some(2030-02-01)]
"""


class UnionFieldTest(unittest.TestCase):
    def edges(self, text):
        with tempfile.TemporaryDirectory() as name:
            path = Path(name)/"test.plan.txt"
            path.write_text(text)
            return list(proof_edges(path.parent, [path.name], dict(table="app.summary",
                                    field="device", dates=["2030-02-01"])))

    def test_slot_not_name_and_self_read(self):
        self.assertEqual(self.edges(PLAN), [["app.daily.device","app.summary.device",
                                             [["plan","union"],["plan","self_read"]]]])
        swapped = PLAN.replace("[k#4, device#3]", "[device#3, k#4]")
        self.assertEqual(self.edges(swapped)[0][0], "app.daily.k")

    def test_reject_incomplete_or_transformed_branch(self):
        for before, after in [("k#4, device#3","k#4"), ("k#4, device#3", "k#4, abs(device#3) AS d#42"),
                              ("device#3, k#4","device#42, k#4"), ("(5) Project","(5) Generate"),
                              ("2030-02-01","2030-02-03"), ("device#7]\nArguments","other#7]\nArguments")]:
            with self.subTest(after=after):
                self.assertEqual(self.edges(PLAN.replace(before,after)), [])

    def test_tie_requires_both_logs_and_matching_scope(self):
        date = "2030-02-01"
        item = dict(origin="app.daily.device", first="app.daily", table="app.summary", field="device",
                    dates=[date], fieldEdges=self.edges(PLAN)+[
                        [f"app.{k}.device","app.daily.device",[["plan","row_number"]]]
                        for k in ("log","pay")])
        def event(d):
            return dict(a="a",z="z",pkg="pkg",app="app",dt=date,tm="123",d=d,event="login")
        records = [[event("a")],[event("b")]]
        ev = dict(key=signature(["a","z"]),time="123",options=2)
        tables = {"app.log":[[records[0]+records[1],records[1]+records[0]]],"app.pay":[[[],[]]],
                  "app.daily":[records],"app.summary":[records]}
        check = lambda: _tie(item,ev,tables)
        self.assertEqual(check()["sources"],{"app.log":"equal","app.pay":"empty"})
        tables["app.log"][0][1].append(event("a"))
        self.assertIsNone(check())
        tables["app.log"][0][1].pop()
        ev["key"] = signature(["other","z"])
        self.assertIsNone(check())


class SampleReceiptTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.folder = root/"2030-02-02"/"evidence"
        self.old = root/"2030-01-22"/"evidence"
        self.jobs = []
        self.day = "2030-01-03"
        self.date = "2030-02-01"
        rec = dict(table="app.role", field="last_country", status="✅ 已完成", row="92",
                   firstDiffTarget="app.daily.source_region", part="ds="+self.date)
        self.put(self.folder.parent/"progress_state.json",[rec])
        refs, prev = {}, []
        for env, value in zip(ENVS, ["x","y"]):
            for job, table, data in [
                ("one","app.role",dict(a="secret",z="zone",dt=self.date,f92=value)),
                ("two","app.account",dict(a="secret",dt=self.date,f92=value)),
                ("three","app.account",dict(a="secret",dt=self.day,f92=value)),
                ("four","app.daily",dict(a="secret",dt=self.day,ad=value,tm="2030-01-03 00:00:00"))]:
                qid = env+job
                refs.setdefault(job,{})[env] = qid
                raw = self.put(self.folder/"sql"/f"{job}.{env}.json",[data])
                self.put(self.folder/"execution/dynamic-onesql/receipts"/env/(job+".json"),
                         dict(success=True,job=job,env=env,queryId=qid,rows=1,result_sha256=sha256(raw).hexdigest()))
                self.jobs.append(dict(name=job,env=env,qid=qid,work="evidence",state="done",tables=[table]))
        for index, (name, table) in enumerate([("events","app.sdk"),("post","app.callback"),
                                              ("origin","app.daily"),("saved","app.rollup")]):
            ids = []
            for i, env in enumerate(ENVS):
                qid = str(2*index+i)*32
                ids.append(qid)
                data = dict(events=dict(source_key="id",raw_ms="10000",activity_kind="install",
                                        network_name="net",country="x",tm=str(i)),
                            post=dict(reference_key="id",device_key="private",tm="2030-01-03 00:00:00",country="y"),
                            origin=dict(a="secret",add_step="10",device_key="private",source_key="id",dt=self.day,
                                        time="2030-01-03 00:00:00",source_region="xy"[i]),
                            saved=dict(a="secret",event_day=self.day,time="2030-01-03 00:00:00",
                                       source_region="xy"[i]))[name]
                physical = name+"-retry" if index==i==0 else name
                self.put(self.old/"sql"/f"{physical}.{env}.json",[data])
                sql = ("SELECT * FROM "+table).encode()
                (self.old/"sql"/(physical+".sql")).write_bytes(sql)
                self.put(self.old/"execution"/f"{physical}.{env}.json",
                         dict(job=physical,env=env,success=True,query_ids=[qid],members=[physical],
                              file=physical+".sql",sha256=sha256(sql).hexdigest()))
            prev.append(f"{name} {ids[0]} / {ids[1]}")
        self.put(self.old/"execution/retry9.json", {"alpha.events":"events-retry"})
        prior = dict(file="../2030-01-22/work_state.json",row="9",reason="private",receipts="；".join(prev))
        self.put(self.old.parent/"work_state.json",{"9":dict(rec,row="9",receipts=prior["receipts"],sampleSummary="private")})
        old = dict(key=["secret","zone","app"],originalValues=["x","y"],attributionDay=self.day,
                   field="source_region",detail=dict(enriched="x",callback="y",time="2030-01-03 00:00:00",
                                                      matchedCallbacks=1,matchedInstalls=1))
        self.put(self.old/"evidence.proof.json",{"9":[old]})
        self.doc = dict(rec, jobs=refs, verdict=rec["firstDiffTarget"],
                        evidence=dict(source="../../2030-01-22/evidence/evidence.proof.json",prior=prior,
                                      key=signature(["secret","zone"]),date=self.day))
        self.path = self.folder/"proof/92.json"
        self.put(self.path,self.doc)

    def put(self,path,obj):
        path.parent.mkdir(parents=True,exist_ok=True)
        raw = json.dumps(obj).encode()
        path.write_bytes(raw)
        return raw

    def read(self):
        row, = migration_records(self.folder,self.jobs,[])
        self.assertEqual(row["extent"], "registered")
        self.assertEqual(len(row["jobIds"]),8)
        self.assertEqual(row["fieldEdges"],[])
        self.assertNotRegex(json.dumps(row),"secret|private")
        return row

    def test_previous_pair_not_counted_as_current(self):
        self.assertEqual(self.read()["sampleProof"]["sources"],
                         {"app.callback":"callback","app.sdk":"sdk","app.rollup":"carry"})
        self.put(self.old/"execution/retry9.json",{})
        self.assertNotIn("sampleProof",self.read())

    def test_mismatch_keeps_registration_only(self):
        for key,value in (("date",self.date),("key","incorrect"),("source","../../other/path")):
            self.put(self.path,dict(self.doc,evidence=dict(self.doc["evidence"],**{key:value})))
            self.assertNotIn("sampleProof",self.read())
        self.put(self.path,self.doc)
        self.put(self.folder/"sql/three.beta.json",[])
        self.assertNotIn("sampleProof",self.read())

    def test_duplicate_on_one_side_invalidates_sample(self):
        path=self.old/"sql/post.beta.json"
        self.put(path,json.loads(path.read_bytes())*2)
        self.assertNotIn("sampleProof",self.read())
