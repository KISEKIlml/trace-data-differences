"""Local dashboard integration against a working queue. No production transport."""

import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

SKILL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SKILL / "scripts"))
from dashboard import snapshot, sql_tables
from dispatch import Fixture
from trace_queue import TraceQueue, Ready


class DashboardTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.work = self.root / "batches/2030-01-01/evidence"
        file = self.root / "fixture.json"
        file.write_text(json.dumps({"rows":{"east":{"app.events":[{"id":1,"ds":"A"}]}}}))
        self.driver = Fixture(file)
        self.queue = TraceQueue(self.work, self.driver)
        self.query = "SELECT id FROM app.events WHERE ds='A' AND id=1"

    def server(self):
        child = subprocess.Popen([str(SKILL / "trace"), "dashboard", "--work", str(self.root), "--port", "0"],
                                 text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        def cleanup():
            child.terminate()
            child.communicate(timeout=8)
        self.addCleanup(cleanup)
        base = child.stdout.readline().strip()
        self.assertTrue(base.startswith("http://127.0.0.1:"))
        return base

    def test_live_api_waiting_active_complete_cache_and_refresh(self):
        base = self.server()
        def get(tag=""):
            with urlopen(Request(base+"api", headers={"If-None-Match":tag}), timeout=5) as response:
                return json.load(response), response.headers["ETag"]
        with urlopen(base,timeout=5) as response:
            page = response.read().decode()
            self.assertIn("setInterval(refresh,5000)", page)
        ids = self.queue.enqueue([Ready(str(n),"east",self.query,solo=True) for n in range(3)])
        first, tag = get()
        self.assertEqual([j["state"] for j in first["jobs"]], ["waiting"]*3)
        self.assertEqual(first["runs"], [])
        with self.assertRaises(HTTPError) as unchanged:
            get(tag)
        self.assertEqual(unchanged.exception.code,304)
        self.assertGreaterEqual(float(unchanged.exception.headers["X-Trace-Time"]),first["now"])
        gate = threading.Event()
        started = threading.Barrier(3,timeout=6)
        fetch = self.driver.fetch
        def hold(*args):
            if not gate.is_set():
                started.wait()
                gate.wait(timeout=10)
            return fetch(*args)
        self.driver.fetch = hold
        thread = threading.Thread(target=self.queue.wait,args=(ids,))
        thread.start()
        try:
            started.wait()
            current, second_tag = get(tag)
            self.assertEqual([j["state"] for j in current["jobs"]], ["active","active","waiting"])
            self.assertEqual(len(current["runs"]), 2)
            self.assertTrue(all(r["claimed"] and not r["estimated"] for r in current["runs"]))
        finally:
            gate.set()
            thread.join(timeout=10)
        final, _ = get(second_tag)
        self.assertEqual([j["state"] for j in final["jobs"]], ["done"]*3)
        for job in final["jobs"]:
            self.assertGreaterEqual(job["wait"],0)
            self.assertEqual(job["tables"],["app.events"])
        for path in ("api?batch=../../outside", "scripts/trace.py"):
            with self.assertRaises(HTTPError) as missing:
                urlopen(base+path,timeout=5)
            self.assertEqual(missing.exception.code,404)

    def test_live_projection_is_scoped_and_does_not_imply_field_ownership(self):
        from trace_plans import sql_projection_inputs
        sql = ("WITH t AS (SELECT e.id, sum(e.amount) gross FROM app.events e "
               "WHERE e.day='private-date' GROUP BY e.id) "
               "SELECT t.gross,b.rate,ambiguous FROM t JOIN app.fx b ON t.id=b.key")
        self.assertEqual(sql_projection_inputs(sql,"PRESTO"),
                         {"app.events":["id","amount"],"app.fx":["rate"]})
        self.assertEqual(sql_projection_inputs("select count(*), 'secret' x from app.a","SPARK"),{})
        self.assertEqual(sql_projection_inputs("select bad( from","SPARK"),{})
        self.queue.enqueue([Ready("live","east",self.query)])
        job = snapshot(self.root)["jobs"][0]
        self.assertEqual(job["readColumns"],{"app.events":["id"]})
        self.assertNotIn("fields",job)
        self.assertNotIn("traceRow",job)
        self.assertNotIn(self.query,json.dumps(job))

    def test_merged_and_reused_requests_do_not_inflate_attempts_or_leak_sql(self):
        schema = {"partitionKeys":["ds"],"sampleKeys":["id"],"columns":[
            {"name":"id","type":"int"},{"name":"ds","type":"string"}]}
        def request(name, num):
            return Ready(name, "east", self.query.replace("id=1","id="+str(num)),
                         "private-reader", "snapshot-secret", schema=schema)
        self.queue.dispatch([request("a",1),request("b",2)])
        self.queue.dispatch([request("copy",1)])
        before = self.queue.database.read_bytes()
        result = snapshot(self.root)
        self.assertEqual(before,self.queue.database.read_bytes())
        self.assertEqual(len(result["runs"]),1)
        self.assertEqual(len({j["qid"] for j in result["jobs"]}),1)
        self.assertEqual([j["mode"] for j in result["jobs"]],["batched","batched","exact-cache"])
        self.assertIsNone(result["jobs"][2]["wait"])
        for value in ("snapshot-secret","private-reader","SELECT id"):
            self.assertNotIn(value,json.dumps(result))

    def test_plan_edges_are_evidence_backed_and_scope_follows_new_batches(self):
        self.queue.enqueue([Ready("first","east",self.query)])
        plans = self.work/"plans"
        plans.mkdir()
        (plans/"writers.json").write_text(json.dumps([
            {"table":"app.events","inputs":["core.clean","ql.io"],"application":"job1"},
            {"table":"core.clean","input_tables":["raw.events"],"application":"job2"}]))
        db = self.root/"ledger.db"
        with sqlite3.connect(db) as con:
            con.execute("CREATE TABLE producers(metadata,sql)")
            meta = {"environment":"east","instance":"id3","kind":"as_run","status":"succeeded",
                    "table":"ads.stat","dialect":"spark"}
            con.execute("INSERT INTO producers VALUES (?,?)",(json.dumps(meta),
                        "INSERT OVERWRITE ads.stat SELECT id FROM app.events"))
        con.close()
        old = snapshot(self.root,db)
        self.assertEqual([(a,b) for a,b,_ in old["edges"]],
                         [("app.events","ads.stat"),("core.clean","app.events"),("raw.events","core.clean")])
        self.assertEqual(sql_tables("WITH q AS (SELECT * FROM a.t) SELECT * FROM q JOIN b.t ON 1=1","presto"),
                         ["a.t","b.t"])
        TraceQueue(self.root/"batches/2030-01-02/evidence", self.driver)
        self.assertEqual(snapshot(self.root)["batch"],"2030-01-02")
        self.assertEqual(snapshot(self.root,batch=old["batch"])["jobs"],old["jobs"])

    def test_legacy_tickets_and_pre_timing_schema(self):
        fifo = self.work/"execution/fifo"
        fifo.mkdir()
        (fifo/"east.legacy.json").write_text(json.dumps(dict(job="legacy",env="east",state="done",
                              queued=1,claimed=5,query_ids=["q1","q1"])))
        (self.work/"sql/legacy.sql").write_text(self.query)
        self.queue.dispatch([Ready("new","east",self.query)])
        with sqlite3.connect(self.queue.database) as db:
            db.execute("UPDATE batches SET claimed_ns=NULL")
        db.close()
        d = snapshot(self.root)
        self.assertTrue(d["jobs"][0]["estimated"])
        self.assertEqual(d["jobs"][1]["wait"],4)
        self.assertEqual(len(d["runs"]),2)

    def test_progress_changes_etag_without_queue_updates_and_keeps_rows_separate(self):
        root = self.work.parent
        state = root / "progress_state.json"
        common = dict(table="app.events", field="id", part="ds='2030-02-01' AND id='secret-key'")
        first = dict(common, row=2, status="追溯中", firstDiffTarget="core.clean.id", firstDiffLayer="DWD")
        second = dict(common, row=3, status="⛔ 上游缺权", firstDiffTarget="raw.events.id")
        state.write_text(json.dumps({"2":first, "3":second}))
        (self.work/"pairs.json").write_text(json.dumps({"2":dict(common, verdict="diff"),
                                                        "3":dict(common, part="other", verdict="equal")}))
        base = self.server()
        with urlopen(base+"api",timeout=5) as response:
            tag = response.headers["ETag"]
            a,b = json.load(response)["traces"]
        self.assertIsNone(a["first"])
        self.assertNotIn("firstLayer",a)
        self.assertEqual(a["checks"], [["app.events","id","different"]])
        self.assertFalse(b["checks"])
        first.update(status="✅ 已完成")
        state.write_text(json.dumps({"2":first, "3":second}))
        with urlopen(Request(base+"api",headers={"If-None-Match":tag}),timeout=5) as response:
            self.assertNotEqual(tag,response.headers["ETag"])
            result = json.load(response)
        self.assertNotIn("secret-key",json.dumps(result))
        a,b = result["traces"]
        self.assertEqual((a["first"],a["extent"],a["dates"]),("core.clean","registered",["2030-02-01"]))
        self.assertEqual(a["firstLayer"],"DWD")
        self.assertIsNone(b["first"])
        self.assertEqual(result["edges"],[])  # A first difference is not a physical dependency.

    def test_proof_requires_matching_row_partition_receipt_and_environment(self):
        self.queue.dispatch([Ready("e1","east",self.query)])
        qid = snapshot(self.root)["jobs"][0]["qid"]
        proof = self.work/"proof"
        proof.mkdir()
        row = dict(row=7,table="dm.metric",field="count",part="day=1",status="✅ 已完成",
                   firstDiffTarget="core.clean.count")
        (self.work.parent/"progress_state.json").write_text(json.dumps([row]))
        for overrides,reads,first in [
            ({},["app.events"],"core.clean"),
            ({"part":"other"},[],"core.clean"),
            ({"jobs":{"e1":{"west":qid}}},[],"core.clean"),
            ({"jobs":{"e1":{"east":"stale"}}},[],"core.clean"),
            ({"verdict":"core.other.count"},["app.events"],None),
        ]:
            item = dict(row,jobs={"e1":{"east":qid}},verdict=row["firstDiffTarget"])
            (proof/"7.json").write_text(json.dumps({**item,**overrides}))
            trace = snapshot(self.root)["traces"][0]
            self.assertEqual((trace["reads"],trace["first"]),(reads,first))

    def test_real_scan_wins_over_index_and_cycle_terminates(self):
        plans = self.work/"plans"
        plans.mkdir()
        (plans/"writers.json").write_text(json.dumps([
            dict(table="wrong.sink",inputs=["fake.input"],file="a.plan.txt"),
            dict(table="core.clean",inputs=["raw.events","app.events"])]))
        (plans/"a.plan.txt").write_text("+- Scan hive core.clean (1)\n(2) Execute InsertIntoHiveTable\n"
                                         "Input [1]: [id]\nArguments: app.events, org.apache.hadoop.hive.ql.io\n")
        zero = self.work.parent/"zero-trace"
        zero.mkdir()
        (zero/"进度状态.json").write_text(json.dumps({"81":dict(table="app.events",field="id",status="待核实")}))
        result = snapshot(self.root)
        self.assertEqual(result["traces"][0]["row"],"81")
        self.assertEqual({(a,b) for a,b,_ in result["edges"]},
                         {("core.clean","app.events"),("app.events","core.clean"),("raw.events","core.clean")})

    def test_parallel_target_attribution_is_private_and_independent_from_sharing(self):
        from trace import connect, digest, plain, save
        from sample import automatic
        db = self.work.parent/"trace.db"
        template = automatic()["fields"][0]
        first, second = [dict(template, id=name, table="dm."+name) for name in ("alpha", "beta")]
        with connect(db) as con:
            save(con, {"field":first})
            save(con, {"field":second})
        con.close()
        jobs = [Ready(field["id"], "east", self.query, "private-reader", "frozen-15",
                      trace_ref=digest(plain(field))) for field in (first,second)]
        jobs += [Ready("legacy","east",self.query,solo=True),
                 Ready("stale","east",self.query,solo=True,trace_ref=digest(plain(dict(first,column="other"))))]
        ids = self.queue.enqueue(jobs)
        data = snapshot(self.root)
        self.assertEqual([r.get("traceRow") for r in data["jobs"]], ["alpha","beta",None,None])
        self.assertEqual([r["state"] for r in data["jobs"][:2]],["waiting","linked"])
        self.assertNotIn(jobs[0].trace_ref,json.dumps(data))
        self.assertNotIn("private-reader",json.dumps(data))
        self.queue.wait(ids)
        data = snapshot(self.root)
        self.assertEqual(data["jobs"][0]["qid"],data["jobs"][1]["qid"])
        self.assertEqual([r.get("traceRow") for r in data["jobs"]], ["alpha","beta",None,None])

    def test_record_bound_shared_requests_and_same_named_scan_columns(self):
        # Three fields on the same table. The first two share the exact receipt.
        self.queue.dispatch([Ready("same","east",self.query)])
        qid = snapshot(self.root)["jobs"][0]["qid"]
        records = [dict(row=i,table="dm.out",field=col,part="ds='A'",status="✅ 已完成",
                        firstDiffTarget="app.events.id") for i,col in enumerate(("a","b","c"),1)]
        (self.work.parent/"progress_state.json").write_text(json.dumps(records))
        proof, plans = self.work/"proof",self.work/"plans"
        proof.mkdir()
        plans.mkdir()
        text = ("(1) Scan hive other.events\nOutput [1]: [id#8]\n"
                "(2) Scan hive app.events\nOutput [1]: [id#4]\n"
                "(3) Project\nOutput [3]: [id#4 AS a#9, id#8 AS b#10, abs(id#4) AS c#11]\n"
                "(4) Execute InsertIntoHiveTable\nInput [3]: [a#9, b#10, c#11]\nArguments: dm.out, serde\n")
        path = plans/"run.plan.txt"
        path.write_text(text)
        for row in records:
            file = proof/(str(row["row"])+".json")
            file.write_text(json.dumps(dict(row,production=[path.name],verdict=row["firstDiffTarget"],
                                            jobs={"same":{"east":qid if row["row"]<3 else "old"}})))
        data = snapshot(self.root)
        self.assertEqual(len(data["jobs"]),1)
        a,b,c = data["traces"]
        self.assertEqual((a["jobIds"],b["jobIds"],c["jobIds"]),([0],[0],[]))
        self.assertEqual(a["fieldEdges"][0][:2],["app.events.id","dm.out.a"])
        self.assertEqual(b["fieldEdges"][0][:2],["other.events.id","dm.out.b"])
        self.assertEqual(c["fieldEdges"],[])
        path.write_text("(0) Union\n"+text)
        self.assertFalse(any(t["fieldEdges"] for t in snapshot(self.root)["traces"]))
