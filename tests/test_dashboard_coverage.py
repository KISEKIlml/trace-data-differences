"""Checks for receipt identity, display limits and payment-window counterexamples."""
from datetime import date,timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"scripts"))
from dashboard_coverage import files_index,bind,prior_link
from dashboard_lineage import projected_columns
from dashboard_payments import exchange,truncated
from dashboard_history import signature


class CoverageTest(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.d=Path(temp.name)

    def test_packed_id_never_imports_sibling(self):
        for name in ("first","other"):
            (self.d/(name+".sql")).write_text("select x from app."+name)
            for side,digit in (("alpha","1"),("beta","2")):
                root=self.d/(name+"."+side)
                Path(str(root)+".log").write_text("queryId: "+digit*32)
                Path(str(root)+".json").write_text('[{"value":null}]')
        record=dict(receipts="first "+"1"*32+" / "+"2"*32)
        reads,single,both,same=bind(record,None,*files_index([self.d]))
        self.assertEqual((reads,single,both,same),({"first":["app.first"]},[],["app.first"],["app.first"]))
        self.assertFalse(bind(dict(receipts="1"*32+" / "+"2"*32),None,*files_index([self.d]))[2])
        (self.d/"first.beta.json").write_text("[]")
        self.assertFalse(bind(record,None,*files_index([self.d]))[3])

    def test_rejected_receipt_is_not_a_read(self):
        d=self.d/"sql"
        d.mkdir()
        (d/"q.sql").write_text("select x from app.raw")
        (d/"q.beta.log").write_text("queryId: "+"1"*32)
        (d/"q.beta.json").write_text('[]')
        rd=self.d/"execution/dynamic-onesql/receipts/beta"
        rd.mkdir(parents=True)
        r=dict(success=True,job="q",env="beta",queryId="1"*32,result_sha256="wrong")
        (rd/"q.json").write_text(json.dumps(r))
        self.assertFalse(files_index([d])[0])
        r["result_sha256"]=hashlib.sha256(b'[]').hexdigest()
        (rd/"q.json").write_text(json.dumps(r))
        self.assertTrue(files_index([d])[0])

    def test_prior_field_and_receipts_must_match(self):
        prev=self.d/'2030-01-01'
        prev.mkdir()
        old=dict(field="f",table="app.a",firstDiffTarget="app.b.f",sampleSummary="same",receipts="pair")
        (prev/"work_state.json").write_text(json.dumps({"3":old}))
        ref=dict(file="../2030-01-01/work_state.json",row="3",reason="same",receipts="pair")
        doc=dict(evidence=dict(previous=ref,samples=[dict(matchedParams=[])]))
        def check():
            return prior_link(self.d/"2030-01-02/evidence",{},dict(field="f",table="app.a",origin="app.b.f"),doc)
        self.assertTrue(check()["unbound"])
        ref["receipts"]="changed"
        self.assertIsNone(check())

    def test_other_interval_label_does_not_discard_sibling(self):
        plan=self.d/"p.plan.txt"
        plan.write_text("(1) Scan hive app.source\nOutput [2]: [a#1, b#2]\n"
                        "(2) Project\nOutput [2]: [CASE WHEN (a#1 > 0) THEN 1、[1,2) ELSE other END AS band#3, "
                        "coalesce(cast(b#2 as bigint), 0) AS value#4]\n"
                        "(3) Execute InsertIntoHiveTable\nInput [2]: [band#3, value#4]\nArguments: app.target, serde\n")
        _,cols,_=projected_columns(plan,0,0)
        self.assertEqual(cols["value"],{("app.source.b",("cast_default",))})
        self.assertFalse(cols["band"])

    def test_daily_quotes_require_full_unambiguous_window(self):
        end=date(2030,1,31)
        days=[str(end-timedelta(days=i)) for i in range(31)]
        hist=[[dict(dt=d,c="EUR",rate=str(i+1)) for d in days] for i in range(2)]
        quotes=[[dict(x,tm=x["dt"]+" 00:00:00") for x in group] for group in hist]
        means,changed=exchange([quotes],hist,{"EUR"},end)
        self.assertEqual(means[1]["EUR"],Decimal(2))
        self.assertEqual(len(changed),31)
        quotes[0].append(quotes[0][0])
        with self.assertRaises(ValueError):
            exchange([quotes],hist,{"EUR"},end)
        quotes[0].pop()
        hist[0].pop()
        with self.assertRaises(ValueError):
            exchange([quotes],hist,{"EUR"},end)

    def test_integer_boundary_and_duplicates(self):
        item=dict(table="app.out",first="app.charge",field="example_running_total",dates=["2030-01-02"],row="3")
        def pair(col,values,day):
            return [[[dict(a="a",z="z",dt="2030-01-0"+str(day),**{col:v})] for v in values]]
        hits=[dict(key=signature(("a","z")),feature=["2.00","1.99"],values=["2","1"])]
        t={"app.out":pair("f3",["2","1"],2),"app.profile":pair("f3",["2","1"],2),
           "app.wide":pair("running_value",["2.00","1.99"],1),"app.charge":pair("running_value",["2.00","1.99"],1),
           "app.balance":pair("amt",["1.995","1.995"],1)}
        for side in t["app.balance"][0]:
            side[0]["amt1"]="0"
        self.assertEqual(truncated(item,t,hits)["count"],1)
        t["app.balance"][0][1].append(t["app.balance"][0][1][0])
        self.assertIsNone(truncated(item,t,hits))

    def test_batch_publication_and_replay_are_automatic_and_scoped(self):
        from dashboard import snapshot
        batch=self.d/"batches/2030-05-20"
        evidence=batch/"evidence"
        for folder in ["plans","proof","sql"]:
            (evidence/folder).mkdir(parents=True)
        ids={"alpha":"1"*32,"beta":"2"*32}
        for env,qid in ids.items():
            (evidence/f"sql/test.{env}.log").write_text("queryId: "+qid)
            (evidence/f"sql/test.{env}.json").write_text('[{"i":1}]')
        (evidence/"sql/test.sql").write_text("select i from raw.device")
        (evidence/"plans/writers.json").write_text(json.dumps([
            dict(table="app.target",inputs=["dm.clean"]),dict(table="dm.clean",inputs=["raw.device"])]))
        src=dict(row=8,table="dm.out",field="i",part="ds='2030-05-20'",status="✅ 已完成",
                 firstDiffTarget="dm.clean.i",sampleSummary="checked",receipts="test "+" / ".join(ids.values()))
        row=dict(src,row=9,table="app.target",receipts="publication.proof.json")
        def update():
            (batch/"progress_state.json").write_text(json.dumps({"9":row,"8":src}))
        update()
        def first():
            return next(r["coverage"] for r in snapshot(self.d)["traces"] if r["row"]=="9")
        self.assertNotIn("source",first())
        (evidence/"publication.proof.json").write_text(json.dumps({"9":dict(sourceSheetRow=8,
            sourceReceipts=src["receipts"],sourceProof=src["sampleSummary"])}))
        self.assertEqual(first()["source"]["direct"],["raw.device"])
        row["part"]="ds='2030-05-19'"
        update()
        self.assertNotIn("source",first())
        row["part"]=src["part"]
        src["sampleSummary"]="changed"
        update()
        self.assertNotIn("source",first())
        previous=self.d/"batches/2030-05-19/evidence"
        (previous/"proof").mkdir(parents=True)
        (evidence/"sql").rename(previous/"sql")
        old=dict(row,row=7,part="ds='2030-05-19'",verdict=row["firstDiffTarget"],jobs={"test":ids})
        (previous/"proof/7.json").write_text(json.dumps(old))
        doc=dict(row,verdict=row["firstDiffTarget"],jobs={},evidence=dict(
            previous="../../2030-05-19/evidence/proof/7.json",receipts=old["jobs"]))
        (evidence/"proof/9.json").write_text(json.dumps(doc))
        self.assertEqual(first()["prior"]["direct"],["raw.device"])
        self.assertFalse(first()["direct"])
        (previous/"sql/test.beta.log").write_text("queryId: "+"6"*32)
        self.assertFalse(first()["prior"]["direct"])

    def test_verified_packed_side_requires_exact_results(self):
        sql="select k from app.raw"
        (self.d/"item.sql").write_text(sql)
        (self.d/"pack.sql").write_text("select 'item' job_key, payload from ("+sql+")")
        for env,num in zip(["alpha","beta"],["1","2"]):
            q="queryId: "+num*32
            (self.d/f"item.{env}.log").write_text("Derived from pack\n"+q)
            (self.d/f"pack.{env}.log").write_text(q)
            (self.d/f"pack.{env}.json").write_text(json.dumps([dict(job_key="item",payload=b'{"k":2}'.hex())]*2))
            (self.d/f"item.{env}.json").write_text('[{"k":"2"},{"k":"2"}]')
        def linked():
            return bind(dict(receipts="item "+"2"*32),None,*files_index([self.d]))[2]
        self.assertEqual(linked(),["app.raw"])
        (self.d/"item.alpha.json").write_text('[{"k":"2"}]')
        self.assertFalse(linked())

    def test_archived_review_invalidates_on_receipt_or_row_change(self):
        from dashboard_coverage import row_hash,review_link
        sub=self.d/"evidence/upstream-reviews"
        sub.mkdir(parents=True)
        data=self.d/"evidence/raw.log"
        data.write_text("original")
        row=dict(row=7,part="A",field="i")
        ref="evidence/raw.log"
        batch="2030-03-01"
        info=dict(kind="daily",files=[ref],record=row_hash(row),tables=["app.raw"],ids=["a"*32],
                  summary="日汇总",detail="非整表")
        (sub/(batch+".json")).write_text(json.dumps(dict(batch=batch,records={"7":info},
            hashes={ref:hashlib.sha256(data.read_bytes()).hexdigest()})))
        def get(item):
            return review_link(self.d,batch,"7",item,{})
        self.assertEqual(get(row)["kind"],"daily")
        self.assertIsNone(get(dict(row,part="B")))
        data.write_text("different")
        self.assertIsNone(get(row))

    def test_two_different_job_names_are_reads_only(self):
        from dashboard_coverage import coverage
        folder=self.d/"batches/2030-02-28/evidence"
        sql=folder/"sql"
        sql.mkdir(parents=True)
        for env,name,digit in [("alpha","full","1"),("beta","slice","2")]:
            (sql/(name+".sql")).write_text("select a from raw.table_a where k="+digit)
            (sql/f"{name}.{env}.log").write_text("queryId: "+digit*32)
            (sql/f"{name}.{env}.json").write_text("[]")
        entry=dict(row="8",table="app.out",first="dm.mid",source="迁移",origin="dm.mid.a")
        record=dict(receipts="full "+"1"*32+" / slice "+"2"*32,firstDiffTarget=entry["origin"])
        coverage(folder,{"8":record},[entry],[("raw.table_a","dm.mid",[])],self.d)
        self.assertEqual(entry["coverage"]["unpaired"],["raw.table_a"])
        self.assertEqual(entry["coverage"]["pairs"],0)
        self.assertEqual(entry["coverage"]["identical"],[])
