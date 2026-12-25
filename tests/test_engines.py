from dataclasses import asdict, replace
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock

SKILL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SKILL / "scripts"))
from dispatch import Fixture
from sample import automatic, fixture
from trace_queue import Ready, TraceQueue
from trace_sql import route_read, validate_read


class EngineTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.rows = self.root / "rows.json"

    def auto(self, config, *options):
        self.rows.write_text(json.dumps(fixture()))
        return json.loads(subprocess.check_output(
            [str(SKILL / "trace"), "auto", "-", "--fixture", str(self.rows), "--db", str(self.root / "ledger.db"),
             "--work", str(self.root / "work"), *options], input=json.dumps(config).encode(), timeout=30))

    def test_auto_routes_the_actual_layer_and_keeps_writer_engine_independent(self):
        cfg = automatic()
        cfg["tables"]["ads.retention"]["long"] = True
        for r in cfg["reads"]:
            if r["environment"] == "target" and r["table"] == "dm.cohort":
                r["engine"] = "SPARK"
        first = self.auto(cfg)
        field = first["fields"][0]
        self.assertEqual((field["state"], field["first"]), ("confirmed_selection", "ads.retention.active"))
        lanes = []
        for step in field["evidence"]:
            engines = step["scope"]["engines"]
            self.assertEqual(engines, {s: r["engine"] for s, r in step["receipts"].items()})
            lanes.append((engines["left"], engines["right"]))
            for s, receipt in step["receipts"].items():
                run = self.root / "work/execution/dynamic-onesql/runs" / str(receipt["execution"])
                sql = (run / "query.sql").read_text()
                quote = chr(96) if engines[s] == "SPARK" else '"'
                self.assertIn(quote + "account" + quote, sql)
                validate_read(sql, engines[s])
        self.assertEqual(lanes, [("PRESTO","SPARK"), ("SPARK","SPARK"), ("PRESTO","PRESTO")])
        again = self.auto(cfg)
        self.assertEqual(again["summary"]["new_executions"], 0)
        self.assertEqual(again["fields"], first["fields"])

    def test_explicit_side_overrides_and_legacy_spark_read_resume(self):
        cfg = automatic()
        one = self.auto(cfg, "--engine", "SPARK")
        again = self.auto(cfg)
        self.assertEqual(again["fields"], one["fields"])
        self.assertEqual(again["summary"]["new_executions"], 0)
        cfg["fields"][0].update(id="pinned", engines={"left":"PRESTO", "right":"SPARK"})
        result = self.auto(cfg, "--engine", "SPARK")
        for step in result["fields"][0]["evidence"]:
            self.assertEqual(step["scope"]["engines"], {"left":"PRESTO","right":"SPARK"})

    def test_auto_through_detach_and_fetch_with_mixed_native_dialects(self):
        cfg = automatic()
        cfg["tables"]["ads.retention"]["long"] = True
        for env, tables in fixture()["rows"].items():
            for table, rows in tables.items():
                namespace, name = table.split(".")
                db = sqlite3.connect(self.root / (env + "-" + namespace + ".sqlite"))
                keys = list(rows[0])
                db.execute(f"CREATE TABLE {name} ({','.join(keys)})")
                db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' for k in keys)})",
                               [[r[k] for k in keys] for r in rows])
                db.commit()
                db.close()
        cli = self.root / "remote"
        cli.write_text("#!" + sys.executable + "\n" + r'''
from pathlib import Path
import sys, json, sqlite3, uuid
d = Path(__file__).parent
a = sys.argv
env = a[a.index("--region") + 1]
if "--detach" in a:
    ident = uuid.uuid4().hex
    sql = Path(a[a.index("--file") + 1]).read_text()
    engine = a[a.index("--engine") + 1]
    expected = "SPARK" if "retention" in sql else "PRESTO"
    assert engine == expected
    assert (chr(96) in sql) == (engine == "SPARK")
    (d / ident).write_text(json.dumps([env,engine,sql]))
    print(json.dumps({"queryId":ident}))
else:
    assert a[2] == "fetch"
    original, engine, sql = json.loads((d / a[3]).read_bytes())
    assert original == env
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    for name in ("dm","ads","dwd"):
        db.execute("ATTACH ? AS " + name,(str(d/(env + "-" + name + ".sqlite")),))
    print(json.dumps([dict(r) for r in db.execute(sql)]))
''')
        cli.chmod(0o700)
        args = [str(SKILL / "trace"), "auto", "-", "--onesql", "--cli", str(cli),
                "--db", str(self.root/"ledger.db"), "--work", str(self.root/"work")]
        env = dict(os.environ, XDG_STATE_HOME=str(self.root/"private-state"), UV_OFFLINE="1")
        result = json.loads(subprocess.check_output(args,input=json.dumps(cfg).encode(),env=env,timeout=30))
        field = result["fields"][0]
        self.assertEqual((field["state"],field["first"]), ("confirmed_selection","ads.retention.active"))
        self.assertEqual(result["summary"]["new_executions"], 6)
        for event in field["evidence"]:
            for side, ident in event["query_ids"].items():
                region, engine, _ = json.loads((self.root / ident).read_bytes())
                self.assertEqual((region,engine), (event["scope"]["environments"][side], event["receipts"][side]["engine"]))

    def test_native_merge_bag_nulls_projected_counts_union_and_cache_isolation(self):
        records = [{"ds":"A", "id":1, "v":None}, {"ds":"A", "id":1, "v":None}, {"ds":"A", "id":2, "v":""}]
        self.rows.write_text(json.dumps({"rows":{"east":{"db.t":records,"db.u":records}}}))
        q = TraceQueue(self.root, Fixture(self.rows))
        schema = {"partitionKeys":["ds"], "sampleKeys":["id"],
                  "columns":[{"name":k, "type":t} for k,t in {"ds":"string","id":"bigint","v":"string"}.items()]}
        def job(name, keys, engine, table="db.t", fields="id,v", typed=True):
            quote = '"' if engine == "PRESTO" else chr(96)
            sql = f"SELECT {fields} FROM {table} WHERE {quote}ds{quote}='A' AND {quote}id{quote} IN ({keys})"
            return Ready(name, "east", sql, "reader", "v1", engine=engine, lightweight=True, schema=schema,
                         output_types={"id":"bigint", "v":"string"} if typed else None)
        for engine in ("SPARK", "PRESTO"):
            names = [job(engine+k, keys, engine) for k,keys in (("wide","1,2"), ("one","1"), ("none","8"))]
            receipts = list(q.dispatch(names).values())
            self.assertEqual({r["engine"] for r in receipts}, {engine})
            self.assertEqual({r["kind"] for r in receipts}, {"scan"})
            self.assertEqual(len({r["queryId"] for r in receipts}), 1)
            self.assertCountEqual(q.rows(receipts[0]), [{"id":r["id"],"v":r["v"]} for r in records])
            self.assertEqual(q.rows(receipts[-1]), [])
            count = job(engine+"count", "1", engine, fields="COUNT(*) AS n", typed=False)
            count = replace(count, output_types={"n":"bigint"})
            exact = list(q.dispatch([replace(names[0], name=engine+"copy")]).values())[0]
            self.assertEqual((exact["mode"], exact["queryId"]), ("exact-cache", receipts[0]["queryId"]))
            narrow = replace(names[0], name=engine+"narrow", sql=names[0].sql.replace("id,v", "v").replace("1,2","1"),
                             output_types={"v":"string"})
            derived = list(q.dispatch([narrow]).values())[0]
            self.assertEqual((derived["mode"], derived["queryId"]), ("detail-cache", receipts[0]["queryId"]))
            self.assertEqual(q.rows(derived), [{"v":None},{"v":None}])
            measured = list(q.dispatch([count]).values())[0]
            self.assertEqual((measured["mode"], measured["queryId"]), ("detail-cache", receipts[0]["queryId"]))
            self.assertEqual(q.rows(measured)[0]["n"], 2)
            pair = [job(engine+"t", "3", engine), job(engine+"u", "1", engine, table="db.u")]
            combined = list(q.dispatch(pair, workers=1).values())
            self.assertEqual({r["kind"] for r in combined}, {"union"})
            self.assertEqual([len(q.rows(r)) for r in combined], [0,2])
        # Identical SQL bytes and scope also stay separated when both engines can parse them.
        common = Ready("spark","east","SELECT 1 AS n","reader","v1",engine="SPARK")
        both = list(q.dispatch([common, replace(common, name="presto", engine="PRESTO")]).values())
        self.assertEqual([r["mode"] for r in both], ["executed","executed"])
        self.assertNotEqual(both[0]["queryId"], both[1]["queryId"])
        with self.assertRaises(ValueError):
            q.enqueue([replace(common, engine="PRESTO")])

    def test_routing_respects_native_sql_and_unsafe_translation(self):
        for sql in ("SELECT 'ok' AS n", "SELECT id FROM db.t LIMIT 10"):
            self.assertEqual(route_read(sql, None), ("PRESTO", sql))
        for sql in ('SELECT "literal" AS x', "SELECT row_number() OVER () AS n FROM db.t",
                    "SELECT COUNT(*) FROM db.t LIMIT 1", "SELECT explode(a) FROM db.t"):
            self.assertEqual(route_read(sql, None)[0], "SPARK")
        self.assertEqual(route_read("SELECT 1", None, long=True)[0], "SPARK")
        native = 'SELECT CAST("value" AS VARCHAR) AS v FROM db.t'
        self.assertEqual(route_read(native, None, engine="presto"), ("PRESTO", native))
        schema = {"partitionKeys":["ds"], "sampleKeys":["id"],
                  "columns":[{"name":"ds","type":"string"},{"name":"id","type":"int"}]}
        original = "SELECT CAST(" + chr(96) + "id" + chr(96) + " AS STRING) AS v FROM db.t WHERE ds='A' AND id=1"
        engine, native = route_read(original, schema)
        self.assertEqual(engine, "PRESTO")
        self.assertIn('CAST("id" AS VARCHAR)', native)
        self.assertEqual(route_read(original, schema, engine="SPARK"), ("SPARK",original))
        self.assertEqual(route_read("SELECT v FROM db.t WHERE id='1' LIMIT 1", schema)[0], "SPARK")
        for engine in ("SPARK","PRESTO"):
            with self.assertRaises(ValueError):
                route_read("SELECT 1; DELETE FROM db.t", None, engine=engine)

    def test_v0_spark_query_id_finished_and_interrupted_records_survive_upgrade(self):
        self.rows.write_text('{"rows":{}}')
        driver = Fixture(self.rows)
        state = self.root / "execution/dynamic-onesql"
        records = state / "receipts/east"
        records.mkdir(parents=True)
        (self.root / "sql").mkdir()
        (state / "executor").write_text(driver.identity)
        db = sqlite3.connect(state/"queue.sqlite3")
        db.executescript("""
            CREATE TABLE jobs(id INTEGER PRIMARY KEY,env TEXT,name TEXT,spec TEXT,metadata TEXT,signature TEXT,basis TEXT,
                phase TEXT,batch INTEGER,source INTEGER,mode TEXT,isolated INTEGER DEFAULT 0,receipt TEXT,UNIQUE(env,name));
            CREATE TABLE batches(id INTEGER PRIMARY KEY,env TEXT,slot INTEGER,plan TEXT,phase TEXT,qid TEXT,error TEXT);
            CREATE UNIQUE INDEX active_slot ON batches(env,slot) WHERE phase NOT IN ('done','failed');
            CREATE TABLE attempts(job INTEGER,batch INTEGER,PRIMARY KEY(job,batch));
        """)
        sql = "SELECT 7 AS n"
        qid = "7" * 32
        for j, name in enumerate(("finished", "paused"), 1):
            spec = asdict(Ready(name, "east", sql))
            for key in ("engine","long"):
                spec.pop(key)
            spec["generation"] = driver.generation
            archived = {"engine":"SPARK","env":"east","job":name,"execution":j,"success":True,"queryId":"8"*32,
                        "mode":"executed","attempts":[{"execution":j, "phase":"done"}]}
            body = json.dumps(archived) if j == 1 else None
            if body:
                (records/"finished.json").write_text(body)
            db.execute("INSERT INTO jobs (id,name,env,spec,phase,batch,receipt) VALUES (?,?,'east',?,?,?,?)",
                       (j,name,json.dumps(spec),"done" if j == 1 else "active",j,body))
            plan = {"kind":"single","sql":sql,"branches":{str(j):{}}}
            db.execute("INSERT INTO batches VALUES (?,'east',0,?,?,?,NULL)",
                       (j,json.dumps(plan),"done" if j == 1 else "paused",archived["queryId"] if body else qid))
            db.execute("INSERT INTO attempts VALUES (?,?)",(j,j))
        db.commit()
        db.close()
        old = (records/"finished.json").read_bytes()
        driver.submit = Mock(side_effect=AssertionError("resubmitted a legacy query"))
        queue = TraceQueue(self.root, driver)
        recovered = queue.resume()["east","paused"]
        self.assertEqual((recovered["engine"], recovered["queryId"], queue.rows(recovered)), ("SPARK",qid,[{"n":"7"}]))
        replay = queue.dispatch([Ready("finished","east",sql)])["east","finished"]
        self.assertEqual(replay, json.loads(old))
        self.assertEqual((records/"finished.json").read_bytes(), old)
        driver.submit.assert_not_called()
