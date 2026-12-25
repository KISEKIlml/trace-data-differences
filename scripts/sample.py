"""Small synthetic inputs for the CLI; no network or project-specific settings."""

from hashlib import sha256

from evidence import build_query


def automatic():
    partition = {"ds": "2030-12-02"}
    envs = {"left": "source", "right": "target"}
    columns = {"dm.cohort": "retained", "ads.retention": "active", "dwd.activity": "r2"}
    tables = {name: {"keys": ["account"], "partition_keys": ["ds"], "lightweight": True,
                     "columns": {"ds": "string", "account": "bigint", column: "bigint"}}
              for name, column in columns.items()}
    tables["dwd.activity"]["origin"] = "fixture:input-log"
    field = dict(id="auto-1", table="dm.cohort", column="retained", partition=partition,
                 source="fixture:delivery", environments=envs, selection={"mode": "keys", "keys": [[1]]})
    reads, writers = [], []
    for side, env in envs.items():
        for table in tables:
            reads.append(dict(environment=env, table=table, permission="fixture-reader-v1",
                              partition=partition, snapshot=table + "/" + env,
                              visibility={"extent": "partition", "source": "fixture:complete"}))
        for table, parent, expr in [
            ("dm.cohort", "ads.retention", "s.active"),
            ("ads.retention", "dwd.activity", "COALESCE(s.r2," + ("0" if side == "left" else "1") + ")"),
        ]:
            meta = dict(metadata(side), table=table, instance=table + "-" + env,
                        target_columns=["account", columns[table]], output_version=table + "/" + env,
                        input_versions={parent: parent + "/" + env})
            statement = (f"INSERT OVERWRITE {table} PARTITION(ds='2030-12-02') SELECT s.account,{expr} "
                         f"FROM {parent} s WHERE s.ds='2030-12-02'")
            writers.append({"metadata": meta, "sql": statement})
    return {"fields": [field], "tables": tables, "reads": reads, "producers": writers}


def fixture():
    rows = {}
    for env, value in (("source", 0), ("target", 1)):
        base = {"account": 1, "ds": "2030-12-02"}
        rows[env] = {"dm.cohort": [dict(base, retained=value)], "ads.retention": [dict(base, active=value)],
                     "dwd.activity": [dict(base, r2=None)]}
    return {"rows": rows}


def dispatch_example():
    config = automatic()
    table = "dm.cohort"
    source = config["tables"][table]
    binding = next(r for r in config["reads"] if r["table"] == table and r["environment"] == "source")
    schema = {"partitionKeys": source["partition_keys"], "sampleKeys": source["keys"],
              "columns": [{"name": k, "type": t} for k, t in source["columns"].items()]}
    return {"requests": [
        dict(name=f"account-{key}", env=binding["environment"], permission=binding["permission"],
             snapshot=binding["snapshot"], lightweight=True, schema=schema,
             sql=build_query(dict(config["fields"][0], field="retained", engines={"left": "SPARK"},
                                  keys=source["keys"], selection={"mode": "keys", "keys": [[key]]})))
        for key in (1, 2)
    ]}


def packet():
    g = {"ds": "2030-12-02"}
    env = {"left": "source", "right": "target"}
    engines = {"left": "SPARK", "right": "SPARK"}
    field = {
        "id": "demo-1",
        "table": "ads.retention",
        "column": "retained",
        "source": "fixture:delivery-row-1",
        "partition": g,
        "environments": env,
        "engines": engines,
        "visibility": {
            side: {"extent": "partition", "source": "fixture:original-visibility-" + side}
            for side in ("left", "right")
        },
    }
    scope = {
        "table": field["table"],
        "field": field["column"],
        "partition": g,
        "keys": ["account"],
        "selection": {"mode": "all"},
        "environments": env,
        "engines": engines,
    }
    pair = {}
    for side, value in (("left", 0), ("right", None)):
        pair[side] = {
            "table": scope["table"],
            "field": scope["field"],
            "partition": g,
            "keys": ["account"],
            "selection": scope["selection"],
            "environment": env[side],
            "engine": "SPARK",
            "complete": True,
            "visibility": {"extent": "partition", "source": "fixture:read-visibility-" + side},
            "status": "success",
            "sql_sha256": sha256(build_query(scope, side).encode()).hexdigest(),
            "snapshot": "version-" + side,
            "query_id": "fixture-output-" + side,
            "rows": [{"account": "role-1", "retained": value}],
        }
    return {"field": field, "steps": [{"scope": scope, "pair": pair}]}


def metadata(side):
    return {
        "environment": {"left": "source", "right": "target"}[side],
        "engine": "SPARK",
        "kind": "as_run",
        "status": "succeeded",
        "instance": "job-" + side,
        "table": "ads.retention",
        "partition": {"ds": "2030-12-02"},
        "dialect": "spark",
        "source": "fixture:instance-log-" + side,
        "output_version": "version-" + side,
        "target_columns": ["account", "retained"],
        "input_versions": {"dwd.activity": "activity-" + side},
    }


def sql(side):
    expr = "COALESCE(a.r2,0)" if side == "left" else "CAST(NULL AS BIGINT)"
    return (
        "INSERT OVERWRITE ads.retention PARTITION(ds='2030-12-02') "
        "SELECT a.account," + expr + " AS retained FROM dwd.activity a WHERE a.ds='2030-12-02'"
    )


def demo(db, cache, save):
    p = packet()
    p["steps"][0]["producers"] = {side: cache(db, metadata(side), sql(side)) for side in ("left", "right")}
    # The original delivery validation already bound the DM output versions.
    # Reuse the measured upstream values without querying the DM table again.
    field = p["field"]
    field.update(table="dm.cohort", column="retained_accounts", output_versions={})
    base = p["steps"][0]["scope"]
    delivery = {"scope": dict(base, table="dm.cohort", field="retained_accounts"), "producers": {}}
    for side in ("left", "right"):
        m = metadata(side)
        version = "delivery-" + side
        field["output_versions"][side] = version
        m.update(
            table="dm.cohort",
            instance="cohort-" + side,
            output_version=version,
            input_versions={"ads.retention": "version-" + side},
            target_columns=["account", "retained_accounts"],
        )
        statement = (
            "INSERT OVERWRITE dm.cohort PARTITION(ds='2030-12-02') "
            "SELECT r.account,r.retained FROM ads.retention r WHERE r.ds='2030-12-02'"
        )
        delivery["producers"][side] = cache(db, m, statement)
    p["steps"].insert(0, delivery)
    save(db, p)
