"""Target-read contract checks. An upstream read has its own independent scope."""
from functools import lru_cache
import json
from hashlib import sha256

from sqlglot import exp
from sqlglot.errors import SqlglotError
from evidence import parse_partition
from trace_sql import validate_read, table_name


def _parts(node):
    if isinstance(node, exp.Union) and not node.args.get("distinct"):
        yield from _parts(node.this)
        yield from _parts(node.expression)
    elif isinstance(node, exp.Select):
        yield node
    else:
        raise ValueError("unsupported target branch")


def _condition(node):
    """Accept only exact conjunctive literal equalities. Reject extra filters."""
    conditions = {}
    def visit(expr):
        expr = expr.unnest()
        if isinstance(expr, exp.And):
            visit(expr.this)
            visit(expr.expression)
            return
        if not isinstance(expr, exp.EQ):
            raise ValueError("unsupported predicate")
        left, right = expr.this, expr.expression
        if isinstance(right, exp.Column):
            left, right = right, left
        if not isinstance(left, exp.Column) or not isinstance(right, (exp.Literal, exp.Boolean)):
            raise ValueError("not a literal equality")
        key = left.name.lower()
        if key in conditions:
            raise ValueError("duplicate target predicate")
        conditions[key] = right.to_py()
    if node is not None:
        visit(node.this)
    return conditions


def _columns(expr):
    return {c.name.lower() for c in expr.find_all(exp.Column)}


def _group_output(expr, pos, size):
    if size == 1:
        return expr
    arrays = list(expr.find_all(exp.Array))
    if len(arrays) != 1 or len(arrays[0].expressions) != size:
        raise ValueError("unknown grouping")
    return arrays[0].expressions[pos]


def _expanded_arrays(select,fid,columns):
    joins=select.args.get("joins") or []
    if len(joins)!=2 or any(j.kind!="CROSS" or not isinstance(j.this,exp.Unnest) or j.args.get("on") for j in joins):
        raise ValueError("unbound array join")
    outer,inner=[j.this for j in joins]
    tag,values=outer.alias_column_names
    source,=inner.expressions
    if (not isinstance(source,exp.Column) or source.table!=outer.alias or source.name!=values
            or fid.table!=outer.alias or fid.name!=tag or not inner.alias_column_names):
        raise ValueError("swapped array aliases")
    value=inner.alias_column_names[-1]
    for key in ("val0","aux","entries","ndist"):
        refs={(c.table,c.name) for c in columns[key].find_all(exp.Column)}
        if refs!={(inner.alias,value)}:
            raise ValueError("unbound expanded result")
    return outer.expressions


@lru_cache(maxsize=128)
def _target_selects(sql, engine):
    tree = validate_read(sql, engine)
    if tree.find(exp.Limit, exp.Offset, exp.Having, exp.Qualify, exp.With, exp.Subquery, exp.TableSample):
        raise ValueError("incomplete or indirect target")
    parts=list(_parts(tree))
    # UNION binds by position. A later arm can have the right aliases in the wrong order.
    if len({tuple(x.alias_or_name.lower() for x in s.expressions) for s in parts})!=1:
        raise ValueError("inconsistent target branch order")
    return parts


def check(row, spec, sql, engine):
    """Return a safe diagnostic code, or None if the branch covers the frozen contract."""
    try:
        expected = {k.lower():v for k,v in parse_partition(row["part"]).items()}
        if not expected:
            return "missing_partition"
        column, key = row["field"].lower(), str(row["row"])
        kind = spec.get("kind", "scalar")
        groups = [list(map(str,g)) for g in spec.get("sets",[]) if key in map(str,g)]
        if kind == "group":
            if len(groups) != 1:
                return "field"
            group, = groups
            if len(set(group))!=len(group):
                return "branch"
        elif key not in map(str,spec.get("keys",[])):
            return "field"
        selects = _target_selects(sql,engine)
        found = set()
        for select in selects:
            columns = {x.alias_or_name.lower():x for x in select.expressions}
            if len(columns) != len(select.expressions):
                return "alias"
            fid = columns.get("fid")
            fid = fid.this if isinstance(fid,exp.Alias) else fid
            role = "value"
            if kind == "group":
                if not isinstance(fid,exp.Literal):
                    return "branch"
                if fid.this != group[0]:
                    continue
                pos = group.index(key)
                values = [_group_output(columns[c],pos,len(group)) for c in ("vals","counts")]
            elif kind == "expanded":
                if isinstance(fid,exp.Literal):
                    if fid.this != key:
                        continue
                    marker = columns["ky"].this
                    role = "scope" if isinstance(marker,exp.Literal) and marker.this=="__scope__" else "value"
                    if role == "scope":
                        values = [columns["nn"]]
                    else:
                        values = [next(select.find_all(exp.Explode))]
                elif isinstance(fid,exp.Column):
                    ids,fields = _expanded_arrays(select,fid,columns)
                    if not all(isinstance(a,exp.Array) for a in (ids,fields)):
                        return "branch"
                    tags = [x.this for x in ids.expressions if isinstance(x,exp.Literal)]
                    if len(tags)!=len(fields.expressions) or len(tags)!=len(ids.expressions) or len(set(tags))!=len(tags):
                        return "branch"
                    if key not in tags:
                        continue
                    values = [fields.expressions[tags.index(key)]]
                else:
                    return "branch"
            elif kind == "scalar" and len(selects)==1:
                if "s"+key in columns:
                    values = [columns["s"+key],columns["n"+key]]
                    values += [columns[p+key] for p in ("h","p") if p+key in columns]
                elif len(spec["keys"])==1 and len(columns)==1:
                    values = list(columns.values())
                else:
                    return "field"
            else:
                return "branch"
            if role in found:
                return "branch"
            found.add(role)
            tables = list(select.find_all(exp.Table))
            if len(tables)!=1 or table_name(tables[0]).lower()!=row["table"].lower():
                return "table"
            if (kind!="expanded" or role=="scope") and (select.args.get("joins") or select.args.get("group") or select.args.get("laterals")):
                return "scope"
            if _condition(select.args.get("where")) != expected:
                return "partition"
            if any(_columns(v)!={column} for v in values):
                return "field"
        if found != ({"scope","value"} if kind=="expanded" else {"value"}):
            return "branch"
    except (SqlglotError,ValueError,TypeError,AttributeError,KeyError,StopIteration,IndexError,RecursionError):
        return "unresolved"


def transport_matches(db,spec,receipt,plan,job_id):
    """Rebuild the submitted plan from its logical inputs, including branch guards and types."""
    from trace_sql import describe, scan_plan, typed_plan, union_plan
    from trace_queue import _bundle_read

    def digest(sql):
        return sha256(sql.encode()).hexdigest()

    try:
        kind=plan["kind"]
        branch=plan["branches"][str(job_id)]
        if (branch!=receipt.get("branch") or kind!=receipt.get("kind")
                or receipt.get("sql_sha256")!=digest(spec["sql"])
                or receipt.get("physical_sql_sha256")!=digest(plan["sql"])):
            return False
        engine=receipt["engine"]
        sql=spec.get("execution_sql",spec["sql"])
        if kind=="single":
            regenerated=dict(kind=kind,sql=sql,branches={str(job_id):{}})
            types={str(job_id):spec.get("output_types")}
        elif kind in ("scan","count","union"):
            inputs=[]
            types={}
            for key in sorted(plan["branches"],key=int):
                job=db.execute("SELECT engine,spec,metadata,env FROM jobs WHERE id=?",(int(key),)).fetchone()
                if not job or job["env"]!=receipt["env"] or job["engine"]!=engine:
                    return False
                request=json.loads(job["spec"])
                inner=request.get("execution_sql",request["sql"])
                if int(key)==job_id and inner!=sql:
                    return False
                types[key]=request.get("output_types")
                if kind=="union" and "read_kind" in plan["branches"][key]:
                    shape=_bundle_read(job,request)
                else:
                    shape=describe(inner,json.loads(job["metadata"]),engine)
                if not shape:
                    return False
                inputs.append((key,inner,shape) if kind=="union" else (key,shape))
            regenerated=union_plan(inputs) if kind=="union" else scan_plan(inputs)
        else:
            return False
        typed_plan(regenerated,types,engine)
        return all(regenerated[k]==plan[k] for k in ("sql","branches","kind"))
    except (SqlglotError,ValueError,TypeError,AttributeError,KeyError,IndexError,RecursionError):
        return False
