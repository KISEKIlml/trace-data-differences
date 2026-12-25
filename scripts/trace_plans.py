"""Shared producer plan decoding. No queue, business rules or display dependencies."""
from collections import defaultdict, deque
from functools import lru_cache
from pathlib import Path
import json
import re
from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.scope import traverse_scope

@lru_cache(maxsize=5000)
def sql_tables(sql, dialect):
    try:
        tree = parse_one(sql, read=dialect.lower())
    except (SqlglotError, ValueError, RecursionError):
        return None
    if isinstance(tree, exp.Insert):
        tree = tree.expression
    if tree is None:
        return None
    names = {".".join(part.name for part in table.parts).lower()
             for table in tree.find_all(exp.Table) if table.db and isinstance(table.this, exp.Identifier)}
    return sorted(name for name in names if NAME.fullmatch(name))


NAME = re.compile(r"[\w$]+(?:\.[\w$]+){1,2}")
IDENT = re.compile(r"[\w$-]+")
SCAN = re.compile(r"\bScan (?:parquet|hive|orc|json|csv) ([\w.$]+)")
WRITE = re.compile(r"^\(\d+\) (?:Execute )?InsertInto\w+.*\n(?:Input.*\n)?Arguments: (.*)", re.M)
CATALOG = re.compile(r"CatalogTable\(\nDatabase: ([\w$]+)\nTable: ([\w$]+)")
@lru_cache(maxsize=4096)
def sql_projection_inputs(sql, dialect):
    """Display direct SELECT inputs. Never assign a trace owner from a SQL column."""
    columns = defaultdict(dict)
    try:
        for scope in traverse_scope(parse_one(sql, read=dialect.lower())):
            if not isinstance(scope.expression, exp.Select):
                continue
            sources = scope.selected_sources
            for projection in scope.expression.selects:
                for col in projection.find_all(exp.Column):
                    if col.find_ancestor(exp.Select) is not scope.expression or not isinstance(col.this, exp.Identifier):
                        continue
                    alias = col.table or (next(iter(sources)) if len(sources) == 1 else None)
                    if alias not in sources or not IDENT.fullmatch(col.name):
                        continue
                    source = sources[alias][1]
                    if not isinstance(source, exp.Table) or not source.db or source.alias_column_names:
                        continue
                    table = ".".join(part.name for part in source.parts).lower()
                    if col.db and col.db.lower() != source.db.lower():
                        continue
                    if col.catalog and col.catalog.lower() != source.catalog.lower():
                        continue
                    if NAME.fullmatch(table):
                        columns[table][col.name] = None
    except (SqlglotError, ValueError, RecursionError):
        return {}
    return {t: list(names) for t, names in columns.items()}


@lru_cache(maxsize=4096)
def spark_plan(path, stamp, size):
    text = path.read_text(errors="replace").replace(chr(96), "")
    outputs = WRITE.findall(text)
    if len(outputs) != 1:
        return None
    target = outputs[0].split(",")[0]
    if not NAME.fullmatch(target):
        catalog = CATALOG.findall(text)
        if len(catalog) != 1:
            return None
        target = ".".join(catalog[0])
    return target, sorted(set(SCAN.findall(text)))


def plan_edges(path):
    for writer in json.loads(path.read_bytes()):
        if not isinstance(writer, dict) or not writer.get("table"):
            continue
        target = writer["table"]
        inputs = writer.get("inputs", writer.get("input_tables", []))
        filename = writer.get("file")
        if filename and Path(filename).name == filename and filename.endswith(".plan.txt"):
            plan = path.parent / filename
            if plan.is_file() and not plan.is_symlink():
                stat = plan.stat()
                parsed = spark_plan(plan, stat.st_mtime_ns, stat.st_size)
                if parsed:
                    target, inputs = parsed
        proof = " · ".join(str(writer[k]) for k in ("scheduled", "business_date", "application", "execution")
                           if writer.get(k) is not None)
        for source in inputs:
            if isinstance(source, str) and not source.lower().startswith(("ql.", "serde2.", "udf.")):
                yield source, target, proof or path.name


# Spark's formatted plan carries exprIds across projections, aggregation and the final write.
_ATTR = re.compile(r"([\w$]+)#(\d+)L?")
_AGG = re.compile(r"(max|min|avg|sum|count)\(([\w$]+)#(\d+)L?\)#\d+L?", re.I)
_BLOCKED = re.compile(r"^\(\d+\) (Union|Expand|Generate|Except|Intersect)\b", re.M)


def _expressions(line):
    # Never split a nested function's arguments into independent output columns.
    body = line.partition(": [")[2]
    if not body.endswith("]"):
        return []
    # Spark prints CASE string labels without quotes (e.g. THEN 2、[1,2) WHEN).
    # Treat only numeric range labels as a token. Never infer a column from a CASE.
    body = re.sub(r"(?i)(\b(?:THEN|ELSE)\s+(?:\d+、)?)\[-?\d+(?:\.\d+)?,\s*(?:[+-]?∞|-?\d+(?:\.\d+)?)\)(?=\s+(?:WHEN|ELSE|END)\b)",
                  r"\1interval", body[:-1])
    parts, start, stack = [], 0, []
    for token in re.finditer(r"[\[\](),]", body):
        ch = token[0]
        if ch in "([":
            stack.append(ch)
        elif ch in ")]":
            if not stack or stack.pop() != ("(" if ch == ")" else "["):
                return []
        elif not stack:
            parts.append(body[start:token.start()].strip())
            start = token.end()
    return [] if stack else [*parts, body[start:].strip()]



@lru_cache(maxsize=8192)
def _computed(source):
    """Track value operands only. Predicate and ORDER BY dependencies cannot prove a value path."""
    # Spark prints redundant result IDs after calls. Keep every attribute's exprId.
    normalized=re.sub(r"(?<=\))#\d+L?\b","",source)
    if (not re.search(r"(?i)\b(?:(?:min_by|max_by|sum|avg|count|min|max|floor|round|split|cast|coalesce)\(|case when )",normalized)
            or len(normalized)>2048 or any(c in normalized for c in ("'",'"',";","--","/*"))):
        return
    attrs={}
    def attr(match):
        label="expr_ref_"+match[2]
        original=match[0].removesuffix("L")
        if label in attrs and attrs[label]!=original:
            raise ValueError("ambiguous expression ID")
        attrs[label]=original
        return label

    def resolve(x):
        if isinstance(x,exp.Column):
            if x.table or x.name not in attrs:
                raise ValueError("unbound attribute")
            return [attrs[x.name]]
        if isinstance(x,(exp.Literal,exp.Boolean,exp.Null)):
            return []
        if isinstance(x,exp.If):
            return resolve(x.args["true"])+resolve(x.args["false"])
        if isinstance(x,exp.ConcatWs):
            return [k for arg in x.expressions[1:] for k in resolve(arg)]
        if isinstance(x,(exp.Neg,exp.ArraySort,exp.ArrayAgg,exp.RegexpSplit,exp.ArgMax,exp.ArgMin)):
            return resolve(x.this)
        if isinstance(x,(exp.Cast,exp.Paren,exp.Floor,exp.Round,exp.Sum,exp.Avg,exp.Count,exp.Min,exp.Max,exp.Bracket)):
            if isinstance(x,exp.Bracket) and not all(isinstance(i,exp.Literal) for i in x.expressions):
                raise ValueError("dynamic subscript")
            return resolve(x.this)
        if isinstance(x,(exp.Div,exp.Mul,exp.Add,exp.Sub,exp.Coalesce)):
            return [k for child in x.iter_expressions() for k in resolve(child)]
        if isinstance(x,exp.Case):
            vals=[c.args["true"] for c in x.args["ifs"]]
            if x.args.get("default"):
                vals.append(x.args["default"])
            return [k for value in vals for k in resolve(value)]
        raise ValueError("unsupported computation")

    try:
        if re.search(r"\bexpr_ref_",source,re.I):
            return
        code=re.sub(r"([\w$]+)#(\d+)L?\b",attr,normalized)
        if not attrs or "#" in code:
            return
        # Spark prints IF in prefix form, with a parenthesized condition and no commas.
        # Rewrite only simple value arms. Do not treat condition operands as value sources.
        arm=r"(?:expr_ref_\d+|null|-?\d+(?:\.\d+)?(?:E[+-]?\d+)?L?)"
        for match in reversed(list(re.finditer(r"\bif \(",code,re.I))):
            depth=1
            for i in range(match.end(),len(code)):
                depth+=(code[i]=="(")-(code[i]==")")
                if depth==0:
                    break
            if depth:
                return
            arms=re.match(r" ("+arm+r") else ("+arm+r")(?=\s*[,)]|\Z)",code[i+1:],re.I)
            if not arms:
                return
            code=code[:match.start()]+"IF(TRUE,"+arms[1]+","+arms[2]+")"+code[i+1+arms.end():]
        node=parse_one(code,read="spark")
        refs=tuple(dict.fromkeys(resolve(node)))
        if refs:
            role=next((r for r in ("min_by","max_by","conditional_sum","ratio","sum","avg","count","cast")
                       if {"conditional_sum":"case when","ratio":"/"}.get(r,r+"(") in code.lower()),"expression")
            return refs,role
    except (SqlglotError,ValueError,TypeError,AttributeError,KeyError,RecursionError):
        return

def _binding(expression, aggregate, reference, branches=False):
    """Return input exprIds and transformation. Complex branches are reference-only."""
    source, sep, alias = expression.rpartition(" AS ")
    if not sep:
        return
    label = _ATTR.fullmatch(alias)
    if not label and reference and alias.startswith("("):
        label = re.fullmatch(r"\(.+\)#(\d+)L?", alias)
    if not label:
        return
    dest = alias.removesuffix("L")
    simple = _ATTR.fullmatch(source)
    if simple:
        return dest, ((source.removesuffix("L"),), "projection")
    default = re.fullmatch(r"(?i)coalesce\((.+), (?:unknown|null|-?\d+(?:\.\d+)?L?)\)", source)
    inner = default[1] if default else source
    cast = re.fullmatch(r"(?i)cast\(([\w$]+#\d+L?) as (?:bigint|int|string|double|float)\)", inner)
    if cast or (default and _ATTR.fullmatch(inner)):
        return dest, (((cast[1] if cast else inner).removesuffix("L"),),
                      "cast_default" if cast and default else "cast" if cast else "coalesce")
    if branches and source.lower().startswith("coalesce(") and source.endswith(")"):
        refs=tuple(arg.strip().removesuffix("L") for arg in source[9:-1].split(","))
        if refs and all(_ATTR.fullmatch(arg) for arg in refs):
            return dest,(refs,"coalesce")
    if branches:
        extract=re.fullmatch(r"get_json_object\(([\w$]+#\d+), \$[\w.\[\]]+\)",source)
        if extract:
            return dest,((extract[1],),"json_extract")
        fallback=re.fullmatch(r"if \(\(NOT \(([\w$]+#\d+) = unknown\) AND isnotnull\(\1\)\)\) \1 else coalesce\((.+), unknown\)",source)
        if fallback:
            args=fallback[2].split(", ")
            if all(_ATTR.fullmatch(v) for v in args):
                return dest,((fallback[1],*args),"conditional")
        # Physical input dependencies only. UDF internals and output equivalence are unknown.
        udf=re.fullmatch(r"(?:HiveSimpleUDF|HiveGenericUDF)#(?:[\w$]+\.)*[\w$]+\((.+)\)",source)
        if udf:
            params=re.sub(r"\[\s*-?\d+(?:\s*,\s*-?\d+)*\s*\]","0",udf[1])
            args=[v.strip() for v in params.split(",")]
            refs=tuple(v.removesuffix("L") for v in args if _ATTR.fullmatch(v))
            if refs and all(_ATTR.fullmatch(v) or re.fullmatch(r"-?\d+(?:\.\d+)?L?|null|true|false",v) for v in args):
                return dest,(refs,"udf_input")
        decimal=re.fullmatch(r"(?i)cast\(([\w$]+#\d+L?) as decimal\(\d+,\s*\d+\)\)",inner)
        if decimal:
            return dest,((decimal[1].removesuffix("L"),),"cast_default" if default else "cast")
        # Both conditions yield NULL or the same normalized input. Never follow predicate keys.
        conditional=re.fullmatch(r"if \([^\n]*?\) if \(trim\(([\w$]+#\d+), None\) IN \([^()]*\)\) null else lower\(trim\(\1, None\)\) else null",source)
        if conditional and " else " not in source.split(") if (trim(")[0]:
            return dest,((conditional[1],),"normalize")
        if default:
            refs=tuple(arg.strip().removesuffix("L") for arg in inner.split(","))
            if all(_ATTR.fullmatch(arg) for arg in refs):
                return dest,(refs,"coalesce")
    agg = _AGG.fullmatch(source)
    if agg and aggregate:
        return dest, ((agg[2]+"#"+agg[3],), agg[1].lower())
    if branches:
        result=_computed(source)
        if result:
            return dest,result
    if reference:
        # An IF expression may itself have been projected under a generated alias.
        generated = re.fullmatch(r"\(.+\)#(\d+)L?", source)
        if generated:
            return dest, ((source.removesuffix("L"),), "projection")
        if source.lower().startswith("coalesce(") and source.endswith(")"):
            args = [p.strip() for p in source[9:-1].split(",")]
            if any("#" in arg and not _ATTR.fullmatch(arg) for arg in args):
                return dest, None
            refs = tuple(arg.removesuffix("L") for arg in args if _ATTR.fullmatch(arg))
            if refs:
                return dest, (refs, "coalesce")
        if source.lower().startswith("if ("):
            # Only recognize the value arm, never follow a comparison/key in the condition.
            value = re.search(r" else (?:lower\(trim\()?([\w$]+)#(\d+)L?(?:, None\)\))?(?: else null)?$", source)
            if value:
                return dest, ((value[1]+"#"+value[2],), "normalize" if "lower(trim(" in source else "conditional")
    return dest, None


def _union_columns(text, branches=False):
    """Follow the final physical tree only. None means unresolved, {} a known literal."""
    head, *blocks = re.split(r"(?m)^\((\d+)\) ", text)
    tree = re.split(r"(?m)^.*== Initial Plan ==", head.split("== Final Plan ==")[-1])[0]
    children, stack, order = defaultdict(list), [], []
    for line in tree.splitlines():
        if not line.strip() or line.startswith("=="):
            continue
        m = re.fullmatch(r"((?:   |:  |\+- |:- )*)(?:\* )?(.+?) \((\d+)\)", line)
        if not m:
            return {}
        depth, ident = len(m[1]) // 3, m[3]
        while stack and stack[-1][0] >= depth:
            stack.pop()
        if stack:
            if stack[-1][0] + 1 != depth:
                return {}
            children[stack[-1][1]].append(ident)
        elif order:
            return {}
        order.append(ident)
        stack.append((depth, ident))
    ops = dict(zip(blocks[::2], blocks[1::2]))
    if (not order or len(order) != len(set(order)) or len(ops)*2 != len(blocks)
            or not set(order) <= ops.keys()):
        return {}
    if ops[order[0]].startswith(("Execute InsertInto", "InsertInto")):
        if len(children[order[0]]) != 1:
            return {}
        order = order[1:]

    def columns(block, kind):
        line = re.search(r"^"+kind+r" \[(\d+)\]: .*", block, re.M)
        if not line:
            return []
        exprs = _expressions(line[0])
        return exprs if len(exprs) == int(line[1]) else []

    def merge(values, role):
        result = defaultdict(set)
        for sources in values:
            if sources is None:
                return None
            for source, roles in sources.items():
                result[source].update(roles)
                result[source].add(role)
        return dict(result)

    def project(expr, known):
        value, sep, alias = expr.rpartition(" AS ")
        if not sep:
            return known.get(expr.removesuffix("L"))
        if value.lower() == "null" or (branches and re.fullmatch(r"-?\d+(?:\.\d+)?(?:E[+-]?\d+)?L?|unknown",value)):
            return {}
        if _ATTR.fullmatch(value):
            return known.get(value.removesuffix("L"))
        fallback = re.fullmatch(
            r"if \(\(NOT \(([\w$]+#\d+) = unknown\) AND isnotnull\(\1\)\)\) \1 else "
            r"coalesce\(([\w$]+#\d+), unknown\)", value)
        if fallback:
            return merge((known.get(k) for k in fallback.groups()), "conditional")
        if re.fullmatch(r"(?i)coalesce\([\w$#., -]+\)", value):
            args = [v.strip() for v in value[9:-1].split(",")]
            if all(_ATTR.fullmatch(v) or re.fullmatch(r"[\w.-]+", v) for v in args):
                return merge((known.get(v.removesuffix("L")) for v in args if "#" in v), "coalesce")
        if branches:
            binding=_binding(expr,True,False,True)
            if binding and binding[1]:
                parents,role=binding[1]
                return merge((known.get(k) for k in parents),role)
        return None

    schemas = {}
    # A final aggregate prints the original argument IDs, not the shuffle buffer IDs.
    # Carry input bindings only along a unary exchange chain and only for matching functions.
    partial = {}
    aggregates={"HashAggregate","SortAggregate","ObjectHashAggregate"}
    for ident in reversed(order):
        block = ops[ident]
        op = block.split()[0]
        inputs = [schemas[c] for c in children[ident]]
        source = inputs[0] if len(inputs) == 1 else []
        if branches and len(inputs)==1:
            child=children[ident][0]
            if op in aggregates:
                funcs=columns(block,"Functions")
                if funcs and all(f.startswith("partial_") for f in funcs):
                    partial[ident]=([f[8:] for f in funcs],source)
            elif op in ("Exchange","ShuffleQueryStage","AQEShuffleRead","Sort") and child in partial:
                partial[ident]=partial[child]
        if op == "Union":
            if len(inputs) < 2 or not inputs[0] or len({len(x) for x in inputs}) != 1:
                schemas[ident] = []
                continue
            # Spark keeps the first child's exprId. Every other input is positional.
            result = [(group[0][0], merge((v for _, v in group), "union")) for group in zip(*inputs)]
        elif op in ("SortMergeJoin", "BroadcastHashJoin", "ShuffledHashJoin"):
            result = inputs[0] + inputs[1] if len(inputs) == 2 and all(inputs) else []
        elif branches and op=="AQEShuffleRead":
            result=source
        elif op in ("Filter", "Sort", "Exchange", "ColumnarToRow", "BroadcastExchange", "Window"):
            result = source
            if op == "Filter" and source and ops[children[ident][0]].startswith("Window"):
                rank = re.search(r"row_number\(\) windowspecdefinition\([^\n]+?\) AS ([\w$]+#\d+)", ops[children[ident][0]])
                if rank and f"Condition : ({rank[1]} = 1)" in block:
                    result = [(k, merge([v], "row_number")) for k, v in source]
        else:
            exprs = columns(block, "Output") or columns(block, "Results")
            scan = SCAN.match(block)
            known = {}
            for k, v in source:
                known[k] = v if k not in known else None
            if branches and op in aggregates and len(inputs)==1 and child in partial:
                funcs,original=partial[child]
                if funcs==columns(block,"Functions"):
                    for k,v in original:
                        if k in known and known[k]!=v:
                            known[k]=None
                        else:
                            known[k]=v
            result = []
            for expr in exprs:
                key = expr.rsplit(" AS ", 1)[-1].removesuffix("L")
                attr = _ATTR.fullmatch(key)
                value = None
                if attr and scan and NAME.fullmatch(scan[1]) and not inputs:
                    value = {scan[1].lower()+"."+attr[1]: set()}
                elif attr and (op in ("Project","ShuffleQueryStage","BroadcastQueryStage") or
                               (branches and op in ("HashAggregate","SortAggregate","ObjectHashAggregate"))):
                    value = project(expr, known)
                result.append((key, value))
        schemas[ident] = result
    writes = [b for b in ops.values() if b.startswith(("Execute InsertInto", "InsertInto"))]
    if len(writes) != 1:
        return {}
    final = columns(writes[0], "Input")
    output = schemas[order[0]]
    if not final or [e.removesuffix("L") for e in final] != [k for k, _ in output]:
        return {}
    resolved = {}
    for key, values in output:
        attr = _ATTR.fullmatch(key)
        if attr:
            resolved[attr[1]] = set() if attr[1] in resolved else {
                (name, tuple(sorted(roles)) or ("projection",)) for name, roles in (values or {}).items()}
    return resolved


def write_days(arguments):
    return set(re.findall(r"(?i)\b[\w$]+=(?:Some\()?(\d{4}-\d\d-\d\d)\b",arguments.split("],",1)[0]))


@lru_cache(maxsize=512)
def projected_columns(path, stamp, size, reference=False, day=None, *, branches=False):
    text = path.read_text(errors="replace").replace(chr(96), "")
    writes = WRITE.findall(text)
    blocked = set(_BLOCKED.findall(text))
    tainted=set()
    if branches and blocked and blocked <= {"Expand","Generate"}:
        # Only columns independent of every expanding operator may pass.
        for block in re.split(r"(?m)^\(\d+\) ",text):
            if block.startswith(("Expand","Generate")):
                ids=set(re.findall(r"#(\d+)",block))
                if not ids or "Arguments:" not in block:
                    return None,{},()
                tainted.update(ids)
        blocked=set()
    if len(writes) != 1 or (blocked and "Union" not in blocked):
        return None, {}, ()
    partitions = write_days(writes[0])
    if day and partitions and partitions != {day}:
        return None, {}, ()
    target = writes[0].split(",")[0]
    if not NAME.fullmatch(target):
        catalog = CATALOG.findall(text)
        if len(catalog) != 1:
            return None, {}, ()
        target = ".".join(catalog[0])
    apps = set(re.findall(r"\bappid=(?:Some\()?([\w-]+)\b", writes[0])) - {"None"}
    if not apps:
        apps.update(re.findall(r"^PartitionFilters: [^\n]*?\bappid#\d+ = ([\w-]+)\)", text, re.M))
    if blocked and not reference:
        return target.lower(), _union_columns(text,branches), tuple(sorted(apps))
    if blocked - {"Union"}:
        return None, {}, ()
    scans, bindings = defaultdict(set), defaultdict(set)
    op, final = "", []
    for line in text.splitlines():
        if re.match(r"^\(\d+\) ", line):
            op = line.split(") ", 1)[1]
        elif op.startswith(("Execute InsertInto", "InsertInto")) and line.startswith("Input ["):
            final = _expressions(line)
        elif line.startswith(("Output [", "Results [")):
            scan = SCAN.match(op)
            aggregate = op.startswith(("SortAggregate", "HashAggregate", "ObjectHashAggregate"))
            if not scan and not aggregate and not op.startswith("Project"):
                continue
            for expression in _expressions(line):
                if scan:
                    m = _ATTR.fullmatch(expression)
                    if m and NAME.fullmatch(scan[1]):
                        scans[expression.removesuffix("L")].add(scan[1].lower()+"."+m[1])
                elif " AS " in expression:
                    binding = _binding(expression, aggregate, reference, branches)
                    if binding:
                        bindings[binding[0]].add(binding[1])

    def resolve(key, seen):
        if key.rsplit("#",1)[-1] in tainted or key in seen or len(seen) > 64:
            return set()
        if key in scans:
            if len(scans[key]) != 1 or key in bindings:
                return set()
            return {(next(iter(scans[key])), ())}
        options = bindings.get(key, set())
        if len(options) != 1 or None in options:
            return set()
        parents, role = next(iter(options))
        groups=[resolve(parent,seen | {key}) for parent in parents]
        if not all(groups):
            return set()
        return {(name, roles + (() if role == "projection" else (role,)))
                for group in groups for name,roles in group}

    resolved = {}
    for expr in final:
        m = _ATTR.fullmatch(expr)
        if not m:
            continue
        if m[1] in resolved:
            resolved[m[1]] = set()
            continue
        resolved[m[1]] = {(name, roles + (("union",) if blocked else ()) or ("projection",))
                          for name, roles in resolve(expr.removesuffix("L"), set())}
    return target.lower(), resolved, tuple(sorted(apps))


def direct_projection(path, stamp, size):
    table, columns, _ = projected_columns(path, stamp, size)
    return table, {col: next(iter(items))[0] if len(items) == 1 and
                   next(iter(items))[1] == ("projection",) else None for col, items in columns.items()}


def proof_edges(folder, files, item):
    # Only plans explicitly referenced by this record can contribute solid edges.
    outputs = defaultdict(list)
    for name in files:
        if not isinstance(name, str) or Path(name).name != name or not name.endswith(".plan.txt"):
            continue
        path = folder/name
        if not path.is_file() or path.is_symlink():
            continue
        stat = path.stat()
        dates = item.get("dates", [])
        table, columns, _ = projected_columns(path, stat.st_mtime_ns, stat.st_size,
                                              day=dates[0] if len(dates) == 1 else None)
        if not table:
            parsed = spark_plan(path, stat.st_mtime_ns, stat.st_size)
            if parsed:
                outputs[parsed[0].lower()].append({})
        if table:
            outputs[table].append(columns)
    yield from walk_columns(item,outputs.get)


def walk_columns(item, lookup, gaps=None, *, scoped=False):
    """Expand all independent branches. Ambiguity stops only the affected output."""
    todo=deque([(item["table"],item["field"])])
    seen=set()
    while todo:
        table,column=todo.popleft()
        target=table+"."+column
        if target in seen:
            continue
        seen.add(target)
        choices=lookup(table,column) if scoped else lookup(table)
        inputs=[cols.get(column,set()) for cols in choices or ()]
        if not inputs or not inputs[0] or any(values!=inputs[0] for values in inputs):
            if gaps is not None:
                gaps[target]=("no_plan" if not inputs else "ambiguous" if any(v!=inputs[0] for v in inputs)
                              else "unresolved")
            continue
        self_read=any(src==target for src,_ in inputs[0])
        for src,roles in sorted(inputs[0]):
            if src==target:
                continue
            if self_read:
                roles+=("self_read",)
            yield [src,target,[["plan",role] for role in roles]]
            if src not in seen:
                todo.append(src.rsplit(".",1))
