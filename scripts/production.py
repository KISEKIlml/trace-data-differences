"""Bind physical column lineage from one as-run INSERT. This module never executes SQL."""

from collections import defaultdict
from collections.abc import Mapping
from operator import ge, gt, le, lt

from sqlglot import exp, parse
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, build_scope
from sqlglot.schema import ensure_schema

from evidence import IDENTIFIER_RE, parse_partition


_SELECT_ARGS = {
    "expressions",
    "from_",
    "joins",
    "where",
    "group",
    "having",
    "qualify",
    "distinct",
    "order",
    "window",
    "windows",
    "limit",
    "offset",
    "with_",
    "hint",
}
_UNION_ARGS = {"this", "expression", "distinct", "with_"}
_INSERT_ARGS = {"this", "expression", "overwrite", "with_"}
_TABLE_ARGS = {"this", "db", "catalog", "alias"}
_CLAUSES = {
    "where": "filter",
    "group": "group",
    "having": "filter",
    "qualify": "filter",
    "order": "order",
    "limit": "limit",
    "offset": "limit",
}
_BOUNDS = {exp.GT: "gt", exp.GTE: "ge", exp.LT: "lt", exp.LTE: "le"}
_REVERSE = {"gt": "lt", "ge": "le", "lt": "gt", "le": "ge"}
_COMPARE = {"gt": gt, "ge": ge, "lt": lt, "le": le}
_PROJECTION_NODES = (
    exp.Column,
    exp.Identifier,
    exp.Literal,
    exp.Null,
    exp.Boolean,
    exp.Paren,
    exp.Cast,
    exp.DataType,
    exp.DataTypeParam,
    exp.Coalesce,
    exp.Add,
    exp.Sub,
    exp.Mul,
    exp.Div,
    exp.Mod,
    exp.Neg,
)
_UNSTABLE_FUNCS = {
    "localtimestamp",
    "monotonicallyincreasingid",
    "rand",
    "randn",
    "randstr",
    "sparkpartitionid",
    "uuid",
    "inputfilename",
    "sessionuser",
    "systimestamp",
    "utctimestamp",
}
_ORDER_SENSITIVE_AGGREGATES = (
    exp.First,
    exp.Last,
    exp.FirstValue,
    exp.LastValue,
    exp.NthValue,
    exp.AnyValue,
    exp.ArgMax,
    exp.ArgMin,
    exp.Mode,
    exp.ArrayAgg,
    exp.ArrayUniqueAgg,
    exp.ArrayConcatAgg,
    exp.ArrayUnionAgg,
    exp.GroupConcat,
    exp.JSONArrayAgg,
    exp.JSONObjectAgg,
    exp.JSONBObjectAgg,
    exp.ObjectAgg,
)


def _unsupported(node, allowed, label):
    if any(value for name, value in node.args.items() if name not in allowed):
        raise ValueError("Unsupported " + label + " clause or modifier")


def _name(value, label):
    if not isinstance(value, str) or not IDENTIFIER_RE.fullmatch(value):
        raise ValueError("Invalid " + label)
    return value


def table_name(table):
    if not isinstance(table, exp.Table) or len(table.parts) not in (2, 3):
        raise ValueError("Bind a database-qualified physical table")
    return ".".join(_name(part.name, "physical table identifier") for part in table.parts)


def _literal(node):
    if isinstance(node, exp.Boolean):
        return node.this
    if isinstance(node, exp.Literal):
        if node.is_string:
            return node.this
        return parse_partition("p=" + node.this)["p"]
    if isinstance(node, exp.Neg) and isinstance(node.this, exp.Literal) and node.this.is_number:
        return parse_partition("p=-" + node.this.this)["p"]
    return None


def _same_value(left, right):
    return type(left) is type(right) and left == right


def _same_partition(left, right):
    return left.keys() == right.keys() and all(_same_value(left[key], right[key]) for key in left)


def _check_query(query):
    """Reject syntax whose row or physical-source dependencies we cannot bind."""
    for node in query.walk():
        if isinstance(node, exp.Select):
            _unsupported(node, _SELECT_ARGS, "SELECT")
        elif isinstance(node, exp.Union):
            if node.args.get("distinct") is not False:
                raise ValueError("Only positional UNION ALL is supported")
            _unsupported(node, _UNION_ARGS, "UNION ALL")
        elif isinstance(node, exp.SetOperation):
            raise ValueError("Only positional UNION ALL is supported")
        if isinstance(node, (exp.Select, exp.Union)) and node is not query:
            if not isinstance(node.parent, (exp.CTE, exp.Subquery, exp.Union)):
                raise ValueError("Nested scalar or predicate subquery needs explicit binding")
        if isinstance(node, exp.Subquery):
            if not isinstance(node.parent, (exp.From, exp.Join, exp.Union)):
                raise ValueError("Nested scalar or predicate subquery needs explicit binding")
            _unsupported(node, {"this", "alias"}, "derived relation")
        if isinstance(node, exp.With) and node.args.get("recursive"):
            raise ValueError("Recursive WITH needs explicit binding")
        if isinstance(node, exp.Join):
            if node.args.get("using") or node.args.get("method"):
                raise ValueError("Join key mapping needs explicit binding")
            _unsupported(node, {"this", "on", "side", "kind"}, "JOIN")
        if isinstance(node, exp.Table):
            _unsupported(node, _TABLE_ARGS, "table source")
            if not isinstance(node.this, exp.Identifier):
                raise ValueError("External or generated table source needs explicit binding")
            if node.alias_column_names:
                raise ValueError("Physical table column aliases need explicit binding")
        if isinstance(node, (exp.UDTF, exp.GenerateSeries, exp.OpenJSON)):
            raise ValueError("Row-generating expression needs explicit binding")
        if isinstance(node, (exp.Parameter, exp.Placeholder, exp.SessionParameter)):
            raise ValueError("Unresolved runtime SQL parameter")
        if isinstance(node, exp.Anonymous) and node.find_ancestor(exp.Hint) is None:
            raise ValueError("Unresolved function dependency: " + node.name)
        if isinstance(node, exp.Window) and (node.args.get("alias") or isinstance(node.parent, exp.Select)):
            raise ValueError("Named window binding is unsupported")


def _bound_schema(query, meta, dialect):
    schema = ensure_schema(meta.get("schema"), dialect=dialect)
    stars = [node for node in query.find_all(exp.Star) if not isinstance(node.parent, exp.Count)]
    if not stars:
        return schema
    for star in stars:
        projection = star.parent if isinstance(star.parent, exp.Column) else star
        if (
            any(star.args.values())
            or not isinstance(projection.parent, exp.Select)
            or projection not in projection.parent.selects
        ):
            raise ValueError("Unsupported wildcard expansion")
        if isinstance(projection, exp.Column) and len(projection.parts) != 2:
            raise ValueError("Wildcard needs a bound relation alias")
    order = meta.get("source_column_order", {})
    if not isinstance(order, Mapping):
        raise ValueError("Use a table-keyed source_column_order mapping")
    root = build_scope(query)
    if root is None:
        raise ValueError("Cannot bind wildcard projection scope")
    for scope in root.traverse():
        if not isinstance(scope.expression, exp.Select):
            continue
        sources = scope.selected_sources
        for projection in scope.expression.selects:
            if not projection.is_star:
                continue
            if isinstance(projection, exp.Column):
                if projection.table not in sources:
                    raise ValueError("Wildcard references an unbound relation")
                source_list = [sources[projection.table]]
            else:
                source_list = sources.values()
            for _, source in source_list:
                if isinstance(source, Scope):
                    continue
                table = table_name(source)
                columns = order.get(table)
                types = schema.find(source)
                if (
                    not isinstance(columns, (list, tuple))
                    or not columns
                    or not types
                    or any(not isinstance(name, str) for name in columns)
                    or len(set(columns)) != len(columns)
                    or set(columns) != set(types)
                ):
                    raise ValueError("Wildcard needs a complete source_column_order for " + table)
                schema.add_table(source, {name: types[name] for name in columns})
    return schema


def target_select(sql, meta):
    dialect = meta.get("dialect")
    if not isinstance(dialect, str) or not dialect or not isinstance(meta.get("table"), str):
        raise ValueError("Bind the as-run SQL dialect and write table")
    partition = parse_partition(meta.get("partition"))
    if not partition:
        raise ValueError("The original output partition is missing")
    statements = [s for s in parse(sql, read=dialect) if s is not None]
    if len(statements) != 1 or not isinstance(statements[0], exp.Insert):
        raise ValueError("Extract the single as-run INSERT for this output")
    insert = statements[0]
    _unsupported(insert, _INSERT_ARGS, "INSERT")
    target = insert.this
    columns = meta.get("target_columns") or []
    if isinstance(target, exp.Schema):
        if not all(isinstance(c, exp.Identifier) for c in target.expressions):
            raise ValueError("The INSERT target list needs explicit binding")
        explicit = [c.name for c in target.expressions]
        if columns and tuple(columns) != tuple(explicit):
            raise ValueError("Target order conflicts with the explicit INSERT list")
        target, columns = target.this, explicit
    if table_name(target) != meta["table"]:
        raise ValueError("The INSERT writes another table")
    _unsupported(target, _TABLE_ARGS | {"partition"}, "write target")
    if target.args.get("alias"):
        raise ValueError("Aliased write target needs explicit binding")
    part = target.args.get("partition")
    if not part:
        raise ValueError("The INSERT lacks an instance-resolved static output partition")
    written = {}
    for eq in part.expressions:
        if not isinstance(eq, exp.EQ) or not isinstance(eq.this, (exp.Identifier, exp.Column)):
            raise ValueError("Dynamic output partition needs an instance-resolved statement")
        name, value = eq.this.name, _literal(eq.expression)
        if name in written or value is None or isinstance(eq.this, exp.Column) and eq.this.table:
            raise ValueError("Invalid or dynamic output partition assignment")
        written[name] = value
    if not _same_partition(written, partition):
        raise ValueError("Static INSERT partition differs from the original partition")
    if not isinstance(columns, (list, tuple)) or not columns:
        raise ValueError("Supply the ordered output columns used by this instance")
    for column in columns:
        _name(column, "ordered output column")
    names = [column.lower() for column in columns]
    if len(set(names)) != len(names) or set(names) & {column.lower() for column in partition}:
        raise ValueError("The ordered output schema contains duplicate or static partition columns")
    if not isinstance(insert.expression, (exp.Select, exp.Union)):
        raise ValueError("Unsupported production query body")
    query = insert.expression.copy()
    if insert.args.get("with_"):
        if query.args.get("with_"):
            raise ValueError("Multiple WITH bindings need inspection")
        query.set("with_", insert.args["with_"].copy())
    _check_query(query)
    schema = _bound_schema(query, meta, dialect)
    # Without a catalog SQLGlot leaves bare columns unbound even for one physical source.
    tables = list(query.find_all(exp.Table))
    if (len(tables) == 1 and not meta.get("schema") and isinstance(query, exp.Select)
            and not query.find(exp.Subquery, exp.CTE, exp.Join)):
        aliases = {s.alias for s in query.selects if s.alias}
        for column in query.find_all(exp.Column):
            if column.table or column.is_star:
                continue
            if column.name in aliases and column.find_ancestor(exp.Group, exp.Order, exp.Having, exp.Qualify):
                continue
            column.set("table", exp.to_identifier(tables[0].alias_or_name))
    tree = qualify(query, dialect=dialect, schema=schema, identify=False, validate_qualify_columns=True)
    if any(not isinstance(star.parent, exp.Count) for star in tree.find_all(exp.Star)):
        raise ValueError("Unexpanded wildcard dependency needs a bound source schema")
    if len(tree.selects) != len(columns):
        raise ValueError("Projection width differs from the bound output schema")
    return tree, tuple(columns), partition, schema, bool(insert.args.get("overwrite"))


def null_class(expr):
    """Return only a data-independent NULL guarantee."""
    expr = expr.unalias()
    if isinstance(expr, exp.Paren):
        return null_class(expr.this)
    if isinstance(expr, exp.Null) or isinstance(expr, exp.Cast) and isinstance(expr.this, exp.Null):
        return "null"
    if isinstance(expr, (exp.Literal, exp.Boolean)):
        return "non_null"
    if isinstance(expr, exp.Coalesce) and any(
        null_class(branch) == "non_null" for branch in [expr.this, *expr.expressions]
    ):
        return "non_null"
    return "unknown"


def _and_terms(node):
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.And):
        return [*_and_terms(node.this), *_and_terms(node.expression)]
    return [node]


def _membership(node, column):
    if isinstance(node, exp.Paren):
        return _membership(node.this, column)
    if isinstance(node, exp.EQ):
        if column(node.this):
            value = _literal(node.expression)
        elif column(node.expression):
            value = _literal(node.this)
        else:
            return None
        return None if value is None else [value]
    if isinstance(node, exp.In) and column(node.this) and node.expressions and not node.args.get("not"):
        values = [_literal(item) for item in node.expressions]
        return None if None in values else values
    if isinstance(node, exp.Or):
        left = _membership(node.this, column)
        right = _membership(node.expression, column)
        if left is not None and right is not None:
            return left + right
    return None


def _partition_terms(terms, alias, name, dialect):
    def column(node):
        return isinstance(node, exp.Column) and node.table == alias and node.name == name

    predicates = []
    for node, clause in terms:
        values = _membership(node, column)
        info = {"column": name, "clause": clause, "sql": node.sql(dialect=dialect)}
        if values is not None:
            predicates.append({**info, "kind": "values", "values": values})
        elif isinstance(node, exp.Between) and column(node.this) and not node.args.get("symmetric"):
            low, high = _literal(node.args["low"]), _literal(node.args["high"])
            if low is not None and high is not None:
                predicates.append({**info, "kind": "range", "bounds": {"ge": low, "le": high}})
        elif type(node) in _BOUNDS:
            op = _BOUNDS[type(node)]
            if column(node.this):
                bound = _literal(node.expression)
            elif column(node.expression):
                bound, op = _literal(node.this), _REVERSE[op]
            else:
                continue
            if bound is not None:
                predicates.append({**info, "kind": "range", "bounds": {op: bound}})
    return predicates


def _within(value, bounds):
    return all(type(bound) is type(value) and _COMPARE[op](value, bound) for op, bound in bounds)


def _classify_partition(predicates, expected):
    """Check the intersection of conjunctive physical constraints for one column."""
    memberships = [item["values"] for item in predicates if item["kind"] == "values"]
    bounds = [pair for item in predicates for pair in item.get("bounds", {}).items()]
    if memberships:
        possible = [
            value
            for value in memberships[0]
            if all(
                any(_same_value(value, candidate) for candidate in allowed) for allowed in memberships[1:]
            )
            and _within(value, bounds)
        ]
        if not possible:
            return "contradictory", None
        unique = possible[0] if all(_same_value(possible[0], value) for value in possible) else None
        return ("same_g" if _same_value(unique, expected) else "outside_g"), unique
    if not bounds or any(type(bound) is not type(expected) for _, bound in bounds):
        return "unknown", None
    lows, highs = (
        [(bound, op == "ge") for op, bound in bounds if op in ("gt", "ge")],
        [(bound, op == "le") for op, bound in bounds if op in ("lt", "le")],
    )
    if lows and highs:
        low = max(lows, key=lambda pair: (pair[0], not pair[1]))
        high = min(highs)
        if low[0] > high[0] or low[0] == high[0] and not (low[1] and high[1]):
            return "contradictory", None
        if low[0] == high[0]:
            return ("same_g" if _same_value(low[0], expected) else "outside_g"), low[0]
    return "outside_g", None


def _join_constraints(select, alias):
    """Only ON terms that constrain an unpreserved relation can bind a partition."""
    prior = set()
    if select.args.get("from_"):
        prior.add(select.args["from_"].this.alias_or_name)
    for join in select.args.get("joins") or []:
        right = join.this.alias_or_name
        constrained_right = alias == right and join.side not in ("RIGHT", "FULL")
        constrained_left = alias in prior and join.side not in ("LEFT", "FULL") and join.kind != "ANTI"
        if (constrained_right or constrained_left) and join.args.get("on"):
            yield from ((term, "join_on") for term in _and_terms(join.args["on"]))
        prior.add(right)


def _scan(select, alias, source, path, partition, meta):
    table = table_name(source)
    mappings = meta.get("input_partition_columns", {})
    mapping = mappings.get(table, {}) if isinstance(mappings, Mapping) else None
    if not isinstance(mapping, Mapping) or set(mapping) - set(partition):
        raise ValueError("Invalid source partition column mapping for " + table)
    physical = {
        _name(mapping.get(name, name), "physical partition column"): value
        for name, value in partition.items()
    }
    if len({column.lower() for column in physical}) != len(partition):
        raise ValueError("Conflicting source partition column mapping for " + table)
    where = select.args.get("where")
    terms = [(term, "where") for term in _and_terms(where.this)] if where else []
    terms.extend(_join_constraints(select, alias))
    reads, concrete, statuses = [], {}, []
    for column, value in physical.items():
        predicates = _partition_terms(terms, alias, column, meta["dialect"])
        status, unique = _classify_partition(predicates, value)
        reads.extend(predicates)
        statuses.append(status)
        if unique is not None:
            concrete[column] = unique
    if "contradictory" in statuses:
        status = "unknown"
    elif "outside_g" in statuses:
        status = "outside_g"
    else:
        status = "unknown" if "unknown" in statuses else "same_g"
    return {
        "table": table,
        "alias": alias,
        "path": path,
        "status": status,
        "partition": concrete,
        "physical_predicates": reads,
    }


def _whole_partition(where, scan):
    """The predicate must consist solely of exact partition equalities."""
    return (
        bool(where)
        and len(scan["physical_predicates"]) == len(_and_terms(where.this))
        and all(
            item["kind"] == "values" and len(item["values"]) == 1 for item in scan["physical_predicates"]
        )
    )


def _lineage(sql, meta, field):
    tree, outputs, partition, schema, overwrites = target_select(sql, meta)
    if field not in outputs:
        raise ValueError("Field absent from bound output order")
    root = build_scope(tree)
    if root is None:
        raise ValueError("Cannot bind production query scope")
    deps, flags, scans = defaultdict(set), set(), []
    relations, active, visited = {}, set(), set()

    def source_bindings(context):
        if context not in relations:
            # Scope.selected_sources omits SEMI and ANTI join inputs.
            sources = {}
            for alias, ref in context.references:
                if not alias or alias in sources or alias not in context.sources:
                    raise ValueError("Ambiguous or missing source binding: " + str(alias))
                sources[alias] = (ref, context.sources[alias])
            relations[context] = sources
        return relations[context]

    def scan_sources(context, path):
        node = context.expression
        if isinstance(node, exp.Union):
            branches = context.set_operation_scopes
            if len(branches) != 2 or any(
                len(branch.expression.selects) != len(node.selects) for branch in branches
            ):
                raise ValueError("Projection width differs between UNION ALL branches")
            for i, branch in enumerate(branches, 1):
                scan_sources(branch, f"{path}/union[{i}]")
            return
        if not isinstance(node, exp.Select):
            raise ValueError("Unsupported physical relation " + node.key)
        for alias, (ref, source) in source_bindings(context).items():
            if isinstance(source, Scope):
                kind = "cte" if isinstance(ref, exp.Table) else "derived"
                scan_sources(source, f"{path}/{kind}:{alias}")
            elif isinstance(source, exp.Table):
                scans.append(_scan(node, alias, source, f"{path}/scan:{alias}", partition, meta))
                deps[table_name(source), "*"].add("rows")
            else:
                raise ValueError("Unresolved row source")
        if node.args.get("limit") or node.args.get("offset"):
            flags.add("limited")

    def walk_expr(node, context, role):
        if isinstance(node, exp.Window):
            walk_expr(node.this, context, role)
            for name, value in node.args.items():
                if name != "this":
                    for item in value if isinstance(value, list) else [value]:
                        if isinstance(item, exp.Expr):
                            walk_expr(item, context, "window")
            return
        if isinstance(node, (exp.Select, exp.Subquery, exp.SetOperation)):
            raise ValueError("Nested subquery dependency needs explicit binding")
        if not isinstance(node, exp.Column):
            for child in node.iter_expressions():
                walk_expr(child, context, role)
            return
        alias = node.table
        if not alias and role in ("order", "group", "filter"):
            visit(context, node.name, role)
            return
        ref = source_bindings(context).get(alias)
        source = ref[1] if ref else None
        if isinstance(source, Scope):
            visit(source, node.name, role)
        elif isinstance(source, exp.Table):
            name = table_name(source)
            column = _name(node.name, "physical source column")
            if schema.find(source) is not None and not schema.has_column(source, column):
                raise ValueError("Column missing from bound source schema: " + name + "." + column)
            deps[name, column].add(role)
        else:
            raise ValueError("Unbound physical column " + node.sql())

    def visit(context, column, role, by_index=False):
        marker = (context, column, role, by_index)
        if marker in active:
            raise ValueError("Cyclic projection dependency: " + str(column))
        if marker in visited:
            return
        active.add(marker)
        node = context.expression
        if by_index:
            index = column
        else:
            names = [projection.alias_or_name for projection in node.selects]
            if names.count(column) != 1:
                raise ValueError("Ambiguous or missing projection " + column)
            index = names.index(column)
        if isinstance(node, exp.Union):
            for branch in context.set_operation_scopes:
                visit(branch, index, role, True)
        else:
            walk_expr(node.selects[index], context, role)
        active.remove(marker)
        visited.add(marker)

    def row_dependencies(context):
        node = context.expression
        for join in node.args.get("joins") or []:
            if join.args.get("on"):
                walk_expr(join.args["on"], context, "join")
        for clause, tag in _CLAUSES.items():
            if node.args.get(clause):
                walk_expr(node.args[clause], context, tag)
        if node.args.get("distinct"):
            for projection in node.selects:
                walk_expr(projection, context, "distinct")
        for projection in node.selects:
            for aggregate in projection.find_all(exp.AggFunc):
                if aggregate.find_ancestor(exp.Window) is None:
                    walk_expr(aggregate, context, "aggregate")

    scan_sources(root, "root")
    index = outputs.index(field)
    visit(root, index, "value", True)
    for context in relations:
        row_dependencies(context)
    expression = tree.selects[index].unalias()
    range_blockers = [scan for scan in scans if scan["status"] == "outside_g"]
    if range_blockers:
        flags.add("outside_g")
    if any(scan["status"] == "unknown" for scan in scans):
        flags.add("partition_unverified")
    if any(fun.key.startswith("current") or fun.key in _UNSTABLE_FUNCS for fun in tree.find_all(exp.Func)):
        flags.add("non_deterministic")
    if tree.find(exp.Window, *_ORDER_SENSITIVE_AGGREGATES) is not None:
        flags.add("order_sensitive")
    if not overwrites:
        flags.add("append_write")

    identity, projection_input, identity_keys, known_null = None, None, {}, "unknown"
    simple = (
        isinstance(tree, exp.Select)
        and len(scans) == 1
        and not flags
        and scans[0]["status"] == "same_g"
        and not any(
            tree.args.get(key)
            for key in (
                "joins",
                "group",
                "having",
                "qualify",
                "distinct",
                "limit",
                "offset",
                "with_",
                "windows",
                "order",
            )
        )
        and not any(tree.find(kind) is not None for kind in (exp.AggFunc, exp.Window, exp.Subquery))
        and _whole_partition(tree.args.get("where"), scans[0])
    )
    if simple and all(isinstance(item, _PROJECTION_NODES) for item in expression.walk()):
        source_table = scans[0]["table"]
        alias, (_, physical_table) = next(iter(source_bindings(root).items()))
        identity_keys = {
            output: projection.unalias().name
            for output, projection in zip(outputs, tree.selects)
            if isinstance(projection.unalias(), exp.Column)
            and projection.unalias().table == alias
            and IDENTIFIER_RE.fullmatch(projection.unalias().name)
            and (
                schema.find(physical_table) is None
                or schema.has_column(physical_table, projection.unalias().name)
            )
        }
        value_columns = {col.name for col in expression.find_all(exp.Column)}
        if len(value_columns) == 1:
            projection_input = source_table + "." + next(iter(value_columns))
        if isinstance(expression, exp.Column):
            identity = projection_input
        known_null = null_class(expression)

    return {
        "expression": expression.sql(dialect=meta["dialect"]),
        "null_class": known_null,
        "identity": identity,
        "projection_input": projection_input,
        "identity_keys": identity_keys,
        "flags": sorted(flags),
        "inputs": [
            {"table": t, "field": f, "roles": sorted(roles)} for (t, f), roles in sorted(deps.items())
        ],
        "input_reads": scans,
        "range_blockers": range_blockers,
    }


def lineage(sql, meta, field):
    """Return bound lineage and AST partition coverage, or reject the entire statement."""
    try:
        return _lineage(sql, meta, field)
    except SqlglotError as exc:
        raise ValueError("SQL lineage unresolved: " + str(exc)) from exc
