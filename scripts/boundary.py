"""Prove an as-run field boundary using complete, versioned input projections."""

from collections import defaultdict

from evidence import SIDES, _typed, parse_partition


def input_version(meta, table, partition):
    version = meta.get("input_versions", {}).get(table)
    if isinstance(version, dict) and len(partition) == 1:
        version = version.get(str(next(iter(partition.values()))))
    return version if isinstance(version, str) and version.strip() else None


def _full_pair(node, statuses):
    scope, comparison = node["scope"], node["comparison"]
    if (
        not node.get("query_bound")
        or node.get("block")
        or scope.get("physical")
        or scope.get("observation", "records") != "records"
        or not scope.get("keys")
        or scope.get("selection") != {"mode": "all"}
        or parse_partition(scope.get("row_scope"))
        or comparison["status"] not in statuses
    ):
        return None
    summary = comparison["summary"]
    if any(summary[f"{side}_rows"] != summary[f"{side}_keys"] for side in SIDES):
        return None
    return node["_step"]["pair"]


def _at_versions(pair, versions):
    return all(
        isinstance(versions.get(side), str)
        and versions[side].strip()
        and pair[side].get("snapshot") == versions[side]
        for side in SIDES
    )


def _dependencies(node, side, partition):
    value = node["lineage"][side]
    profiles = [value, *(node["key_lineage"][side][key] for key in node["scope"]["keys"])]
    scans = value["input_reads"]
    fields = {}
    for scan in scans:
        table = scan["table"]
        # Table-level snapshot IDs cannot distinguish alternate reads of a self join.
        if (
            table in fields
            or scan["status"] != "same_g"
            or _typed(parse_partition(scan["partition"])) != partition
        ):
            return None
        fields[table] = set()
    if not fields:
        return None

    for profile in profiles:
        if profile.get("flags") != [] or profile.get("range_blockers") or profile["input_reads"] != scans:
            return None
        seen_rows = set()
        for edge in profile["inputs"]:
            table, column = edge["table"], edge["field"]
            if table not in fields or not edge.get("roles"):
                return None
            if column == "*":
                if edge["roles"] != ["rows"]:
                    return None
                seen_rows.add(table)
            else:
                fields[table].add(column)
        if seen_rows != fields.keys():
            return None
    return fields


def _source_branches(candidates, columns, partition, environments, versions):
    grains, inconsistent = {}, set()
    for candidate in candidates:
        scope = candidate["scope"]
        if (
            _typed(parse_partition(scope.get("partition"))) != partition
            or scope.get("environments") != environments
        ):
            continue
        pair = _full_pair(candidate, ("equal", "empty_partition"))
        if not pair or not _at_versions(pair, versions):
            continue
        keys = tuple(scope["keys"])
        if keys in inconsistent:
            continue
        # Equality already proves that this receipt's right key set equals its left.
        population = frozenset(
            tuple(_typed(row[key]) for key in keys) for row in pair["left"].get("rows", [])
        )
        expected, by_field = grains.setdefault(keys, (population, {}))
        if population != expected:
            inconsistent.add(keys)
            continue
        by_field[scope["field"]] = candidate["branch_id"]

    for keys, (_, by_field) in sorted(grains.items()):
        if keys in inconsistent:
            continue
        needed = columns - set(keys)
        if needed <= by_field.keys():
            branches = {by_field[column] for column in needed}
            return branches or {min(by_field.values())}
    return None


def equal_input_cut(node, nodes):
    """Return the supporting branch IDs, or None when the input boundary is unproved.

    Nodes come from the ledger's validated comparisons and SQL hash checks.
    Each key profile must come from the same cached producer as the value profile.
    """
    try:
        if not node.get("as_run"):
            return None
        pair = _full_pair(node, ("different",))
        if not pair:
            return None
        scope, metadata = node["scope"], node["_meta"]
        if not _at_versions(pair, {side: metadata[side]["output_version"] for side in SIDES}):
            return None
        original = parse_partition(scope["partition"])
        if not original:
            return None
        partition = _typed(original)
        left, right = [_dependencies(node, side, partition) for side in SIDES]
        if left is None or right is None or left.keys() != right.keys():
            return None

        sources = defaultdict(list)
        for candidate in nodes.values():
            table = candidate["scope"]["table"]
            if table in left:
                sources[table].append(candidate)
        proof = set()
        for table in left:
            versions = {side: input_version(metadata[side], table, original) for side in SIDES}
            fields = (left[table] | right[table]) - original.keys()
            branches = _source_branches(sources[table], fields, partition, scope["environments"], versions)
            if branches is None:
                return None
            proof.update(branches)
        return sorted(proof)
    except (KeyError, TypeError, ValueError):
        return None
