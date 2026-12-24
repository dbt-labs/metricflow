from __future__ import annotations

import logging
from collections.abc import Callable
from typing import NoReturn

from sqlglot import exp
from sqlglot.dialects.dialect import DialectType
from sqlglot.optimizer.scope import traverse_scope, walk_in_scope

from metricflow_sql.compiler.guard import TRUSTED
from metricflow_sql.compiler.rules.expand_structs import expand_items
from metricflow_sql.utils.sql import (
    conjuncts,
    group_all_keys,
    group_of_sets,
    grouping_id_expression,
    grouping_weights,
    internal_alias,
    is_aggregate,
    is_window_function,
    normalize_group,
    per_argument,
)

logger = logging.getLogger(__name__)

# A scan builds the rows a level reads: the projections grouped by the grouping sets, each
# projection read at the groups its alias maps to, or at all of them when missing. A dataset
# query's scan is its own FROM, joins and WHERE; a constellation's is its branches joined.
Scan = Callable[
    [list[exp.Expr], list[tuple[exp.Expr, ...]], dict[str, list[tuple[exp.Expr, ...]]]],
    exp.Select,
]

# The groups each scan column is read at. Fan-out PERs added to the scan later are expanded
# again, and must keep them.
_NEEDS = "per_needs"


def expand_per(expression: exp.Expr, dialect: DialectType = None) -> exp.Expr:
    """
    Rewrite f(agg PER (columns)): AVG(SUM(x) PER (c)) in a select grouped by "g" computes
    SUM(x) per "g" and "c", then averages those values per "g". Every select is rewritten into
    one scan grouped by the grouping sets its aggregates need, with a GROUPING id that tells the
    sets apart, and a collapse per level of PER nesting reading its own sets' rows:

        SELECT g, SUM(x), AVG(SUM(x) PER (c)) FROM t GROUP BY g
        =>
        SELECT g,
               MAX(x) FILTER (WHERE _group_id = 1),
               AVG(x) FILTER (WHERE _group_id = 0)
        FROM (
          SELECT g, SUM(x) AS x, GROUPING(c) AS _group_id FROM t GROUP BY GROUPING SETS ((g), (g, c))
        ) AS grouped
        GROUP BY g

    GROUPING, like that id, is computed by the scan and carried up as a key, so a select this
    rule wrote can be expanded again, e.g. after expand_datasets writes the PERs that count each
    row of a join that fans out once.
    """
    for select in list(expression.find_all(exp.Select)):
        expand_select(select, dialect)
    return expression


def _fail(dialect: DialectType, message: str, expr: exp.Expr | None = None) -> NoReturn:
    if expr is not None:
        message = f"{message}: {expr.sql(dialect=dialect)}"
    raise ValueError(message)


def _requested_groups(select: exp.Select) -> list[tuple[exp.Expr, ...]]:
    group = select.args.get("group")
    if group is None:
        return [()]
    if group.args.get("all") and not group.expressions:
        return [tuple(select.expressions[i].unalias() for i in group_all_keys(select))]
    return normalize_group(group)


def resolve_window_exclusions(select: exp.Select, projections: list[exp.Expr]) -> None:
    """Resolve exclusions against the grouping of the select the windows came from."""
    exclusions, _ = _find_per(projections)
    if exclusions:
        _resolve_partition_by_excluding(exclusions, _requested_groups(select), dialect=None)


def expand_select(select: exp.Select, dialect: DialectType = None) -> tuple[exp.Select, exp.Select]:
    """
    Expands the select's PERs. Returns the select that groups, the one inside when its filter
    moved around it, and the scan.
    """
    # Normalizing the GROUP BY lists every grouping set, 2^n for a CUBE, so first make sure
    # there is something to expand.
    exclusions, has_per = _find_per(select.expressions)
    if not exclusions and not has_per:
        return select, select

    def scan(
        projections: list[exp.Expr],
        requested_groups: list[tuple[exp.Expr, ...]],
        needs: dict[str, list[tuple[exp.Expr, ...]]],
    ) -> exp.Select:
        """The select's FROM, joins and WHERE grouped by requested_groups."""
        rows = exp.Select(
            expressions=projections,
            group=group_of_sets(requested_groups),
            from_=select.args.get("from_"),
            joins=select.args.get("joins"),
            where=select.args.get("where"),
        )
        rows.meta[_NEEDS] = needs
        return rows

    groups = _requested_groups(select)
    # A split leaves them on the select around the inner one.
    needs = select.meta.get(_NEEDS, {})
    inner = _filter_after_windows(select, exclusions, groups, dialect)
    if inner is not select:
        # The select around it resolved the windows it kept.
        select = inner
        exclusions, has_per = _find_per(select.expressions)
    expanded = _expand_over(select.expressions, groups, needs, exclusions, has_per, scan, dialect)
    if expanded is None:
        return select, select
    outer, rows = expanded
    order = select.args.get("order")
    if order is not None:
        _order_from_grouped(order, groups, outer)
    for key in ("expressions", "from_", "joins", "where", "group", "having"):
        select.set(key, outer.args.get(key))
    return select, rows


def _filter_after_windows(
    select: exp.Select,
    exclusions: list[exp.PartitionByExcluding],
    groups: list[tuple[exp.Expr, ...]],
    dialect: DialectType,
) -> exp.Select:
    """
    A window that excludes a GROUP BY key and orders by it reads every value of that key, so a
    WHERE condition on the key, reading GROUP BY keys only, filters after it, in a select around
    this one. That select also computes the windows that read across the key without ordering
    by it, e.g. SUM(SUM(x)) OVER (), which see the rows the condition keeps:

        SELECT d, LAG(SUM(x)) OVER (PARTITION BY EXCLUDING d ORDER BY d) AS p
        FROM t WHERE d >= 3 AND y = 1 GROUP BY d
        =>
        SELECT windowed.d AS d, windowed.p AS p
        FROM (SELECT d, LAG(SUM(x)) OVER (...) AS p FROM t WHERE y = 1 GROUP BY d) AS windowed
        WHERE windowed.d >= 3

    A permission's condition stays where it is, so the windows read only the rows it keeps.

    Returns the select left to expand: the inner one, or select when no condition moves.
    """
    where = select.args.get("where")
    if where is None or not exclusions or len(groups) != 1:
        return select
    grain = groups[0]
    # A constant, or the position of one, isn't a key the rows differ in.
    keys = [key for key in grain if key.find(exp.Column) is not None]
    along: list[exp.Expr] = []
    for exclusion in exclusions:
        window = exclusion.find_ancestor(exp.Window)
        assert window is not None
        _, ordered = _span(window, keys)
        along.extend(ordered)
    if not along:
        return select
    moved: list[exp.Expr] = []
    rest: list[exp.Expr] = []
    read: list[exp.Expr] = []
    for conjunct in conjuncts(where.this):
        own = _own_keys(conjunct, keys)
        # A permission's condition picks the rows the caller may read, a window's included.
        if any(key in along for key in own) and not conjunct.meta.get(TRUSTED):
            moved.append(conjunct)
            read.extend(own)
        else:
            rest.append(conjunct)
    if not moved:
        return select
    after: list[tuple[exp.Expr, exp.Window]] = []
    for projection in select.expressions:
        for node in walk_in_scope(projection):
            if isinstance(node, exp.Window):
                spanned, ordered = _span(node, keys)
                if any(key in spanned and key not in ordered for key in read):
                    after.append((projection, node))
    for projection, window in after:
        if isinstance(window.find_ancestor(exp.Per, exp.Select), exp.Per) or any(
            map(_is_correlated, walk_in_scope(projection))
        ):
            _fail(
                dialect,
                "Unsupported query - a window that reads across a dimension the WHERE filters after"
                " another window can't be inside a PER or beside a correlated subquery",
                window,
            )
    lifted = {id(projection): projection for projection, _ in after}
    after_ids = {id(window) for _, window in after}
    for exclusion in exclusions:
        if id(exclusion.find_ancestor(exp.Window)) in after_ids:
            _resolve_exclusion(exclusion, list(grain), dialect)

    inner = exp.Select()
    for arg, value in list(select.args.items()):
        if arg != "with_" and value is not None:
            select.set(arg, None)
            inner.set(arg, value)
    used: set[str] = set()
    kept: list[exp.Expr] = []
    projections: list[exp.Expr] = []
    positions: dict[str, str] = {}
    for position, projection in enumerate(inner.expressions, 1):
        if id(projection) in lifted:
            projections.append(projection)
            continue
        alias = projection.alias
        name = internal_alias(used, alias)
        if name != alias:
            projection.set("alias", exp.to_identifier(name))
        kept.append(projection)
        positions[str(position)] = str(len(kept))
        projections.append(exp.alias_(exp.column(name, table="windowed"), alias))
    inner.set("expressions", kept)
    # A GROUP BY position names a projection, e.g. a constant's, which is elsewhere now.
    for key in grain:
        if key.is_int:
            key.set("this", positions.get(key.name, key.name))

    # A key is read from its own projection. Another projection isn't reused: a caller can hide
    # one, e.g. a permission's HAVING, which may equal an aggregate of the query's.
    names = {p.this: p.alias for p in reversed(kept) if p.this in keys}

    def from_inner(node: exp.Expr, preferred: str) -> None:
        """Reads node from the inner select, which projects it when it doesn't yet."""
        projected = node in names
        if not projected:
            names[node] = internal_alias(used, preferred)
        node.replace(exp.column(names[node], table="windowed"))
        if not projected:
            inner.select(exp.alias_(node, names[node], copy=False), copy=False)

    def inside(node: exp.Expr) -> bool:
        """Whether the inner select computes node for a projection left around it."""
        return id(node) not in after_ids and (
            isinstance(node, exp.Window) or node in keys or is_aggregate(node)
        )

    for projection in lifted.values():
        for node in list(walk_in_scope(projection, prune=inside)):
            if not inside(node):
                continue
            if node in keys:
                from_inner(node, "_dim")
            else:
                from_inner(node, "_window" if isinstance(node, exp.Window) else "_agg")
    # Built first: a moved condition that is itself a key is replaced as a whole.
    outer_where = exp.Where(this=exp.and_(*moved, copy=False))
    for key in read:
        from_inner(key, "_dim")
    inner.set("where", exp.Where(this=exp.and_(*rest, copy=False)) if rest else None)
    select.set("expressions", projections)
    select.set("from_", exp.From(this=inner.subquery("windowed", copy=False)))
    select.set("where", outer_where)
    return inner


def _span(window: exp.Window, keys: list[exp.Expr]) -> tuple[list[exp.Expr], list[exp.Expr]]:
    """The keys the window reads across, and those of them an EXCLUDING orders by."""
    partition = window.args.get("partition_by") or []
    exclusion = next((p for p in partition if isinstance(p, exp.PartitionByExcluding)), None)
    if exclusion is None:
        return [key for key in keys if key not in partition], []
    columns, kept = _excluded(exclusion)
    order = window.args.get("order")
    ordered_by = [ordered.this for ordered in order.expressions] if order is not None else []
    spanned = [
        key
        for key in keys
        if key not in kept and any(key == column or _derives(key, column) for column in columns)
    ]
    along = [
        key
        for key in spanned
        if key in ordered_by
        or any(_derives(key, column) and column in ordered_by for column in columns)
    ]
    return spanned, along


def _own_keys(condition: exp.Expr, keys: list[exp.Expr]) -> list[exp.Expr]:
    """The keys the condition reads, or none when it reads another column of its select."""
    read: list[exp.Expr] = []
    for node in walk_in_scope(condition, prune=lambda node: node in keys):
        if node in keys:
            read.append(node)
        elif isinstance(node, exp.Column) or _is_correlated(node):
            return []
    return read


def _is_correlated(node: exp.Expr) -> bool:
    """Whether node is a subquery that reads a column of a select around it."""
    return isinstance(node, exp.UNWRAPPED_QUERIES) and bool(
        traverse_scope(node)[-1].external_columns
    )


def _excluded(exclusion: exp.PartitionByExcluding) -> tuple[list[exp.Expr], list[exp.Expr]]:
    """The listed columns, and the listed keys computed from them, which stay in the partition."""
    items = exclusion.expressions
    kept: list[exp.Expr] = [item for item in items if any(_derives(item, other) for other in items)]
    return [item for item in items if item not in kept], kept


def _order_from_grouped(
    order: exp.Order, groups: list[tuple[exp.Expr, ...]], outer: exp.Select
) -> None:
    """Rewrites ORDER BY keys to outer's, e.g. a fill's on a scan with the fan-out dedup's PERs."""
    outer_group = outer.args.get("group")
    keys = outer_group.expressions if outer_group is not None else []
    # The outer GROUP BY lists the dimensions first, then any GROUPING it adds.
    dimensions = dict(
        zip(dict.fromkeys(dim for group in groups for dim in group), keys, strict=False)
    )
    for ordered in order.expressions:
        key = dimensions.get(ordered.this)
        if key is not None:
            ordered.set("this", key.copy())


def expand_over(
    projections: list[exp.Expr],
    groups: list[tuple[exp.Expr, ...]],
    scan: Scan,
    dialect: DialectType,
) -> tuple[exp.Select, exp.Select] | None:
    """
    Expands the PERs of projections grouped by groups over the rows scan builds, e.g. a
    select's own FROM or a constellation's joined branches. Returns the select collapsing the
    outermost PERs and the scan, or None when there is no PER.
    """
    exclusions, has_per = _find_per(projections)
    return _expand_over(projections, groups, {}, exclusions, has_per, scan, dialect)


def _find_per(projections: list[exp.Expr]) -> tuple[list[exp.PartitionByExcluding], bool]:
    exclusions: list[exp.PartitionByExcluding] = []
    has_per = False
    for projection in projections:
        for node in walk_in_scope(projection):
            if isinstance(node, exp.PartitionByExcluding):
                exclusions.append(node)
            elif isinstance(node, exp.Per):
                has_per = True
    return exclusions, has_per


def _expand_over(
    projections: list[exp.Expr],
    groups: list[tuple[exp.Expr, ...]],
    needs: dict[str, list[tuple[exp.Expr, ...]]],
    exclusions: list[exp.PartitionByExcluding],
    has_per: bool,
    scan: Scan,
    dialect: DialectType,
) -> tuple[exp.Select, exp.Select] | None:
    filled_per = next(
        (
            node.parent
            for projection in projections
            for node in walk_in_scope(projection)
            if isinstance(node, exp.Ordered)
            and isinstance(node.parent, exp.Per)
            and node.args.get("with_fill") is not None
        ),
        None,
    )
    # Before EXCLUDING is resolved, which may exclude the key.
    per_fills = _take_fills(projections, dialect)
    _resolve_partition_by_excluding(exclusions, groups, dialect)
    if not has_per:
        return None
    requested_groups = [tuple(dim.copy() for dim in grouping_set) for grouping_set in groups]
    # A fill only changes the values: a group only filled rows make, which have no rows to
    # count, is dropped. Counted at the filled PER's grain, so the scan has no other grouping
    # set. Without a GROUP BY, there's one group anyway.
    rows_alias = None
    if filled_per is not None and requested_groups != [()]:
        rows_alias = internal_alias({p.alias for p in projections}, "_rows")
        per = exp.Per(
            this=exp.Count(this=exp.Star()),
            expressions=[key.copy() for key in filled_per.expressions],
        )
        projections = [*projections, exp.alias_(exp.Max(this=per), rows_alias)]
    outer, rows = _expand_level(projections, requested_groups, needs, scan, dialect)
    if per_fills:
        _order_fills(rows, per_fills)
    if rows_alias is not None:
        count = outer.expressions.pop()
        outer.having(count.this.is_(exp.null()).not_(), copy=False)
    return outer, rows


def _take_fills(projections: list[exp.Expr], dialect: DialectType) -> list[exp.Ordered]:
    """Removes the PER keys' WITH FILL, e.g. in SUM(x) PER (ds WITH FILL), and returns them."""
    taken: list[exp.Ordered] = []
    for projection in projections:
        fills = [
            node
            for node in walk_in_scope(projection)
            if isinstance(node, exp.Ordered)
            and isinstance(node.parent, exp.Per)
            and node.args.get("with_fill") is not None
        ]
        for fill in fills:
            same_key = next((other for other in taken if other.this == fill.this), None)
            # The query fills each key once, so a second fill with other bounds would be ignored.
            if same_key is not None and same_key.args["with_fill"] != fill.args["with_fill"]:
                _fail(
                    dialect,
                    "Unsupported query - PER fills of one key need the same FROM and TO",
                    fill,
                )
            fill.replace(fill.this.copy())
            if same_key is None:
                taken.append(fill)
    return taken


def _order_fills(rows: exp.Select, per_fills: list[exp.Ordered]) -> None:
    """
    Orders the PER's rows by their other keys, then the fill, so expand_fill fills each
    combination of the other keys: SUM(x) PER (ds WITH FILL) by g reads rows of (g, ds)
    ORDER BY g, ds WITH FILL.
    """
    group = rows.args.get("group")
    sets = normalize_group(group) if group is not None else [()]
    filled = [fill.this for fill in per_fills]
    others = [key for key in dict.fromkeys(k for s in sets for k in s) if key not in filled]
    rows.set(
        "order",
        exp.Order(
            expressions=[
                *(exp.Ordered(this=key.copy(), nulls_first=False) for key in others),
                *per_fills,
            ]
        ),
    )


def _resolve_partition_by_excluding(
    exclusions: list[exp.PartitionByExcluding],
    requested_groups: list[tuple[exp.Expr, ...]],
    dialect: DialectType,
) -> None:
    if not exclusions:
        return
    if len(requested_groups) != 1:
        _fail(
            dialect,
            "Unsupported query - window calculations containing PARTITION BY EXCLUDING cannot be grouped by GROUPING SETS",
            exclusions[0].find_ancestor(exp.Window),
        )

    group = requested_groups[0]
    for exclusion in exclusions:
        # A window inside a PER runs over the PER's grain: the group plus the PER columns.
        pers: list[exp.Per] = []
        per = exclusion.find_ancestor(exp.Per)
        while per:
            pers.append(per)
            per = per.find_ancestor(exp.Per)
        grain = list(
            dict.fromkeys(
                (*group, *(column for per in reversed(pers) for column in per.expressions))
            )
        )
        _resolve_exclusion(exclusion, grain, dialect)


def _resolve_exclusion(
    exclusion: exp.PartitionByExcluding, grain: list[exp.Expr], dialect: DialectType
) -> None:
    """
    Partitions by the grain without each excluded column and the keys derived from it, e.g.
    DATE_TRUNC('month', ordered_at) for ordered_at. A listed key derived from another listed
    column stays in the partition, so EXCLUDING ordered_at, DATE_TRUNC('month', ordered_at)
    restarts every month. When the grain has a derived key but not the column, the window's
    ORDER BY column reads that key, so a month-grain window orders by month. An excluded column
    the grain lacks, with no key derived from it, is skipped unless the window orders by it, or
    unless it reads no column.
    """
    window = exclusion.find_ancestor(exp.Window)
    assert window is not None
    # The grain has a STRUCT's fields, not the STRUCT, see expand_structs.
    exclusion.set("expressions", expand_items(exclusion.expressions))
    items = exclusion.expressions
    columns, kept = _excluded(exclusion)
    missing = (
        "Unsupported query - GROUP BY must include all dimensions in PARTITION BY EXCLUDING clauses"
    )
    removed: list[exp.Expr] = []
    # The ORDER BY columns the grain only has a derived key of, and that key.
    order_keys: dict[exp.Expr, exp.Expr] = {}
    order = window.args.get("order")
    for column in columns:
        derived = [key for key in grain if _derives(key, column)]
        ordered_by = order is not None and any(
            ordered.this == column for ordered in order.expressions
        )
        if column not in grain and not derived:
            # A column the grain lacks has nothing to remove, unless the window orders by it. An
            # item that reads no column, e.g. a relationship, which expands to NULL, isn't one.
            if ordered_by or column.find(exp.Column) is None:
                _fail(dialect, missing, window)
            continue
        removed.extend((column, *derived))
        if column in grain or not ordered_by:
            continue
        if len(derived) > 1:
            _fail(
                dialect,
                "Unsupported query - GROUP BY must include the PARTITION BY EXCLUDING dimension a window orders by, or a single expression of it",
                window,
            )
        order_keys[column] = derived[0]
    for key in kept:
        # The key reads its column, so the grain must have one of them.
        if key not in grain and not any(
            _derives(key, column) for column in items if column in grain
        ):
            _fail(dialect, missing, window)

    partition = [key for key in grain if key not in removed or key in kept]
    partition.extend(key for key in kept if key not in partition)
    exclusion.replace([key.copy() for key in partition])
    for ordered in order.expressions if order is not None else []:
        if ordered.this in order_keys:
            ordered.set("this", order_keys[ordered.this].copy())


def _derives(key: exp.Expr, column: exp.Expr) -> bool:
    """Whether key is a function of column alone, e.g. DATE_TRUNC('month', ordered_at)."""
    if key == column or not any(node == column for node in key.walk()):
        return False
    rest = key.transform(lambda node: exp.null() if node == column else node)
    return rest.find(exp.Column) is None


def _is_unit(node: exp.Expr) -> bool:
    """
    Whether the scan computes node and the levels above read it: an aggregate, a PER, or a
    GROUPING, which only the select grouping by its expression can evaluate.
    """
    match node:
        case exp.Per() | exp.Grouping():
            return True
        case exp.Filter(this=exp.AggFunc() as aggregate):
            return not isinstance(node.parent, exp.Window) and per_argument(aggregate) is None
        case exp.AggFunc():
            return (
                not is_window_function(node)
                and not isinstance(node.parent, exp.Filter)
                and per_argument(node) is None
            )
    return False


def _restrict(
    aggregate: exp.Expr,
    groups: list[tuple[exp.Expr, ...]],
    group_id_alias: str | None,
    set_ids: dict[tuple[exp.Expr, ...], int],
) -> None:
    """
    Restricts the aggregate to the rows of groups: aggregate FILTER (WHERE grouped._group_id IN
    (ids)). A filter, unlike a CASE argument, also keeps the other rows out of ARRAY_AGG.
    """
    test = _group_test(group_id_alias, [set_ids[group] for group in groups])
    if test is None:
        return
    if isinstance(aggregate.parent, exp.Filter):
        where = aggregate.parent.args["expression"]
        where.set("this", exp.and_(where.this, test, copy=False))
    else:
        filtered = exp.Filter(expression=exp.Where(this=test))
        aggregate.replace(filtered)
        filtered.set("this", aggregate)


def _group_test(group_id_alias: str | None, ids: list[int]) -> exp.Expr | None:
    """grouped._group_id IN (ids), or None when every row is of one grouping set."""
    if group_id_alias is None:
        return None
    unique_ids = sorted(set(ids))
    group_id = exp.column(group_id_alias, table="grouped")
    if len(unique_ids) == 1:
        return group_id.eq(unique_ids[0])
    return group_id.isin(*unique_ids, copy=False)


def _set_target(
    targets: dict[frozenset[exp.Expr], frozenset[exp.Expr]],
    grouping_set: tuple[exp.Expr, ...],
    target: tuple[exp.Expr, ...],
    unit: exp.Expr,
    dialect: DialectType,
) -> None:
    """Records the group grouping_set's rows collapse into. A row can only be in one."""
    if targets.setdefault(frozenset(grouping_set), frozenset(target)) != frozenset(target):
        _fail(
            dialect,
            "Unsupported query - a PER cannot add a column another grouping set already groups by",
            unit,
        )


def _masked(node: exp.Expr, masks: dict[str, tuple[exp.Expr, exp.Expr | None]]) -> exp.Expr:
    """
    Reads a grouped dimension or GROUPING as its target group does: the replacement on the
    rows of the sets that add it, e.g. CASE WHEN grouped._group_id = 1 THEN NULL ELSE grouped.c END.
    """
    if not isinstance(node, exp.Column) or node.table != "grouped" or node.name not in masks:
        return node
    replacement, test = masks[node.name]
    if test is None:
        return replacement.copy()
    return exp.case().when(test.copy(), replacement.copy()).else_(node.copy())


def _from_grouped(node: exp.Expr, aliases: dict[exp.Expr, str]) -> exp.Expr:
    if node in aliases:
        return exp.column(aliases[node], table="grouped")
    return node


def _expand_level(
    projections: list[exp.Expr],
    requested_groups: list[tuple[exp.Expr, ...]],
    needs: dict[str, list[tuple[exp.Expr, ...]]],
    scan: Scan,
    dialect: DialectType,
) -> tuple[exp.Select, exp.Select]:
    """The select collapsing this level's PERs over the level below, and the scan at the bottom."""
    units_by_projection = [
        [node for node in walk_in_scope(projection, prune=_is_unit) if _is_unit(node)]
        for projection in projections
    ]
    if not any(isinstance(unit, exp.Per) for units in units_by_projection for unit in units):
        rows = scan(projections, requested_groups, needs)
        return rows, rows
    grouped_dims = list(dict.fromkeys(dim for group in requested_groups for dim in group))
    # A projection reading the scan's values without an aggregate, e.g. a constellation metric
    # moved out of a PER beside another PER, is computed by the scan too.
    for index, (projection, units) in enumerate(zip(projections, units_by_projection, strict=True)):
        if not units and any(
            isinstance(node, exp.Column) and node not in grouped_dims
            for node in walk_in_scope(projection.this, prune=lambda node: node in grouped_dims)
        ):
            units_by_projection[index] = [projection.this]

    # The group each grouping set's rows collapse into: its own, or for a PER's set the group
    # the PER is read at. The outer select drops the dimensions a set adds to its group.
    targets: dict[frozenset[exp.Expr], frozenset[exp.Expr]] = {}
    sets_by_per: dict[int, list[tuple[exp.Expr, ...]]] = {}
    references_by_per: dict[int, list[exp.Expr]] = {}
    collapses: dict[int, tuple[exp.AggFunc, list[tuple[exp.Expr, ...]]]] = {}
    for projection, units in zip(projections, units_by_projection, strict=True):
        for unit in units:
            if isinstance(unit, exp.Grouping):
                # The scan evaluates it, so the engine can't check its argument any more.
                if any(expression not in grouped_dims for expression in unit.expressions):
                    _fail(dialect, "Unsupported query - GROUPING takes a GROUP BY expression", unit)
                continue
            if not isinstance(unit, exp.Per):
                continue
            collapse = unit.parent
            if isinstance(collapse, exp.Distinct):
                collapse = collapse.parent
            if not isinstance(collapse, exp.AggFunc) or is_window_function(collapse):
                _fail(
                    dialect,
                    "Unsupported query - PER must be the argument of an aggregate without OVER",
                    unit,
                )
            groups = needs.get(projection.alias, requested_groups)
            # A PER column in every group the projection is read at adds no grain.
            common = frozenset.intersection(*(frozenset(group) for group in groups))
            # The collapse, or its FILTER, may read the PER columns, e.g. ARG_MAX(c, AGG(x) PER (c)).
            # The scan projects the ones the PER adds, which the outer select drops as dimensions.
            scope = collapse.parent if isinstance(collapse.parent, exp.Filter) else collapse
            # A PER expression is read whole, e.g. `ts + INTERVAL '1' DAY` in
            # ARG_MAX(AGG(x) PER (ts + INTERVAL '1' DAY), ts + INTERVAL '1' DAY), not by its columns.
            references = [
                node
                for node in walk_in_scope(scope, prune=_reads_whole(unit.expressions))
                if (isinstance(node, exp.Column) or node in unit.expressions)
                and (node not in grouped_dims or (node in unit.expressions and node not in common))
            ]
            for column in references:
                if column not in unit.expressions:
                    _fail(
                        dialect,
                        "Unsupported query - the aggregate around a PER can only read the PER columns",
                        column,
                    )
            references_by_per[id(unit)] = references
            # An aggregate calculation reads as NULL here, a literal is a constant: no grain.
            if not all(column.find(exp.Column) for column in unit.expressions):
                _fail(dialect, "Unsupported query - PER needs a column", unit)
            sets = []
            for group in groups:
                columns = [column for column in unit.expressions if column not in group]
                grouping_set = tuple(dim.copy() for dim in dict.fromkeys((*group, *columns)))
                _set_target(targets, grouping_set, group, unit, dialect)
                sets.append(grouping_set)
            sets_by_per[id(unit)] = sets
            collapses[id(collapse)] = (collapse, sets)
        for unit in units:
            if not isinstance(unit, (exp.Per, exp.Grouping)):
                for group in needs.get(projection.alias, requested_groups):
                    _set_target(targets, group, group, unit, dialect)

    # A plain aggregate needs the groups its projection is read at, a PER its sets.
    inner_groups = list(
        dict.fromkeys(
            group
            for projection, units in zip(projections, units_by_projection, strict=True)
            for unit in units
            if not isinstance(unit, exp.Grouping)
            for group in (
                sets_by_per[id(unit)]
                if isinstance(unit, exp.Per)
                else needs.get(projection.alias, requested_groups)
            )
        )
    )
    inner_dims = tuple(dict.fromkeys(dim for group in inner_groups for dim in group))

    # The grouping id takes a bit per dimension the grouping sets differ in. A single
    # grouping set needs none: every row is its.
    id_dims = [dim for dim in inner_dims if any(dim not in group for group in inner_groups)]
    weights = dict(zip(id_dims, grouping_weights(len(id_dims)), strict=True))
    set_ids = {
        group: sum(weight for dim, weight in weights.items() if dim not in group)
        for group in inner_groups
    }
    # A set's rows collapse into its target group, so the outer select reads the dimensions the
    # set adds as NULL and their GROUPING as 1. E.g. beside SUM(x) at (c), AVG(SUM(x) PER (c))
    # read at (g) collapses the rows at (g, c) into the group (g).
    added_ids: dict[exp.Expr, list[int]] = {}
    for group in inner_groups:
        target = targets[frozenset(group)]
        for dim in group:
            if dim in grouped_dims and dim not in target:
                added_ids.setdefault(dim, []).append(set_ids[group])

    used_aliases = {projection.alias for projection in projections}
    group_id_alias = internal_alias(used_aliases, "_group_id") if id_dims else None

    inner_projections, dimension_aliases = _dimension_projections(
        projections, grouped_dims, used_aliases
    )
    inner_aliases = set(dimension_aliases.values())
    slots: dict[exp.Expr, str] = {}
    inner_needs: dict[str, list[tuple[exp.Expr, ...]]] = {}
    for projection, units in zip(projections, units_by_projection, strict=True):
        # A projection's only unit takes its name.
        own_alias = (
            projection.alias if len(units) == 1 and projection.alias not in inner_aliases else None
        )
        for unit in units:
            if isinstance(unit, exp.Per):
                moved = unit.this
                groups = sets_by_per[id(unit)]
                # The scan projects the PER columns the collapse reads.
                for column in references_by_per[id(unit)]:
                    column_alias = internal_alias(
                        used_aliases, f"_per_column_{len(inner_projections)}"
                    )
                    inner_projections.append(exp.alias_(column, column_alias))
                    inner_needs[column_alias] = groups
                    column.replace(exp.column(column_alias, table="grouped"))
                # A window inside the PER runs over its grain's rows, so its partition takes
                # the grouping id, which keeps the other grouping sets' rows out of it.
                if id_dims:
                    for window in walk_in_scope(
                        moved, prune=lambda node: isinstance(node, exp.Per)
                    ):
                        if isinstance(window, exp.Window):
                            window.append("partition_by", grouping_id_expression(id_dims))
            else:
                moved = unit
                groups = needs.get(projection.alias, requested_groups)
            # Equal expressions share a slot, e.g. AGG(x) beside AVG(AGG(x) PER (c)).
            alias = slots.get(moved)
            if alias is None:
                kind = "_grouping" if isinstance(unit, exp.Grouping) else "_metric"
                alias = slots[moved] = own_alias or internal_alias(
                    used_aliases, f"{kind}_{len(inner_projections) + len(slots)}"
                )
                inner_aliases.add(alias)
            inner_needs[alias] = list(dict.fromkeys((*inner_needs.get(alias, []), *groups)))
            value = exp.column(alias, table="grouped")
            # A PER's values and a GROUPING are read as they are, an aggregate's one row by MAX.
            if isinstance(unit, (exp.Per, exp.Grouping)):
                unit.replace(value)
            else:
                _restrict(
                    unit.replace(exp.func("MAX", value, copy=False)),
                    groups,
                    group_id_alias,
                    set_ids,
                )
    for collapse, groups in collapses.values():
        _restrict(collapse, groups, group_id_alias, set_ids)
    # The grouping sets differ in some dimensions, so the outer select groups by GROUPING of
    # them too, or a subtotal row and a NULL value would merge.
    for dim in grouped_dims:
        grouping = exp.Grouping(expressions=[dim.copy()])
        if grouping not in slots and any(dim not in group for group in requested_groups):
            slots[grouping] = internal_alias(
                used_aliases, f"_grouping_{len(inner_projections) + len(slots)}"
            )
    inner_projections.extend(exp.alias_(moved, alias, copy=False) for moved, alias in slots.items())
    if group_id_alias is not None:
        inner_projections.append(
            exp.alias_(grouping_id_expression(id_dims), group_id_alias, copy=False)
        )

    inner, rows = _expand_level(inner_projections, inner_groups, inner_needs, scan, dialect)

    masks: dict[str, tuple[exp.Expr, exp.Expr | None]] = {}
    for dim, ids in added_ids.items():
        test = _group_test(group_id_alias, ids)
        masks[dimension_aliases[dim]] = (exp.null(), test)
        masks[slots[exp.Grouping(expressions=[dim.copy()])]] = (exp.Literal.number(1), test)

    outer_projections = [
        exp.alias_(
            projection.this.transform(_from_grouped, dimension_aliases, copy=False).transform(
                _masked, masks, copy=False
            ),
            projection.alias,
            copy=False,
        )
        for projection in projections
    ]
    outer = exp.select(*outer_projections, copy=False).from_(
        inner.subquery(alias="grouped", copy=False), copy=False
    )
    outer_group = [
        *(exp.column(dimension_aliases[dim], table="grouped") for dim in grouped_dims),
        *(
            exp.column(alias, table="grouped")
            for moved, alias in slots.items()
            if isinstance(moved, exp.Grouping)
        ),
    ]
    if outer_group:
        outer.group_by(*(_masked(key, masks) for key in outer_group), copy=False)
    return outer, rows


def _reads_whole(per_expressions: list[exp.Expr]) -> Callable[[exp.Expr], bool]:
    """Prunes a walk at a PER, and at a PER's expression, which is read whole."""

    def prune(node: exp.Expr) -> bool:
        return isinstance(node, exp.Per) or node in per_expressions

    return prune


def _dimension_projections(
    projections: list[exp.Expr], dimensions: list[exp.Expr], used_aliases: set[str]
) -> tuple[list[exp.Expr], dict[exp.Expr, str]]:
    named: dict[exp.Expr, exp.Expr] = {}
    for projection in projections:
        if projection.this in dimensions:
            named.setdefault(projection.this, projection)

    inner_projections: list[exp.Expr] = []
    aliases: dict[exp.Expr, str] = {}

    for index, dimension in enumerate(dimensions):
        dimension_projection = named.get(dimension)
        if not dimension_projection or dimension_projection.alias in aliases.values():
            alias = internal_alias(used_aliases, f"_group_dimension_{index}")
            inner_projections.append(exp.alias_(dimension, alias))
        else:
            alias = dimension_projection.alias
            inner_projections.append(dimension_projection.copy())
        aliases[dimension] = alias

    return inner_projections, aliases
