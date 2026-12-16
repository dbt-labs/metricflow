from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator
from typing import cast

from sqlglot import exp
from sqlglot.dialects.dialect import DialectType
from sqlglot.optimizer.scope import Scope, find_all_in_scope, traverse_scope

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.utils.sql import (
    column_references,
    conjuncts,
    internal_alias,
    is_aggregate,
    is_shadowed,
    path_names,
    reference_path,
)


def nest_joined_sources(
    expression: exp.Expr, cluster: Cluster, dialect: DialectType = None
) -> exp.Expr:
    """
    Moves each joined dataset or constellation the other rules can't expand into its own
    subquery, so they expand it like a FROM:

        FROM (...) AS a JOIN products AS p
        =>
        FROM (...) AS a JOIN (SELECT p.product_name FROM products AS p) AS p

    The outer query can't use AGG on it, and can't aggregate at all when it joins a
    constellation: only the source's own query counts its rows correctly.
    """
    for scope in traverse_scope(expression):
        select = scope.expression
        if not isinstance(select, exp.Select):
            continue
        _lead_with_constellation(select, scope, cluster)
        nested = [
            (table, kind)
            for table, direct in _joined_tables(select)
            if (kind := _nested_kind(table, direct, select, scope, cluster)) is not None
        ]
        if not nested:
            continue
        if any(kind == "constellation" for _, kind in nested):
            _reject_aggregates(select, nested, dialect)
        reads: dict[str, list[exp.Column | exp.Dot]] = defaultdict(list)
        for read in column_references(select):
            # A star has no path, e.g. `s.product.*`.
            head = (reference_path(read) or path_names(read))[0].name
            if not is_shadowed(read, head, select):
                reads[head].append(read)
        for table, kind in nested:
            _nest(table, kind, reads[table.alias_or_name], dialect)
    return expression


def _lead_with_constellation(select: exp.Select, scope: Scope, cluster: Cluster) -> None:
    """
    Moves the joined constellation whose metrics the query aggregates first in FROM, where its
    own query counts its rows, when every join up to it is an inner one: those join the same
    rows in any order.

        FROM calendar AS c JOIN sales AS s ON s.day = c.day
        =>
        FROM sales AS s JOIN calendar AS c ON s.day = c.day
    """
    from_ = select.args.get("from_")
    joins = cast(list[exp.Join], select.args.get("joins") or [])
    if from_ is None or not joins:
        return
    root = from_.this
    aggregated: set[str] = set()
    for read in column_references(select):
        head = (reference_path(read) or path_names(read))[0].name
        if isinstance(read.find_ancestor(exp.Agg, exp.Select), exp.Agg) and not is_shadowed(
            read, head, select
        ):
            aggregated.add(head)
    found = [
        index
        for index, join in enumerate(joins)
        if isinstance(table := join.this, exp.Table)
        and table.alias_or_name in aggregated
        and table.name not in scope.cte_sources
        and cluster.get_constellation(table) is not None
    ]
    # Only one constellation's query can count its rows.
    if len(found) != 1:
        return
    index = found[0]
    before, lead = joins[:index], joins[index]
    if any(
        join.side
        or join.kind not in ("", "INNER", "CROSS")
        or join.method
        or join.args.get("using")
        for join in (*before, lead)
    ):
        return

    # An ON can only read the sources before it, so each term of the constellation's goes to the
    # join of the last source it reads, in the new order.
    position = {root.alias_or_name: 0}
    position.update({join.alias_or_name: n for n, join in enumerate(before, start=1)})
    terms: dict[int, list[exp.Expr]] = defaultdict(list)
    on = lead.args.get("on")
    for term in conjuncts(on) if on is not None else []:
        last = max((position.get(name, 0) for name in exp.column_table_names(term)), default=0)
        terms[last].append(term)
    constellation = lead.this
    from_.set("this", constellation)
    lead.set("this", root)
    for n, join in enumerate((lead, *before)):
        kept = None if join is lead else join.args.get("on")
        if kept is not None or terms[n]:
            join.set("on", exp.and_(kept, *terms[n], copy=False))
            if join.kind == "CROSS":
                join.set("kind", None)
        else:
            # A comma binds after the joins that follow it, whose ON can read the constellation.
            join.set("on", None)
            join.set("kind", "CROSS")
    select.set("joins", [lead, *before, *joins[index + 1 :]])


def _reference(path: tuple[exp.Identifier, ...]) -> exp.Column | exp.Dot:
    """`p, product, name` -> `p.product.name`, as qualify writes a path."""
    node: exp.Column | exp.Dot = exp.column(path[1].copy(), table=path[0].copy())
    for name in path[2:]:
        node = exp.Dot(this=node, expression=name.copy())
    return node


def _joined_tables(select: exp.Select) -> Iterator[tuple[exp.Table, bool]]:
    """
    The tables `select` joins, each with whether it's a join of the select's own, e.g. not `c` in
    `JOIN (c JOIN ad ON ...)`. A parenthesized FROM's tables count as joined.
    """
    from_ = select.args.get("from_")
    if from_ is not None and _is_join_group(from_.this):
        yield from _grouped_tables(from_.this)
    for join in select.args.get("joins") or []:
        if isinstance(join.this, exp.Table):
            yield join.this, True
            for inner in join.this.args.get("joins") or []:
                yield from _grouped_tables(inner.this)
        elif _is_join_group(join.this):
            yield from _grouped_tables(join.this)


def _is_join_group(source: exp.Expr) -> bool:
    """Whether `source` is a parenthesized join, e.g. `(c JOIN ad ON ...)`, not a derived table."""
    return isinstance(source, exp.Subquery) and not isinstance(source.this, exp.Query)


def _grouped_tables(source: exp.Expr) -> Iterator[tuple[exp.Table, bool]]:
    if _is_join_group(source):
        yield from _grouped_tables(source.this)
    elif isinstance(source, exp.Table):
        yield source, False
    for join in source.args.get("joins") or []:
        yield from _grouped_tables(join.this)


def _nested_kind(
    table: exp.Table, direct: bool, select: exp.Select, scope: Scope, cluster: Cluster
) -> str | None:
    if table.name in scope.cte_sources:
        return None
    if cluster.get_constellation(table) is not None:
        return "constellation"
    if cluster.get_dataset(table) is None:
        return None
    from_ = select.args.get("from_")
    root = from_.this if from_ is not None else None
    # A constellation's branches make the join as queries of its facts' datasets.
    expands_joins = (
        direct
        and isinstance(root, exp.Table)
        and root.name not in scope.cte_sources
        and (cluster.get_dataset(root) is not None or cluster.get_constellation(root) is not None)
    )
    return None if expands_joins else "dataset"


def _reject_aggregates(
    select: exp.Select, nested: list[tuple[exp.Table, str]], dialect: DialectType
) -> None:
    """A constellation's rows are its facts', which only its own query's AGG(metric) counts."""
    for node in find_all_in_scope(select, exp.AggFunc):
        if is_aggregate(node) and not isinstance(node, exp.Agg):
            name = next(_sql(t, dialect) for t, kind in nested if kind == "constellation")
            raise ValueError(
                f"Unsupported query - an aggregate of a query joining the constellation {name}: "
                f"aggregate it in a subquery, e.g. JOIN (SELECT <role>, AGG(<metric>) FROM "
                f"{name} GROUP BY 1): {node.sql(dialect=dialect)}"
            )


def _nest(
    table: exp.Table,
    kind: str,
    reads: list[exp.Column | exp.Dot],
    dialect: DialectType,
) -> None:
    alias = table.args["alias"].this
    source = f"{_sql(table, dialect)}, a joined {kind}"
    names: dict[tuple[str, ...], exp.Identifier] = {}
    for read in reads:
        _check_read(read, source, dialect)
    paths = [(read, path) for read in reads if (path := reference_path(read)) is not None]
    taken = {path[-1].name for _, path in paths if len(path) == 2}
    projections: list[exp.Expr] = []
    for read, path in paths:
        key = tuple(part.name for part in path)
        if key not in names:
            name = path[-1].copy()
            # A path's last name may be a field's too, e.g. `p.product.product_key`.
            if len(path) > 2:
                name.set("this", internal_alias(taken, name.name))
            names[key] = name
            projections.append(exp.alias_(_reference(path), name, copy=False))
        read.replace(exp.column(names[key].copy(), table=alias.copy()))
    if not projections:
        # e.g. `JOIN products AS p ON TRUE`
        projections.append(exp.alias_(exp.true(), "_", quoted=True))

    own = table.copy()
    own.set("joins", None)
    query = exp.select(*projections, copy=False).from_(own, copy=False)
    nested = query.subquery(alias.copy(), copy=False)
    # A parenthesized join's tables keep their joins, e.g. `(c JOIN ad ON ...)`.
    nested.set("joins", table.args.get("joins"))
    table.replace(nested)


def _check_read(read: exp.Column | exp.Dot, source: str, dialect: DialectType) -> None:
    written = read.sql(dialect=dialect)
    if isinstance(read, exp.Column) and read.is_star:
        raise ValueError(f"Unsupported query - * of {source}: name its fields: {written}")
    agg = read.find_ancestor(exp.Agg, exp.Select)
    if isinstance(agg, exp.Agg):
        raise ValueError(
            f"Unsupported query - AGG of {source}: put it first in FROM, or aggregate it in a "
            f"subquery: {agg.sql(dialect=dialect)}"
        )
    # An array's elements are read in the FROM's own query, e.g. a to-many relationship's rows.
    if isinstance(read.parent, exp.Unnest):
        raise ValueError(
            f"Unsupported query - UNNEST of {source}: put it first in FROM, or unnest it in a "
            f"subquery: {read.parent.sql(dialect=dialect)}"
        )


def _sql(table: exp.Table, dialect: DialectType) -> str:
    alias = cast(exp.Identifier, table.args["alias"].this)
    return alias.sql(dialect=dialect)
