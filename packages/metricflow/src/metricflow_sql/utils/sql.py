"""
Generic sqlglot utilities
"""

from __future__ import annotations

import itertools
import logging
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import cast, overload

from sqlglot import exp, parse_one
from sqlglot.dialects.dialect import Dialect, DialectType, NormalizationStrategy
from sqlglot.helper import ensure_list, find_new_name
from sqlglot.optimizer.helpers import projection_has_aggregate
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.scope import Scope, build_scope, find_in_scope, traverse_scope
from sqlglot.optimizer.simplify import simplify_parens

from metricflow_sql.utils.normalize import canonical

logger = logging.getLogger(__name__)

# Constant UNKNOWN datatype.
# sqlglot expressions are mutable, so great care should be taken to ensure
# this is copied into expression trees when necessary!
UNKNOWN = exp.DType.UNKNOWN.into_expr()


# Reference datatypes stored before `REF(name)` are spelled `TABLE('name')`, or earlier
# `entity('name')`: bundles and registry rows hold them for good, e.g. `TABLE('item')` -> `item`.
_LEGACY_REF_DATATYPE = re.compile(r"^(?:table|entity)\('(?P<target>[^']+)'\)$", re.IGNORECASE)


@dataclass(frozen=True)
class NodeRule:
    """
    `apply` runs on nodes of exactly these types. It returns a replacement, the node itself to
    keep it, or raises to fail the query. With `dialects`, it runs only for those output dialects.
    """

    nodes: tuple[type[exp.Expr], ...]
    apply: Callable[[exp.Expr], exp.Expr]
    dialects: tuple[type[Dialect], ...] | None = None


def apply_node_rules(
    expression: exp.Expr, rules: Iterable[NodeRule], output_dialect: DialectType = None
) -> exp.Expr:
    """Applies `rules` in one walk. The first replacement wins, and isn't walked again."""
    dialect = Dialect.get_or_raise(output_dialect)
    by_node: dict[type[exp.Expr], list[Callable[[exp.Expr], exp.Expr]]] = {}
    for rule in rules:
        if rule.dialects is not None and not isinstance(dialect, rule.dialects):
            continue
        for node in rule.nodes:
            by_node.setdefault(node, []).append(rule.apply)
    if not by_node:
        return expression

    def visit(node: exp.Expr) -> exp.Expr:
        for apply in by_node.get(type(node), ()):
            replacement = apply(node)
            if replacement is not node:
                return replacement
        return node

    return expression.transform(visit, copy=False)


class NodeRules:
    """A compiler rule that applies `rules`."""

    def __init__(self, *rules: NodeRule) -> None:
        self.rules = rules

    def __call__(self, expression: exp.Expr, output_dialect: DialectType = None) -> exp.Expr:
        return apply_node_rules(expression, self.rules, output_dialect)


def remove_redundant_parens(expression: exp.Expr, output_dialect: DialectType = None) -> exp.Expr:
    """Removes parentheses that don't change the meaning, e.g. `(a * 2) + 1` => `a * 2 + 1`."""
    for paren in reversed(list(expression.find_all(exp.Paren))):
        simplified = simplify_parens(paren, output_dialect)
        if simplified is not paren:
            paren.replace(simplified)
    return expression


def type_or_unknown(datatype: exp.DataType | None) -> exp.DataType:
    """Return a copy of the datatype, defaulting to UNKNOWN."""
    return (UNKNOWN if datatype is None else datatype).copy()


@overload
def parse_sql_with_source[T: exp.Expr](
    text: str,
    *,
    dialect: str,
    into: type[T],
    normalization_strategy: NormalizationStrategy | None = None,
) -> T: ...


@overload
def parse_sql_with_source(
    text: str, *, dialect: str, normalization_strategy: NormalizationStrategy | None = None
) -> exp.Expr: ...


def parse_sql_with_source(
    text: str,
    *,
    dialect: str,
    into: type[exp.Expr] = exp.Expr,
    normalization_strategy: NormalizationStrategy | None = None,
) -> exp.Expr:
    """Parse persistable SQL definitions, retaining their original text and dialect.

    Used at fragment and database loading boundaries so the resulting ASTs can
    later be serialized using the original SQL and dialect.
    Reference datatypes use SQLGlot's REF(name) syntax for entities and datasets.

    With `normalization_strategy`, the registry's, names are read as it reads them, e.g. a reference
    datatype's. The text and dialect kept are the original, so it can be parsed again with
    another strategy.
    """
    legacy = _LEGACY_REF_DATATYPE.match(text) if into is exp.DataType else None
    # The original text is kept below, so the stored form round-trips unchanged.
    expression = (
        parse_one(text, dialect=dialect, into=into)
        if legacy is None
        else ref_type(exp.to_table(legacy["target"], dialect=dialect))
    )
    if normalization_strategy is not None:
        if into is exp.DataType:
            # Normalize REF targets, including ARRAY<REF(Customer)>, but preserve physical
            # STRUCT field names: those belong to the source data, not the registry.
            for datatype in expression.find_all(exp.DataType):
                if (target := ref_target(datatype)) is not None:
                    canonical(target, dialect, normalization_strategy)
        else:
            expression = canonical(expression, dialect, normalization_strategy)
    expression.meta.update(sql=text, dialect=dialect)
    return expression


# `meta` key for a table the planner's rules must not change, e.g. a passthrough table.
FINAL = "final"

# `meta` key of a table a dataset reads from the warehouse, as opposed to a CTE of its SQL.
WAREHOUSE_TABLE = "warehouse_table"

# `meta` key of an expression a field of a dataset expands to: the field's name, an identifier.
FIELD_NAME = "field_name"

# `meta` key of a join the planner's rules write, of a subquery that matches each row before
# it at most once in each of the query's groups, e.g. the groups of a dataset's rows and the
# values a relationship to a constellation binds. Its aggregates need no fan-out dedup, and it
# reads no outer columns.
TO_ONE = "to_one"


def mark_warehouse_tables(query: exp.Expr, dialect: str | None) -> None:
    """
    Marks the tables `query` reads from the warehouse with `WAREHOUSE_TABLE`. Scopes tell a CTE
    from a table of the same name, once names are normalized, e.g. `WITH Recent AS (...) ... FROM
    recent`. A table function isn't a table.
    """
    normalized = normalize_identifiers(query.copy(), dialect=dialect)
    read = {
        id(source)
        for scope in traverse_scope(normalized)
        for source in scope.sources.values()
        if isinstance(source, exp.Table)
    }
    for table, twin in zip(query.find_all(exp.Table), normalized.find_all(exp.Table), strict=True):
        if id(twin) in read and isinstance(table.this, exp.Identifier):
            table.meta[WAREHOUSE_TABLE] = True


def table_scopes(expression: exp.Expr) -> Iterator[tuple[Scope, exp.Select, exp.Table]]:
    """Each select whose FROM is a table, except a final one, with that table and its scope."""
    for scope in traverse_scope(expression):
        select = scope.expression
        if not isinstance(select, exp.Select):
            continue
        from_ = select.args.get("from_")
        if not isinstance(from_, exp.From):
            continue
        table = from_.this
        if (
            isinstance(table, exp.Table)
            and table.name not in scope.cte_sources
            and not table.meta.get(FINAL)
        ):
            yield scope, select, table


def column_path(*parts: exp.Identifier) -> exp.Expr:
    """`accounts, account_facts, x` -> `accounts.account_facts.x`, reusing the parts."""
    return exp.column(*reversed(parts[:4]), fields=list(parts[4:]) or None, copy=False)


def path_names(path: exp.Column | exp.Dot) -> tuple[exp.Identifier, ...]:
    names: list[exp.Identifier] = []
    for part in path.parts:
        match part:
            case exp.Identifier():
                names.append(part)
    return tuple(names)


def is_shadowed(node: exp.Expr, alias: str, within: exp.Select | None = None) -> bool:
    """
    Returns whether a subquery around `node` has its own source named `alias`, e.g. in
    `x IN (SELECT store_sales.amount FROM (...) AS store_sales)` the inner `store_sales` isn't the
    outer dataset. Subqueries are expanded first, so their columns are left as they are. With
    `within`, only the subqueries inside it count, e.g. to find what a query of `alias` reads.
    """
    select = node.find_ancestor(exp.Select)
    while select is not None and select is not within:
        sources = [select.args.get("from_"), *(select.args.get("joins") or [])]
        if any(source and source.alias_or_name == alias for source in sources):
            return True
        select = select.find_ancestor(exp.Select)
    return False


def reference_path(expr: exp.Expr) -> tuple[exp.Identifier, ...] | None:
    """Return a field/path alias, e.g. customer.address; functions aren't aliases."""
    node = expr.unnest()
    match node:
        case exp.Column() if not node.is_star:
            return path_names(node)
        case exp.Dot(this=left, expression=exp.Identifier() as member):
            if isinstance(left, exp.Identifier):
                return left, member
            if (prefix := reference_path(left)) is not None:
                return (*prefix, member)
    return None


def column_references(expr: exp.Expr) -> Iterator[exp.Column | exp.Dot]:
    """Yield qualified references once per path, retaining nodes for scope checks."""

    def is_reference(node: exp.Expr) -> bool:
        return isinstance(node, exp.Column) or (
            isinstance(node, exp.Dot) and reference_path(node) is not None
        )

    for node in expr.walk(prune=is_reference):
        match node:
            case exp.Column(parts=parts) | exp.Dot(parts=parts) if len(parts) > 1:
                if is_reference(node):
                    yield node


def column_paths(expr: exp.Expr) -> list[tuple[exp.Identifier, ...]]:
    """Extract qualified paths as copied identifiers, preserving their normalization."""
    return [
        tuple(name.copy() for name in path_names(node))
        for node in column_references(expr)
        if not is_shadowed(node, node.parts[0].name)
    ]


def ref_type(target: exp.Table) -> exp.DataType:
    """A named reference to an entity or dataset, retaining a copy of its target."""
    return exp.DType.REF.into_expr(expressions=[target.copy()])


def ref_target(datatype: exp.DataType | None) -> exp.Table | None:
    """The entity or dataset a REF datatype names, else None."""
    match datatype:
        case exp.DataType(this=exp.DType.REF, expressions=[exp.Table() as target]):
            return target
        case _:
            return None


def is_aggregate_expression(expr: exp.Expr) -> bool:
    """
    Returns True if `expr` contains any aggregate functions
    """
    return find_in_scope(expr, exp.AggFunc) is not None


def normalize_group(group: exp.Group) -> list[tuple[exp.Expr, ...]]:
    """
    Expand GROUP BY into ordered grouping sets.

    For example, `a, GROUPING SETS ((b), ())` becomes `(a, b), (a)`.
    """
    result: list[tuple[exp.Expr, ...]] = [()]
    for clause in group.expressions:
        match clause:
            case exp.GroupingSets(expressions=sets):
                choices = [_grouping_set_keys(grouping_set) for grouping_set in sets]
            case exp.Cube(expressions=expressions):
                choices = [
                    combination
                    for count in range(len(expressions) + 1)
                    for combination in itertools.combinations(expressions, count)
                ]
            case exp.Rollup(expressions=expressions):
                choices = [tuple(expressions[:count]) for count in range(len(expressions), -1, -1)]
            case expression:
                choices = [(expression,)]
        result = [prefix + choice for prefix in result for choice in choices]
    return result


def _grouping_set_keys(grouping_set: exp.Expr) -> tuple[exp.Expr, ...]:
    match grouping_set.unnest():
        case exp.Tuple(expressions=expressions):
            return tuple(cast(list[exp.Expr], expressions))
        # unnest also strips a subquery's parentheses, e.g. (SELECT 1) to SELECT 1.
        case exp.Query(parent=exp.Expr() as subquery):
            return (subquery,)
        case expression:
            return (expression,)


def group_of_sets(sets: Sequence[tuple[exp.Expr, ...]]) -> exp.Group | None:
    """
    The GROUP BY of ordered grouping sets, the inverse of normalize_group: a single set gives a
    plain GROUP BY, and a single empty set none.
    """
    if len(sets) == 1:
        return exp.Group(expressions=list(sets[0])) if sets[0] else None
    return exp.Group(
        expressions=[
            exp.GroupingSets(
                expressions=[exp.tuple_(*grouping_set, copy=False) for grouping_set in sets]
            )
        ]
    )


def group_all_keys(select: exp.Select) -> tuple[int, ...]:
    """
    Returns the positions of the projections a bare GROUP BY ALL groups by: those that don't
    aggregate and read a column, directly or from a correlated subquery.

    A constant, e.g. `2 AS c`, isn't a key, and `GROUP BY 2` would group by the second projection.
    """
    scope = build_scope(select)
    assert scope is not None
    columns = {id(column) for column in scope.columns}
    return tuple(
        i
        for i, projection in enumerate(select.expressions)
        if not projection_has_aggregate(projection)
        and find_in_scope(projection, exp.Window) is None
        and any(id(node) in columns for node in projection.walk())
    )


def get_groupings(group: exp.Group) -> frozenset[exp.Expr]:
    """
    Get all groupings from a GROUP BY expression, without listing a CUBE's 2^n grouping sets.
    """
    return frozenset(_group_items(group))


def group_keys(select: exp.Select) -> tuple[exp.Expr, ...]:
    """
    The expressions `select` groups by, in order: a bare GROUP BY ALL's projections, or the keys
    of every GROUP BY item, as grouping_keys gives them.
    """
    group = select.args.get("group")
    if not isinstance(group, exp.Group):
        return ()
    # A bare GROUP BY ALL; with expressions, ALL is just the default quantifier.
    if group.args.get("all") and not group.expressions:
        return tuple(
            cast(exp.Expr, select.expressions[i]).unalias() for i in group_all_keys(select)
        )
    return tuple(
        dict.fromkeys(key for item in _group_items(group) for key in grouping_keys(select, item))
    )


def grouping_keys(select: exp.Select, grouping: exp.Expr) -> tuple[exp.Expr, ...]:
    """
    The keys a GROUP BY item stands for, e.g. `a` and `b` for `(a, b)`. A position, e.g. in
    ROLLUP (1, 2), is its projection: qualify reads one only at the top of a GROUP BY.
    """
    projections = select.expressions
    return tuple(
        cast(exp.Expr, projections[int(key.name) - 1]).unalias()
        if key.is_int and 0 < int(key.name) <= len(projections)
        else key
        for key in _grouping_set_keys(grouping)
    )


def _group_items(group: exp.Group) -> Iterator[exp.Expr]:
    for clause in cast(list[exp.Expr], group.expressions):
        match clause:
            case exp.GroupingSets(expressions=sets):
                for grouping_set in sets:
                    yield from _grouping_set_keys(grouping_set)
            case exp.Cube(expressions=expressions) | exp.Rollup(expressions=expressions):
                yield from cast(list[exp.Expr], expressions)
            case expression:
                yield expression


def grouping_weights(count: int) -> list[int]:
    return [1 << (count - index - 1) for index in range(count)]


def grouping_id_expression(expressions: list[exp.Expr]) -> exp.Expr:
    return grouping_bits([exp.func("GROUPING", expression) for expression in expressions])


def grouping_bits(bits: list[exp.Expr]) -> exp.Expr:
    """
    The number whose binary digits are `bits`, the first the most significant, as GROUPING of
    several expressions is of each one's GROUPING.
    """
    result: exp.Expr | None = None
    weights = grouping_weights(len(bits))
    for bit, weight in zip(bits, weights, strict=True):
        term = bit if weight == 1 else exp.Mul(this=bit, expression=exp.Literal.number(weight))
        result = term if result is None else exp.Add(this=result, expression=term)
    if result is None:
        raise ValueError("GROUPING ID requires at least one expression")
    return result


def typed_null(datatype: exp.DataType | None) -> exp.Expr:
    """
    A NULL of datatype, when it's known and a warehouse can cast a NULL to it: PostgreSQL reads
    two untyped NULLs stacked before a value as text, and the UNION fails, and a function can't
    choose its overload for one.
    """
    if datatype is None or datatype.is_type(exp.DType.UNKNOWN, *exp.DataType.NESTED_TYPES):
        return exp.null()
    return exp.Cast(this=exp.null(), to=datatype.copy())


def is_window_function(node: exp.Expr) -> bool:
    if not isinstance(node, exp.AggFunc):
        return False
    # IGNORE NULLS and RESPECT NULLS sit between a window and its function.
    parent = node.parent
    while isinstance(parent, exp.IgnoreNulls | exp.RespectNulls) and parent.this is node:
        node, parent = parent, parent.parent
    return isinstance(parent, exp.Window) and parent.this is node


_AGGREGATE_WRAPPERS = (exp.Filter, exp.IgnoreNulls, exp.RespectNulls, exp.WithinGroup)


def is_aggregate(node: exp.Expr) -> bool:
    """
    Whether node is an aggregate with what wraps it, e.g. SUM(x) FILTER (WHERE y > 1), and not
    the aggregate inside a wrapper or a window's function.
    """
    aggregate = node
    while isinstance(aggregate, _AGGREGATE_WRAPPERS):
        aggregate = aggregate.this
    if not isinstance(aggregate, exp.AggFunc):
        return False
    parent = node.parent
    return not (isinstance(parent, (*_AGGREGATE_WRAPPERS, exp.Window)) and parent.this is node)


def conjuncts(condition: exp.Expr) -> list[exp.Expr]:
    """The AND-ed parts of the condition, e.g. a, b and c of (a AND b) AND (c)."""
    if isinstance(condition, exp.Paren):
        condition = condition.unnest()
    if not isinstance(condition, exp.And):
        return [condition]
    # flatten doesn't split an AND inside the parentheses it removes.
    return [conjunct for part in condition.flatten() for conjunct in conjuncts(part)]


def per_argument(aggregate: exp.AggFunc) -> exp.Per | None:
    for operand in aggregate.iter_expressions():
        match operand:
            case exp.Per() as per:
                return per
            case exp.Distinct(expressions=[exp.Per() as per]):
                return per
    return None


def in_per(node: exp.Expr) -> bool:
    """
    Whether node reads a PER's grain: it is inside the PER, or an argument of the aggregate
    collapsing it or of that aggregate's FILTER, like c in ARG_MAX(c, SUM(x) PER (c)).
    """
    if node.find_ancestor(exp.Per) is not None:
        return True
    aggregate = node.find_ancestor(exp.AggFunc, exp.Filter)
    if isinstance(aggregate, exp.Filter):
        aggregate = aggregate.this
    return isinstance(aggregate, exp.AggFunc) and per_argument(aggregate) is not None


def internal_alias(used_aliases: set[str], preferred: str) -> str:
    alias = find_new_name(used_aliases, preferred)
    used_aliases.add(alias)
    return alias


def reserve_name(identifier: exp.Identifier, taken: set[str]) -> exp.Identifier:
    """
    `identifier`, or suffixed when `taken` has it, e.g. `id_2`, now in `taken`. `taken` holds
    lowercase names, as some warehouses ignore case even quoted, e.g. BigQuery's columns.
    """
    name = find_new_name(taken, identifier.name.lower())
    taken.add(name)
    if name == identifier.name.lower():
        return identifier
    return exp.to_identifier(
        identifier.name + name[len(identifier.name) :], quoted=identifier.quoted
    )


def pick_aliases_for_subquery(
    expressions: Iterable[exp.Expr],
    select: exp.Select,
    fallback: str | Callable[[exp.Expr], str],
) -> dict[exp.Expr, exp.Identifier]:
    """
    Aliases for `expressions` as they move from `select` into a subquery: the author's names
    where they're free, else `<fallback>_<n>`.
    """
    expressions = list(expressions)
    projected: dict[exp.Expr, list[exp.Identifier]] = {}
    for projection in select.expressions:
        if isinstance(projection, exp.Alias):
            projected.setdefault(projection.this, []).append(projection.args["alias"])
    fields: dict[exp.Expr, dict[str, exp.Identifier]] = {}
    for node in expressions:
        if (field := node.meta.get(FIELD_NAME)) is not None:
            fields.setdefault(node, {})[field.name.lower()] = field

    def authored(node: exp.Expr) -> list[exp.Identifier]:
        aliases, names = projected.get(node, []), list(fields.get(node, {}).values())
        return (aliases if len(aliases) == 1 else []) + (names if len(names) == 1 else [])

    def priority(node: exp.Expr) -> int:
        if isinstance(node, exp.Column):
            return 0
        if len(projected.get(node, [])) == 1:
            return 1
        return 2 if authored(node) else 3

    nodes = list(dict.fromkeys(expressions))
    used = _source_names(select)
    names: dict[exp.Expr, exp.Identifier] = {}
    for node in sorted(nodes, key=priority):
        if isinstance(node, exp.Column):
            names[node] = reserve_name(node.this, used)
            continue
        name = next((name for name in authored(node) if name.name.lower() not in used), None)
        if name is None:
            prefix = fallback if isinstance(fallback, str) else fallback(node)
            name = exp.to_identifier(f"{prefix}_{nodes.index(node)}")
        names[node] = reserve_name(name, used)
    return {node: names[node] for node in nodes}


def _source_names(select: exp.Select) -> set[str]:
    """The lowercase names and aliases of the tables, CTEs and subqueries `select` reads."""
    names: set[str] = set()
    for arg in ("from_", "joins", "laterals"):
        for node in ensure_list(select.args.get(arg)):
            source = node.this if isinstance(node, exp.From | exp.Join) else node
            names.add(source.alias_or_name.lower())
            if isinstance(source, exp.Table):
                names.add(source.name.lower())
    names.discard("")
    return names


def nest_clauses(
    select: exp.Select,
    args: Sequence[str],
    alias: str,
    read: Sequence[exp.Expr],
    names: Mapping[exp.Expr, exp.Identifier],
) -> None:
    """
    Moves the clauses `args` of `select` into a derived table `alias`, its new FROM, which
    computes each expression of `names` under its name. `read`, the select's nodes that equal one
    of them, become the columns that read it, and one that is a projection keeps its name:

        SELECT x, RANK() OVER (ORDER BY SUM(y)) AS r FROM t GROUP BY x
        =>
        SELECT aggregated.x AS x, RANK() OVER (ORDER BY aggregated._agg_1) AS r
        FROM (SELECT x AS x, SUM(y) AS _agg_1 FROM t GROUP BY x) AS aggregated
    """
    for node in read:
        column = exp.column(names[node].copy(), table=alias, copy=False)
        node.replace(column.as_(node.output_name, copy=False) if node.parent is select else column)
    inner = exp.Select(
        expressions=[exp.alias_(node, name.copy(), copy=False) for node, name in names.items()]
    )
    for arg in args:
        moved = select.args.get(arg)
        if moved:
            select.set(arg, None)
            inner.set(arg, moved)
    select.set("from_", exp.From(this=inner.subquery(alias, copy=False)))


_AGGREGATE_ARGS = ("from_", "joins", "laterals", "sample", "prewhere", "where", "group", "having")
_WINDOW_ARGS = (
    "expressions",
    "distinct",
    "qualify",
    "windows",
    "order",
    "sort",
    "cluster",
    "distribute",
)


def nest_aggregation(select: exp.Select, aliases: set[str]) -> bool:
    """Nest grouped reads, adding the derived table name to the statement aliases."""
    dimensions = _dimensions(select)
    if dimensions is None:
        return False
    read = _grouped_reads(select, dimensions)
    if not read or _may_differ(read):
        return False

    names = pick_aliases_for_subquery(
        read, select, lambda node: "_dim" if node in dimensions else "_agg"
    )
    alias = find_new_name(aliases, "aggregated")
    aliases.add(alias)
    nest_clauses(select, _AGGREGATE_ARGS, alias, read, names)
    return True


def nest_inner_windows(select: exp.Select, aliases: set[str]) -> None:
    """
    Computes each window another window reads in a derived table of its own, a level for each
    depth, as warehouses can't nest windows. Runs after nest_aggregation, so the windows read
    the aggregated rows:

        SELECT m, LAG(r / SUM(r) OVER ()) OVER (ORDER BY m) AS p FROM aggregated
        =>
        SELECT windowed.m AS m, LAG(windowed.r / windowed._window_0) OVER (ORDER BY windowed.m) AS p
        FROM (SELECT SUM(r) OVER () AS _window_0, m AS m, r AS r FROM aggregated) AS windowed
    """
    while (inner := _inner_windows(select)) and (read := _windowed_reads(select, inner)):
        names = pick_aliases_for_subquery(read, select, "_window")
        alias = find_new_name(aliases, "windowed")
        aliases.add(alias)
        nest_clauses(select, _WINDOWED_ARGS, alias, read, names)


# What runs before the select's windows, and so moves with the windows it nests.
_WINDOWED_ARGS = ("from_", "joins", "laterals", "sample", "prewhere", "where")


def _in_scope(node: exp.Expr, select: exp.Select) -> bool:
    return node.parent_select is select


def _inner_windows(select: exp.Select) -> list[exp.Window]:
    """The select's windows that another of its windows reads, and that read none themselves."""
    windows = [window for window in select.find_all(exp.Window) if _in_scope(window, select)]
    return [
        window
        for window in windows
        if isinstance(window.find_ancestor(exp.Window, exp.Select), exp.Window)
        and not any(other.find_ancestor(exp.Window) is window for other in windows)
    ]


def _is_window_function(node: exp.Expr) -> bool:
    """Whether `node` is what a window computes, e.g. the SUM of `SUM(x) OVER ()`."""
    while isinstance(node.parent, exp.IgnoreNulls | exp.RespectNulls):
        node = node.parent
    return isinstance(node.parent, exp.Window) and node.arg_key == "this"


def _windowed_reads(select: exp.Select, inner: list[exp.Window]) -> list[exp.Expr]:
    """
    `inner`, and the columns of the select's sources its other clauses read, or none when what
    runs before its windows can't move: a grouping that nest_aggregation left, an aggregate, a
    named window, or a subquery reading the select's sources.
    """
    if any(select.args.get(arg) for arg in ("group", "having", "windows")):
        return []
    sources = {
        source.alias_or_name
        for source in (select.args.get("from_"), *(select.args.get("joins") or []))
        if source
    }
    moved = set(map(id, inner))
    read: list[exp.Expr] = list(inner)

    def collect(node: exp.Expr) -> bool:
        if id(node) in moved:
            return True
        if isinstance(node, exp.AggFunc) and not _is_window_function(node):
            return False
        if isinstance(node, exp.Column) and node.table in sources:
            if not _in_scope(node, select):
                return is_shadowed(node, node.table, select)
            read.append(node)
            return True
        return all(collect(child) for child in node.iter_expressions())

    clauses = [clause for arg in _WINDOW_ARGS for clause in ensure_list(select.args.get(arg))]
    return read if all(map(collect, clauses)) else []


def _grouped_reads(select: exp.Select, dimensions: list[exp.Expr]) -> list[exp.Expr]:
    """
    The GROUP BY keys and aggregates the select's windows and what runs after them read, each as
    it's written, or none when they read another column of the select's sources. A subquery's
    own expression can equal one of them, e.g. an aggregate over the same table.
    """
    sources = {
        source.alias_or_name
        for source in (select.args.get("from_"), *(select.args.get("joins") or []))
        if source
    }
    read: list[exp.Expr] = []

    def own(column: exp.Column) -> bool:
        return column.table in sources and not is_shadowed(column, column.table, select)

    def outer(node: exp.Expr) -> bool:
        columns = list(node.find_all(exp.Column))
        return bool(columns) and all(map(own, columns))

    def collect(node: exp.Expr, nested: bool) -> bool:
        # Warehouses disagree on whether an aggregate written in a subquery over only the select's
        # columns is the select's or the subquery's, e.g. BigQuery's is the subquery's.
        if nested and is_aggregate(node) and outer(node):
            return False
        if (not nested and is_aggregate(node)) or (
            node in dimensions and (not nested or all(map(own, node.find_all(exp.Column))))
        ):
            read.append(node)
            return True
        if isinstance(node, exp.Column) and own(node):
            return False
        return all(
            collect(child, nested or isinstance(node, exp.Query))
            for child in node.iter_expressions()
        )

    clauses = [clause for arg in _WINDOW_ARGS for clause in ensure_list(select.args.get(arg))]
    return read if all(collect(clause, False) for clause in clauses) else []


def _may_differ(read: list[exp.Expr]) -> bool:
    """Whether the derived table, which computes equal reads once, could change a value: a read
    calls a volatile function, or an aggregate over a function sqlglot doesn't know, which may be
    volatile, is read twice."""
    seen: set[exp.Expr] = set()
    for node in read:
        if node.find(*exp.NONDETERMINISTIC_FUNCTIONS) is not None:
            return True
        if is_aggregate(node) and node.find(exp.Anonymous) is not None:
            if node in seen:
                return True
            seen.add(node)
    return False


def _dimensions(select: exp.Select) -> list[exp.Expr] | None:
    group = select.args.get("group")
    if group is None:
        return []
    if group.args.get("all") and not group.expressions:
        keys = [select.expressions[index].unalias() for index in group_all_keys(select)]
    else:
        keys = [key for grouping_set in normalize_group(group) for key in grouping_set]
    if any(key.is_int for key in keys):
        return None
    return [key for key in dict.fromkeys(keys) if key.find(exp.Column) is not None]
