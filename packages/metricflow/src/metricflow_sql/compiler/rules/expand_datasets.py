from __future__ import annotations

import logging
from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from functools import partial
from typing import NoReturn, cast
from uuid import UUID

from sqlglot import Expr, exp
from sqlglot.dialects.dialect import DialectType
from sqlglot.errors import OptimizeError, SchemaError
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.helpers import projection_has_aggregate
from sqlglot.optimizer.optimize_joins import other_table_names
from sqlglot.optimizer.scope import Scope, find_all_in_scope, find_in_scope
from sqlglot.optimizer.simplify import simplify, simplify_parens

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.entity_dataset_adapter import (
    EntityDatasetAdapter,
    qualify_key,
    source_key_bindings,
)
from metricflow_sql.compiler.catalog.passthrough import WarehouseDefaults
from metricflow_sql.compiler.guard import (
    GOVERNED,
    GROUP_FILTERED,
    TRUSTED,
    Denied,
    Guard,
    trust,
)
from metricflow_sql.compiler.rules.expand_fill import FILL_COL
from metricflow_sql.compiler.rules.expand_per import expand_select
from metricflow_sql.compiler.rules.expand_structs import STRUCT
from metricflow_sql.compiler.table_arguments import TABLE_ARGUMENTS
from metricflow_sql.objects.base import Id, Permission, apply_mask, in_namespace
from metricflow_sql.objects.constellation import Metric, Role
from metricflow_sql.objects.dataset import (
    Calculation,
    Cardinality,
    Column,
    Relationship,
    all_keys,
    argument,
    first_key,
    parameter_value,
    placeholders,
)
from metricflow_sql.objects.entity import Attribute, Source
from metricflow_sql.registry.reference_resolution import (
    resolve_attribute_reference,
    resolve_attribute_references,
)
from metricflow_sql.registry.registry import (
    ConstellationProxy,
    ConstellationTarget,
    DatasetProxy,
    DatasetTarget,
    EntityProxy,
    EntityTarget,
    Registry,
    RelationshipTarget,
    relationship_cardinality,
    relationship_target,
)
from metricflow_sql.utils.normalize import resolve_name
from metricflow_sql.utils.sql import (
    FIELD_NAME,
    FINAL,
    TO_ONE,
    WAREHOUSE_TABLE,
    column_path,
    column_references,
    conjuncts,
    group_all_keys,
    group_of_sets,
    grouping_weights,
    in_per,
    internal_alias,
    is_aggregate,
    is_aggregate_expression,
    is_shadowed,
    is_window_function,
    normalize_group,
    path_names,
    per_argument,
    ref_target,
    reserve_name,
    table_scopes,
    typed_null,
)

logger = logging.getLogger(__name__)

# The source whose rows an aggregate of a permission's `having` counts. In meta, as the query's
# own PERs are expanded into a copy of the select first. Also on the `having` itself and on the
# condition it becomes where it filters each row, which tells it from a condition the query wrote.
_HAVING_GRAIN = "having_grain"

# On the name of a column that its source computes with a row-level window. In meta, as the name
# alone can be a warehouse column's.
_WINDOW = "window"
# A path of a constellation's roles in a FILTER, see _split_filter.
_ROLE_PATH = "role_path"
# On a PER, its expressions as written, see _per_grain. In meta, as a relationship's path among
# them is replaced by its expansion.
_PER_GRAIN = "per_grain"

# On an aggregate that reads its group's rows as the query joins them, not a source's rows each
# counted once, e.g. the MAX reading a constellation's metric, which each of them has.
_JOINED_ROWS = "joined_rows"

# An arg of a COALESCE(side, 0) a constellation's metric writes for a side of `+` or `-`, or a
# division's numerator, which
# stays only if the side's aggregate is a SUM or COUNT, see sums_to_zero, as only this rule
# resolves it. An arg rather than meta, so it's part of the COALESCE's equality, and a query's own
# COALESCE that is otherwise the same is never taken for it, e.g. when equal leaves are merged.
# True on one inside a branch's projection, e.g. a PER pushed down to the branch. For a leaf the
# branches' join reads, its own mark, which the branch's projection computing it carries as meta.
# For a sum of leaves collapsed over the join, the marks of the leaves it reads.
FILL_MISSING = "fill_missing"

# Functions whose value differs each time they're evaluated, e.g. RANDOM() and UUID().
_VOLATILE = (exp.Rand, exp.Randn, exp.Uuid)


def key_names(entity: EntityProxy) -> list[exp.Identifier]:
    """`entity`'s key fields a query names, e.g. `id`, without an optional one, e.g. `as_of`."""
    return [name for name, column in entity.key.items() if not column.optional]


def bare_relationship_error(
    path: exp.Expr, target: RelationshipTarget, dialect: DialectType
) -> str:
    """
    The error for a relationship read as a value, e.g. `customer`, which names what it targets
    and the target's key to read instead.
    """
    match target:
        case EntityTarget(entity=entity):
            kind, name, key = "entity", entity.name, key_names(entity)
        case DatasetTarget(dataset=dataset):
            kind, name = "dataset", dataset.name
            key = list(dataset.primary_key.fields()) if dataset.primary_key is not None else []
        case ConstellationTarget(constellation=constellation):
            written = path.sql(dialect)
            return (
                f"Unsupported query - {written} is a relationship to the constellation "
                f"{constellation.name.sql(dialect)}, not a value: read one of its metrics, e.g. "
                f"AGG({written}.<metric>)"
            )
    written = path.sql(dialect)
    message = (
        f"Unsupported query - {written} is a relationship to the {kind} {name.sql(dialect)}, "
        "not a value: read one of its fields"
    )
    if not key:
        return f"{message}, e.g. {written}.<field>"
    fields = ", ".join(f"{written}.{part.sql(dialect)}" for part in key)
    return f"{message}, e.g. its key, {fields}"


def _reads_relationship(dataset: DatasetProxy, expr: exp.Expr) -> bool:
    """Whether `expr` reads through a relationship, itself or by a calculation, so needs a join."""
    for column in expr.find_all(exp.Column):
        if column.table or isinstance(column.parent, exp.Dot):
            return True
        field = dataset.get_column(column.this)
        if isinstance(field, Relationship) or (
            isinstance(field, Calculation) and _reads_relationship(dataset, field.expr)
        ):
            return True
    return False


def _unnested_path(select: exp.Select) -> exp.Column | exp.Dot | None:
    """The path `select` unnests, e.g. `c.store_sales` in `SELECT 1 FROM UNNEST(c.store_sales)`."""
    match select.args.get("from_"):
        case exp.From(this=exp.Unnest(expressions=[exp.Column() | exp.Dot() as path])):
            return path
    return None


def _projection_at(select: exp.Select, grouping: exp.Expr) -> exp.Expr:
    """A position, e.g. ROLLUP (1, 2), is its projection's."""
    if grouping.is_int and 0 < int(grouping.name) <= len(select.expressions):
        return cast(exp.Expr, select.expressions[int(grouping.name) - 1]).unalias()
    return grouping


def _in_subquery(node: exp.Expr) -> bool:
    """Whether `node` is inside a query nested in the expression being expanded."""
    parent = node.parent
    while parent is not None:
        if isinstance(parent, exp.Query):
            return True
        parent = parent.parent
    return False


def _is_outer_reference(
    node: exp.Dot | exp.Column, ctx: ExpandContext, source_qualifier: exp.Identifier | None
) -> bool:
    """Whether `node` is qualified with a source of the query being expanded."""
    if isinstance(node, exp.Column) and not node.table:
        return False
    qualifier = node.parts[0]
    if source_qualifier is not None and qualifier == source_qualifier:
        return True
    return qualifier.name == ctx.alias or qualifier.name in ctx.datasets_by_alias


def _is_own_column(column: exp.Column, names: list[exp.Identifier]) -> bool:
    """
    Whether `column` may read a source of a subquery around it: its first name is a source's
    alias, e.g. BigQuery's `UNNEST(periods) AS periods`, or, unqualified, a table's column.
    """
    head = names[0].name
    # An UNNEST's own arguments can't read its alias.
    unnest = column.find_ancestor(exp.Unnest)
    select = column.find_ancestor(exp.Select)
    while select is not None:
        for source in [select.args.get("from_"), *(select.args.get("joins") or [])]:
            if source is None or source.this is unnest:
                continue
            alias = source.this.args.get("alias")
            if alias is not None and head in (alias.name, *(c.name for c in alias.columns)):
                return True
            if len(names) == 1 and not isinstance(source.this, exp.Unnest):
                return True
        select = select.find_ancestor(exp.Select)
    return False


def _qualify_subquery_fields(root: exp.Expr, ctx: ExpandContext) -> None:
    """
    Qualifies the dataset's fields that subqueries in a calculation read, as qualify does a
    query's, since inside a subquery only outer references are expanded.
    """
    if root.find(exp.Query) is None:
        return
    for column in list(root.find_all(exp.Column)):
        if column.is_star or not _in_subquery(column):
            continue
        names = [name.copy() for name in path_names(column)]
        if (
            not is_shadowed(column, names[0].name)
            and ctx.dataset.get_column(names[0]) is not None
            and not _is_own_column(column, names)
        ):
            names.insert(0, exp.to_identifier(ctx.alias, quoted=True))
        elif len(names) < 3:
            continue
        qualified = exp.column(names[1], table=names[0])
        column.replace(exp.Dot.build([qualified, *names[2:]]) if len(names) > 2 else qualified)


def _cannot_expand(query: exp.Query) -> exp.Query:
    """For `read`, which reads one field's permissions, never a query of its own."""
    raise AssertionError(f"Unexpected query to expand: {query.sql()}")


@dataclass
class ConstellationJoin:
    """
    A LEFT JOIN of a query of a constellation's metrics for each of the query's groups, read
    inside AGG through a relationship to it. See _grouped_constellation_join.
    """

    join: exp.Join
    # The query of the constellation, which selects each metric read, e.g. AGG(activity.m) AS m.
    query: exp.Select
    # Whether it's joined for each group of the query that reads it. Else `query` has one row,
    # whatever rows that one has.
    grouped: bool
    metrics: dict[exp.Identifier, str] = field(default_factory=dict)

    @property
    def alias(self) -> str:
        return self.join.alias_or_name


@dataclass
class ExpandContext:
    registry: Registry
    dataset: DatasetProxy
    alias: str
    root_alias: str
    # Expands a query this rule writes over semantic tables, e.g. an entity's rows reading its
    # sources, with the compiler's rules.
    expand: Callable[[exp.Query], exp.Query]
    datasets_by_alias: dict[str, tuple[Registry, DatasetProxy]] = field(default_factory=dict)
    # Each source's own table function arguments, e.g. a user join's `customer(x => 1)`.
    arguments_by_alias: dict[str, dict[str, exp.Expr]] = field(default_factory=dict)
    used_aliases: set[str] = field(default_factory=set)
    # Join aliases by (parent alias, relationship name, dataset the join reads).
    join_aliases: dict[tuple[str, exp.Identifier, exp.Table], str] = field(default_factory=dict)
    joins: dict[str, exp.Join] = field(default_factory=dict)
    join_parents: dict[str, str] = field(default_factory=dict)
    # The dataset each generated join reads, keyed by join alias.
    join_datasets: dict[str, DatasetProxy] = field(default_factory=dict)
    # The entity source identifying the rows of a generated join, for a dataset without a key.
    grain_sources: dict[str, Source] = field(default_factory=dict)
    join_depths: dict[str, int] = field(default_factory=dict)
    fanout_grain_by_alias: dict[str, str] = field(default_factory=dict)
    # One-to-many joins, keyed by alias, mapped to the alias of the join they fan out from.
    fanout_parents: dict[str, str] = field(default_factory=dict)
    # The query's own joins on the joined dataset's whole key, which repeat no rows, mapped to
    # the source whose row determines theirs, if one does.
    to_one_joins: dict[str, str | None] = field(default_factory=dict)
    # The query's other joins, which may repeat rows, mapped to the root if each row matches one
    # of the root's.
    fanout_joins: dict[str, str | None] = field(default_factory=dict)
    # The query's own RIGHT and FULL joins, which add rows the root has none of.
    outer_joins: set[str] = field(default_factory=set)
    aggregate_grains: dict[int, str] = field(default_factory=dict)
    dialect: DialectType = None
    # The root table's table function arguments, passed to every dataset its relationships reach.
    arguments: dict[str, exp.Expr] = field(default_factory=dict)
    # The key values each generated join was reached with, by its alias. This is needed to propagate
    # keys across relationship paths.
    reached_with: dict[str, dict[exp.Identifier, exp.Expr]] = field(default_factory=dict)
    guard: Guard | None = None
    warehouse: WarehouseDefaults | None = None
    # Each source's catalog, which the semantic tables its expansion writes are in too.
    catalogs: dict[str, exp.Identifier] = field(default_factory=dict)
    # Aliases read by a constellation or entity with its own permissions, which replace the
    # dataset's.
    governed: set[str] = field(default_factory=set)
    # A governing constellation's HAVING is applied outside its fact query.
    group_filtered: set[str] = field(default_factory=set)
    join_entities: dict[str, EntityProxy] = field(default_factory=dict)
    # Attributes whose mask is being expanded, so the mask's reference to its own attribute reads
    # the unmasked value.
    unmasked: frozenset[Id] = frozenset()
    # Reading join keys and grains, which only match and identify rows unmasked.
    physical: bool = False
    # Expanding a permission's own `where`, `having` or `mask`, which reads what its author chose,
    # unmasked, whatever the caller can use.
    trusted: bool = False
    # Each source's row-level windows, by its alias. An UNNEST's expansion shares them, as its
    # subquery can read the outer row's.
    windows: dict[str, _RowWindows] = field(default_factory=dict)
    # The query as written, which a metric read through a relationship by its groups reads the
    # rows of. Read while expanding projections, before any of its other clauses change.
    query: exp.Select | None = None
    # By parent alias, relationship name, the AGG's FILTER, if any, and the grain of its PERs.
    # The FILTER itself, as two conditions can have the same SQL in another dialect, e.g. DuckDB's
    # `a // 2` and `CAST(a / 2 AS BIGINT)`.
    constellation_joins: dict[
        tuple[str, exp.Identifier, exp.Expr | None, tuple[exp.Expr, ...]], ConstellationJoin
    ] = field(default_factory=dict)
    # Whether the query's joins were warned of, by the select of another of its grouping sets.
    warned_joins: bool = False


@dataclass
class _RowWindows:
    """
    The windows of a source's calculations that run over its own rows. Each is a column of the
    source, which computes the ones a query reads of it in a subquery.
    """

    # The source alone, as a query's root would be, so what a window reads is joined inside the
    # subquery, apart from the query's joins.
    ctx: ExpandContext
    # Each window's column, under the name expansion writes, see _row_window.
    columns: dict[exp.Expr, exp.Identifier] = field(default_factory=dict)
    # The name the subquery computes each one under, by the name expansion wrote, see
    # _name_windows.
    names: dict[str, exp.Identifier] = field(default_factory=dict)


class ExpandDatasetsRule:
    """
    Sqlglot optimizer rule that replaces calculations, relationships, etc. with
    their physical representations.
    """

    def __init__(self, strict: bool = False) -> None:
        self.strict = strict

    @staticmethod
    def _fail(ctx: ExpandContext, message: str, expr: exp.Expr | None = None) -> NoReturn:
        if expr is not None:
            message = f"{message}: {expr.sql(dialect=ctx.dialect)}"
        raise ValueError(message)

    def __call__(
        self,
        expression: Expr,
        cluster: Cluster,
        expand: Callable[[exp.Query], exp.Query],
        dialect: DialectType = None,
        guard: Guard | None = None,
        warehouse: WarehouseDefaults | None = None,
    ) -> Expr:
        # The FILL_MISSING marks of the query's leaves that are a SUM or COUNT, and of those
        # computing a window over aggregates.
        sums: set[UUID] = set()
        windowed: set[UUID] = set()
        for scope, select, table in table_scopes(expression):
            if not cluster.get_dataset(table):
                continue
            context = partial(
                self._root_context, scope, table, cluster, expand, dialect, guard, warehouse
            )
            ctx = context(select)
            if guard is not None:
                guard.check_scope(select, set(ctx.datasets_by_alias))

            query = self._expand_sets(select, ctx, context, sums, windowed)

            scope.expression.replace(query)

            if not scope.parent:
                expression = query
                break

        return _fill_missing(expression, sums, windowed)

    def _root_context(
        self,
        scope: Scope,
        table: exp.Table,
        cluster: Cluster,
        expand: Callable[[exp.Query], exp.Query],
        dialect: DialectType,
        guard: Guard | None,
        warehouse: WarehouseDefaults | None,
        select: exp.Select,
    ) -> ExpandContext:
        """The context of expanding select, the query of scope, whose FROM is table."""
        registry_and_dataset = cluster.get_dataset(table)
        assert registry_and_dataset is not None
        registry, dataset = registry_and_dataset
        ctx = ExpandContext(
            registry=registry,
            dataset=dataset,
            alias=table.alias_or_name,
            root_alias=table.alias_or_name,
            dialect=dialect,
            arguments=table.meta.get(TABLE_ARGUMENTS, {}),
            guard=guard,
            warehouse=warehouse,
            expand=expand,
            query=select,
        )
        if table.meta.get(GOVERNED):
            ctx.governed.add(ctx.root_alias)
        if (catalog := table.args.get("catalog")) is not None:
            ctx.catalogs[ctx.root_alias] = catalog
        for alias, (_, source) in scope.selected_sources.items():
            ctx.used_aliases.add(alias)
            if isinstance(source, exp.Table) and not source.meta.get(FINAL):
                if source.meta_get(GROUP_FILTERED):
                    ctx.group_filtered.add(alias)
                joined = cluster.get_dataset(source)
                if joined:
                    ctx.datasets_by_alias[alias] = joined
                    ctx.arguments_by_alias[alias] = source.meta.get(TABLE_ARGUMENTS, {})
                    if (catalog := source.args.get("catalog")) is not None:
                        ctx.catalogs[alias] = catalog
        if guard is not None:
            for alias, (_, read) in ctx.datasets_by_alias.items():
                self._read_dataset(ctx, read, alias)
        return ctx

    def _expand_sets(
        self,
        select: exp.Select,
        ctx: ExpandContext,
        context: Callable[[exp.Select], ExpandContext],
        sums: set[UUID],
        windowed: set[UUID],
    ) -> exp.Query:
        """
        Expands select, whose context is ctx. When its grouping sets group two of its groupings by
        one expression, e.g. a field and a calculation of it, GROUPING SETS can't tell them
        apart: a set with one of them and not the other would group by both. Then each set is a
        select of its own, expanded in its own context, and their rows are the query's.
        """
        self._read_measures(select, ctx)
        group = select.args.get("group")
        sets = normalize_group(group) if group is not None else []
        if len(sets) < 2:
            return self._expand_scope(select, ctx, sums, windowed)
        sets = [
            tuple(_projection_at(select, grouping) for grouping in grouping_set)
            for grouping_set in sets
        ]
        apart = context(select)
        expanded = {
            grouping: self._expand_expr(grouping.copy(), apart)
            for grouping_set in sets
            for grouping in grouping_set
        }
        # Only a set with one of them, and not the other, tells them apart.
        if not any(
            expanded[grouping] in {expanded[member] for member in grouping_set}
            for grouping_set in sets
            for grouping in expanded
            if grouping not in grouping_set
        ):
            return self._expand_scope(select, ctx, sums, windowed)
        # Each select's would see its own rows, not the query's.
        if select.args.get("order") is not None or any(
            find_in_scope(projection, exp.Window) for projection in select.expressions
        ):
            self._fail(
                ctx,
                "Unsupported query - a window or WITH FILL on a query whose grouping sets group "
                "two of its fields by one expression",
            )
        nulls = {
            grouping: typed_null(
                annotate_types(value, dialect=ctx.dialect, overwrite_types=False).type
            )
            for grouping, value in expanded.items()
        }
        with_ = select.args.pop("with_", None)
        parts: list[exp.Query] = []
        warned = False
        for grouping_set in sets:
            part = _set_apart(select, grouping_set, nulls)
            if part.args.get("from_"):
                own = context(part)
                own.warned_joins = warned
                parts.append(self._expand_scope(part, own, sums, windowed))
                warned = True
            else:
                parts.append(part)
        query: exp.Query = exp.union(*parts, distinct=False, copy=False)
        query.set("with_", with_)
        # SQL reads `a UNION (b UNION ALL c)` written without its parentheses as `(a UNION b) UNION
        # ALL c`.
        if isinstance(select.parent, exp.SetOperation):
            query = exp.Subquery(this=query)
        return query

    @classmethod
    def read(
        cls, registry: Registry, dataset: DatasetProxy, name: exp.Identifier, guard: Guard
    ) -> None:
        """Reads `dataset`'s field `name` alone, as the caller, raising the guard's `Denied`."""
        alias = dataset.name.name
        ctx = ExpandContext(
            registry=registry,
            dataset=dataset,
            alias=alias,
            root_alias=alias,
            expand=_cannot_expand,
            datasets_by_alias={alias: (registry, dataset)},
            guard=guard,
        )
        rule = cls()
        rule._read_dataset(ctx, dataset, alias)
        value = rule._expand_col(name, ctx, agg=True)
        if not ctx.windows:
            return
        # A star leaves out a field whose row-level windows the caller's permissions keep from
        # the rows they run over, which a query finds as its sources compute them. A star's
        # query doesn't aggregate, so a `having` filters each row.
        scan = exp.select(value).from_(exp.table_(exp.to_identifier(alias, quoted=True)))
        if havings := rule._havings(ctx):
            scan.where(*map(_each_row, havings), copy=False)
        scan.set("joins", list(ctx.joins.values()))
        rule._with_windows(ctx, scan, permissions=[])

    @staticmethod
    def _permission(
        ctx: ExpandContext, permissions: tuple[Permission, ...], alias: str | None = None
    ) -> Permission | None:
        """The permission that applies, unless a governed `alias`'s were replaced."""
        if ctx.guard is None or alias in ctx.governed:
            return None
        return ctx.guard.permission(permissions)

    # Access: the query reads datasets, fields, entities and attributes only through these, from
    # the scopes' sources, `_register_join`, `_register_dataset_join` and `_expand_path`, which
    # ask the guard about each, unless the context is trusted or the source `alias` is governed.

    @staticmethod
    def _read_dataset(ctx: ExpandContext, dataset: DatasetProxy, alias: str | None = None) -> None:
        if ctx.guard is not None and not ctx.trusted and alias not in ctx.governed:
            ctx.guard.check_dataset(dataset)

    def _get_field(
        self, ctx: ExpandContext, dataset: DatasetProxy, name: exp.Identifier, alias: str
    ) -> Column | Calculation | Relationship | None:
        field = dataset.get_column(name)
        if field is not None:
            self._require(ctx, field.permissions, exp.column(name, table=dataset.name.this), alias)
        return field

    def _get_attribute(
        self, ctx: ExpandContext, entity: EntityProxy, name: exp.Identifier
    ) -> Attribute | None:
        attribute = entity.get_column(name)
        if attribute is not None:
            self._require(ctx, attribute.permissions, exp.column(name, table=entity.name.this))
        return attribute

    def _reach_entity(self, ctx: ExpandContext, entity: EntityProxy) -> None:
        self._require(ctx, entity.permissions, entity.name)

    @staticmethod
    def _require(
        ctx: ExpandContext,
        permissions: tuple[Permission, ...],
        name: exp.Expr,
        alias: str | None = None,
    ) -> None:
        if ctx.guard is not None and not ctx.trusted and alias not in ctx.governed:
            ctx.guard.require(permissions, name)

    def _rows(self, where: exp.Expr, ctx: ExpandContext) -> exp.Expr:
        return self._expand_expr(where, replace(ctx, trusted=True), calculation=True)

    def _joined(
        self,
        ctx: ExpandContext,
        dataset: DatasetProxy,
        alias: str,
        arguments: dict[str, exp.Expr],
        entity_rows: exp.Expr | None = None,
    ) -> exp.Expr:
        """
        Filters the rows before joining, because an outer join would keep the rows a WHERE drops.
        The joins the filter's paths need are made inside, where it reads them.
        """
        source = exp.alias_(self._physical(ctx, dataset, arguments, alias), alias, copy=False)
        permission = self._permission(ctx, dataset.permissions, alias)
        rows = [entity_rows] if entity_rows is not None else []
        # The filter's paths join inside the subquery, apart from the query's own joins.
        private = replace(
            ctx,
            dataset=dataset,
            alias=alias,
            joins={},
            join_aliases={},
            fanout_parents={},
            fanout_grain_by_alias={},
        )
        if permission is not None and permission.where is not None:
            rows.append(self._rows(permission.where, private))
        if not rows:
            return source
        if private.fanout_parents:
            self._fail(
                ctx,
                f"A permission of {self._sql(ctx, dataset.name)} reads a one-to-many "
                "relationship, which would repeat its rows",
            )
        inner = list(private.joins.values())
        filtered = exp.select(exp.Column(this=exp.Star(), table=exp.to_identifier(alias)))
        filtered = filtered.from_(source, copy=False).where(*rows, copy=False)
        filtered.set("joins", inner)
        self._with_windows(private, filtered, filtering=alias)
        return filtered.subquery(alias, copy=False)

    def _expand_scope(
        self, select: exp.Select, ctx: ExpandContext, sums: set[UUID], windowed: set[UUID]
    ) -> exp.Query:
        joined_sources = [join.this for join in select.args.get("joins") or []]
        for source in [*joined_sources, *(select.args.get("laterals") or [])]:
            if isinstance(source, exp.Lateral):
                self._fail(
                    ctx,
                    "Unsupported query - JOIN LATERAL onto a dataset: model it as a dataset of "
                    "its own, joined by a relationship",
                    source,
                )
        order = select.args.get("order")
        # qualify writes a grouped ORDER BY key as its projection's alias, so the projection
        # writes the spine.
        aliased = {
            ordered.this.name: ordered
            for ordered in (order.expressions if order is not None else [])
            if ordered.args.get("with_fill") is not None and _is_alias(ordered.this, select)
        }
        projections = [
            self._expand_expr(projection, ctx, fill=aliased.get(projection.alias))
            for projection in select.expressions
        ]
        bodies: dict[exp.Expr, exp.Expr] = {}
        for original, projection in zip(select.expressions, projections, strict=True):
            if (mark := original.meta.get(FILL_MISSING)) is not None:
                if sums_to_zero(projection):
                    sums.add(mark)
                if _over_aggregates(projection):
                    windowed.add(mark)
            # A subquery decides its own marks, its leaves' in _fill_missing.
            for fill in list(find_all_in_scope(projection, exp.Coalesce)):
                if fill.args.get(FILL_MISSING) is True:
                    fill.set(FILL_MISSING, None)
                    if not sums_to_zero(fill.this):
                        fill.replace(fill.this)
            bodies.setdefault(original.unalias(), projection.unalias())
        user_joins = cast(list[exp.Join], select.args.get("joins") or [])
        prior = {ctx.root_alias: (ctx.registry, ctx.dataset)}
        for join in user_joins:
            on = join.args.get("on")
            if on is not None:
                join.set("on", self._expand_expr(on, ctx))

            table = join.this
            joined = None
            if isinstance(table, exp.Unnest):
                # An array's elements repeat the dataset's rows, which only its key counts once.
                if self._grain_or_none(ctx, ctx.root_alias) is None:
                    self._fail(
                        ctx,
                        "Unsupported query - JOIN UNNEST repeats the rows of "
                        f"{self._sql(ctx, ctx.dataset.name)}, which has no key: give it one, or "
                        "read the array in a subquery",
                        table,
                    )
                arrays = [self._expand_expr(array, ctx) for array in table.expressions]
                # A relationship expands to NULL, see _expand_path.
                if any(isinstance(array, exp.Null) for array in arrays):
                    self._fail(
                        ctx,
                        "Unsupported query - JOIN UNNEST of a relationship: read its rows in a "
                        "subquery",
                        table,
                    )
                table.set("expressions", arrays)
            if isinstance(table, exp.Table):
                joined = ctx.datasets_by_alias.get(table.alias_or_name)
                if joined:
                    self._warn_unverified_join(ctx, join, prior, table.alias_or_name, joined)
                    alias = table.alias_or_name
                    join.set(
                        "this",
                        self._joined(ctx, joined[1], alias, ctx.arguments_by_alias[alias]),
                    )
                    prior[table.alias_or_name] = joined
            self._classify_user_join(ctx, join, joined[1] if joined else None)

        where = select.args.get("where")
        permissions: list[exp.Expr] = []
        if where is not None:
            # As written, to expand again where they filter first, see _window_rows.
            permissions = [c for c in conjuncts(where.this) if c.meta_get(TRUSTED)]
            where = self._expand_expr(where, ctx)

        group = select.args.get("group")
        requested_groups: list[tuple[exp.Expr, ...]] = [()]
        if isinstance(group, exp.Group):
            requested_groups = [
                tuple(self._expand_grouping(grouping, ctx, bodies) for grouping in grouping_set)
                for grouping_set in normalize_group(group)
            ]
            if group.args.get("all") and requested_groups == [()]:
                expanded = exp.select(*(projection.copy() for projection in projections))
                requested_groups = [
                    tuple(projections[i].unalias().copy() for i in group_all_keys(expanded))
                ]

        if order is not None:
            order.set(
                "expressions",
                [
                    ordered if _is_alias(ordered.this, select) else self._expand_expr(ordered, ctx)
                    for ordered in order.expressions
                ],
            )

        # Unless isolate_fragments moved it out, e.g. for an ORDER BY, the WITH is this select's.
        with_ = select.args.get("with_")
        select, havings = self._grouped_select(
            projections, requested_groups, where, user_joins, ctx
        )
        if order is not None:
            select.set("order", order)
        if with_ is not None:
            select.set("with_", with_)
        # The query's PERs, calculations' included, come first: the fan-out dedup is a PER on the
        # scan's aggregates.
        # First, as expand_per keeps copies of the columns it groups by.
        self._name_windows(ctx, select)
        grouped, scan = expand_select(select, ctx.dialect)
        self._fanout_per(scan.expressions, ctx)
        # Last, as a PER's grain and a fan-out's key can be a window's column.
        self._with_windows(ctx, scan, permissions=permissions)
        if havings:
            # HAVING runs before windows, unlike a filter around the query, and its fan-out PERs
            # must be expanded first, since only projections are.
            expand_select(grouped, ctx.dialect)
            names = {having.alias for having in havings}
            hidden = [p for p in grouped.expressions if p.alias in names]
            for query in (select, grouped):
                query.set("expressions", [p for p in query.expressions if p.alias not in names])
            condition = exp.and_(*(p.this for p in hidden), copy=False)
            grouped.set("having", exp.Having(this=condition))
        return select

    def _spine(
        self,
        fill: exp.Ordered,
        ctx: ExpandContext,
        dataset: DatasetProxy,
        alias: str,
        field: exp.Expr,
        source_qualifier: exp.Identifier | None = None,
    ) -> None:
        """
        Writes the fill's FROM: the field's values in the dataset its path ends at, e.g.
        `SELECT DISTINCT sold_date.d_year AS _fill_col FROM date_dim AS sold_date`, unless the
        query gave one.
        """
        if fill.args["with_fill"].args.get("from_"):
            return
        if alias in ctx.fanout_grain_by_alias:
            self._fail(
                ctx,
                "Unsupported query - WITH FILL can't fill from a one-to-many relationship",
                fill,
            )
        # The query's join aliases, so expand_fill can tell which GROUP BY keys the spine has.
        root = ExpandContext(
            registry=ctx.registry,
            dataset=dataset,
            alias=alias,
            root_alias=alias,
            expand=ctx.expand,
            used_aliases=set(ctx.used_aliases),
            join_aliases=dict(ctx.join_aliases),
            join_parents=dict(ctx.join_parents),
            join_depths=dict(ctx.join_depths),
            dialect=ctx.dialect,
            arguments=ctx.arguments,
            guard=ctx.guard,
            warehouse=ctx.warehouse,
            governed=ctx.governed,
            group_filtered=ctx.group_filtered,
            trusted=ctx.trusted,
        )
        # The spine lists the field's values from the rows the caller may read: the query's own
        # join of the dataset, else the dataset read as a join would be.
        joined = ctx.joins.get(alias)
        if joined is None:
            self._read_dataset(root, dataset, alias)
            source = self._joined(root, dataset, alias, ctx.arguments)
        else:
            source = joined.this.copy()
        value = self._expand_expr(field, root, source_qualifier, agg=True)
        # A `having` hides groups, whose values a list of distinct values would show.
        if self._having(ctx if joined is not None else root, alias) is not None or self._havings(
            root
        ):
            self._fail(
                ctx,
                "Unsupported query - WITH FILL can't fill from rows that permissions filter by "
                "aggregated results",
                fill,
            )
        spine = exp.select(exp.alias_(value, FILL_COL)).distinct().from_(source, copy=False)
        spine.set("joins", self._ordered_joins([], root))
        self._with_windows(root, spine)
        fill.args["with_fill"].set("from_", exp.Subquery(this=spine))

    def _measure(self, node: exp.Expr, ctx: ExpandContext) -> Calculation | None:
        """The aggregate calculation that `node` names, if it's a field of a source, else None."""
        if not isinstance(node, exp.Column):
            return None
        if node.table != ctx.alias and node.table not in ctx.datasets_by_alias:
            return None
        column_ctx = self._context_for_alias(ctx, node.table)
        field = self._get_field(column_ctx, column_ctx.dataset, node.this, node.table)
        if isinstance(field, Calculation) and projection_has_aggregate(field.expr):
            return field
        return None

    def _read_measures(self, select: exp.Select, ctx: ExpandContext) -> None:
        """
        Reads an aggregate calculation as AGG where a client treats it as a column of numbers.

        Grouped by, it's its group's value, which is the same for every row of the group, so it
        groups nothing: `SELECT channel, count ... GROUP BY 1, 2` is
        `SELECT channel, AGG(count) ... GROUP BY 1`, and `SELECT count ... GROUP BY 1` is
        `SELECT AGG(count) ... GROUP BY ()`.

        Aggregated, its value for each row aggregates to AGG only when the aggregate adds up
        what the calculation does: SUM of a SUM or COUNT, MAX of a MAX and MIN of a MIN. Over no
        rows, it's AGG's value, e.g. a count of 0. Any other, e.g. SUM of a COUNT(DISTINCT) or of
        an AVG, or of a calculation the caller reads masked, has no value to give, and fails.
        """
        group = select.args.get("group")
        grouped: list[exp.Expr] = []
        # A bare GROUP BY ALL lists no keys; with keys, ALL is only a quantifier, e.g. Trino's.
        if isinstance(group, exp.Group):
            keys: list[exp.Expr] = []
            for key in group.expressions:
                (keys if self._measure(key, ctx) is None else grouped).append(key)
            for clause in keys:
                if not isinstance(clause, exp.GroupingSets | exp.Cube | exp.Rollup):
                    continue
                for grouping_set in normalize_group(exp.Group(expressions=[clause])):
                    for written in grouping_set:
                        key = _projection_at(select, written)
                        if self._measure(key, ctx) is not None:
                            self._fail(
                                ctx,
                                "Unsupported query - GROUPING SETS, CUBE and ROLLUP can't group "
                                "by an aggregate calculation: read it with AGG",
                                key,
                            )
            if grouped:
                group.set("expressions", keys or [exp.Tuple()])
                if not keys:
                    group.set("all", None)

        def read(node: exp.Expr) -> exp.Expr:
            # A subquery's own columns are its scope's, which is expanded first.
            if node.find_ancestor(exp.Query) is not select:
                return node
            # In an aggregate or its FILTER, it's a row's value, which has none.
            if node in grouped and node.find_ancestor(exp.AggFunc, exp.Filter, exp.Query) is select:
                return exp.Agg(this=node.copy())
            outer = node.parent if isinstance(node.parent, exp.Filter) else node
            if (
                isinstance(node, exp.Sum | exp.Max | exp.Min)
                and not isinstance(outer.parent, exp.Window)
                and not node.expressions
                and (measure := self._measure(node.this, ctx)) is not None
            ):
                inner = measure.expr.this if isinstance(measure.expr, exp.Filter) else measure.expr
                adds_up = (exp.Sum, exp.Count) if isinstance(node, exp.Sum) else type(node)
                column_ctx = self._context_for_alias(ctx, node.this.table)
                permission = (
                    None
                    if column_ctx.physical or column_ctx.trusted
                    else self._permission(column_ctx, measure.permissions, node.this.table)
                )
                if (
                    not isinstance(inner, adds_up)
                    or isinstance(inner.this, exp.Distinct)
                    or per_argument(inner) is not None
                    or is_aggregate_expression(inner.this)
                    or (permission is not None and permission.mask is not None)
                ):
                    self._fail(
                        ctx,
                        "Only AGG can aggregate an aggregate calculation, or SUM one that sums "
                        "or counts, MAX one that takes a MAX and MIN one that takes a MIN",
                        node,
                    )
                return exp.Agg(this=node.this.copy())
            return node

        select.set(
            "expressions",
            [projection.transform(read, copy=False) for projection in select.expressions],
        )

    def _expand_grouping(
        self, grouping: exp.Expr, ctx: ExpandContext, bodies: dict[exp.Expr, exp.Expr]
    ) -> exp.Expr:
        known = bodies.get(grouping)
        expanded = known.copy() if known is not None else self._expand_expr(grouping, ctx)
        # A relationship with no value expands to NULL, which has nothing to group by, and so
        # does an aggregate calculation outside AGG.
        if isinstance(expanded, exp.Null) and not isinstance(grouping, exp.Null):
            if is_aggregate_expression(self._expand_expr(grouping.copy(), ctx, agg=True)):
                self._fail(
                    ctx,
                    "Unsupported query - GROUP BY an aggregate calculation: read it with AGG",
                    grouping,
                )
            self._fail(
                ctx,
                "Unsupported query - GROUP BY a relationship is not supported yet, group by one of its fields",
                grouping,
            )
        return expanded

    def _grouped_select(
        self,
        projections: list[exp.Expr],
        requested_groups: list[tuple[exp.Expr, ...]],
        where: exp.Expr | None,
        user_joins: list[exp.Join],
        ctx: ExpandContext,
    ) -> tuple[exp.Select, list[exp.Alias]]:
        """
        Also returns the projections it adds for the `having` of each source's permission, which
        `_expand_scope` moves to HAVING.
        """
        if len(requested_groups) == 1:
            group = (
                exp.Group(expressions=list(requested_groups[0])) if requested_groups[0] else None
            )
        else:
            group = exp.Group(
                expressions=[
                    exp.GroupingSets(
                        expressions=[
                            exp.tuple_(*grouping_set, copy=False)
                            for grouping_set in requested_groups
                        ]
                    )
                ]
            )

        source = self._joined(ctx, ctx.dataset, ctx.alias, ctx.arguments)
        conditions = []
        if where is not None:
            conditions.append(where.this)
        havings: list[exp.Alias] = []
        names = {projection.alias_or_name for projection in projections}
        aggregates = bool(group) or any(map(projection_has_aggregate, projections))
        for having in self._havings(ctx):
            if aggregates:
                name = internal_alias(names, "_having")
                havings.append(exp.Alias(this=having, alias=exp.to_identifier(name)))
            else:
                conditions.append(_each_row(having))
        new_select = exp.select(*projections, *havings, copy=False).from_(source, copy=False)
        self._expand_constellation_joins(ctx)
        new_select.set("joins", self._ordered_joins(user_joins, ctx))
        if conditions:
            new_select.set("where", exp.Where(this=exp.and_(*conditions, copy=False)))
        if group:
            new_select.set("group", group)
        return new_select, havings

    def _havings(self, ctx: ExpandContext) -> list[exp.Expr]:
        """
        The `having` of each source's permission. Each aggregate in it is at its source's grain,
        so `_fanout_per` counts each of the source's rows once, however a join repeats them.
        Expanding one can join more sources, whose `having` applies too.
        """
        if ctx.guard is None:
            return []
        havings = []
        done: set[str] = set()
        while pending := [a for a in (*ctx.datasets_by_alias, *ctx.joins) if a not in done]:
            for alias in pending:
                done.add(alias)
                having = self._having(ctx, alias)
                if having is not None:
                    for aggregate in having.find_all(exp.AggFunc):
                        aggregate.meta[_HAVING_GRAIN] = alias
                        # A joined source's grain in `aggregate_grains` makes every aggregate
                        # count its grain's rows once, which the query's own needn't.
                        ctx.aggregate_grains.pop(id(aggregate), None)
                    having.meta[_HAVING_GRAIN] = alias
                    havings.append(having)
        return havings

    def _permission_having(
        self, ctx: ExpandContext, dataset: DatasetProxy, alias: str
    ) -> exp.Expr | None:
        entity = ctx.join_entities.get(alias)
        if entity is not None and alias in ctx.governed:
            permission = self._permission(ctx, entity.permissions)
        else:
            permission = self._permission(ctx, dataset.permissions, alias)
        return permission.having if permission is not None else None

    def _having(self, ctx: ExpandContext, alias: str) -> exp.Expr | None:
        dataset = self._dataset_at(ctx, alias)
        having = self._permission_having(ctx, dataset, alias)
        if having is None:
            return None
        if alias in ctx.governed and (entity := ctx.join_entities.get(alias)) is not None:
            return self._entity_condition(ctx, entity, ctx.grain_sources[alias], alias, having)
        source_ctx = replace(ctx, dataset=dataset, alias=alias, trusted=True)
        return self._expand_expr(having, source_ctx, calculation=True, agg=True)

    def _classify_user_join(
        self, ctx: ExpandContext, join: exp.Join, dataset: DatasetProxy | None
    ) -> None:
        """
        Records whether the query's own `join` can repeat the rows before it: only a join of
        `dataset` whose ON equates each field of its key to a value read from other sources
        can't, e.g. `JOIN advertisers AS a ON a.advertiser_id = r.advertiser_id`.
        """
        # A semi or anti join only keeps or drops rows.
        if join.args.get("kind") in ("SEMI", "ANTI"):
            return
        alias = join.alias_or_name
        if join.meta.get(TO_ONE):
            ctx.to_one_joins[alias] = ctx.root_alias
            return
        if join.side in ("RIGHT", "FULL"):
            ctx.outer_joins.add(alias)
        on = join.args.get("on")
        terms = [] if on is None else conjuncts(on)
        parents = self._key_matched(ctx, terms, dataset, alias) if dataset is not None else None
        if parents is not None:
            ctx.to_one_joins[alias] = next(iter(parents)) if len(parents) == 1 else None
            return
        matched = self._key_matched(ctx, terms, ctx.dataset, ctx.root_alias)
        ctx.fanout_joins[alias] = ctx.root_alias if matched == {alias} else None

    def _key_matched(
        self, ctx: ExpandContext, terms: list[exp.Expr], dataset: DatasetProxy, alias: str
    ) -> set[str] | None:
        """
        The sources `terms` read to equate each field of `dataset`'s key, read as `alias`, to a
        value of other sources, if they do.
        """
        fields = set(self._key_columns(ctx, dataset, alias) or ())
        if not fields:
            return None
        matched: set[exp.Expr] = set()
        parents: set[str] = set()
        for term in terms:
            if not isinstance(term, exp.EQ):
                continue
            for side, value in ((term.this, term.expression), (term.expression, term.this)):
                read = exp.column_table_names(value)
                if side in fields and alias not in read:
                    matched.add(side)
                    parents |= read
        return parents if matched == fields else None

    def _countable_grain(
        self, ctx: ExpandContext, alias: str, aggregate: exp.AggFunc
    ) -> tuple[exp.Expr, ...]:
        """The grain of the source `alias`, which a join of the query's own may repeat."""
        if alias != ctx.root_alias and alias not in ctx.datasets_by_alias:
            self._fail(ctx, f"Aggregate crosses a fan-out join: {alias} has no key", aggregate)
        grain = self._grain_or_none(ctx, alias)
        if grain is None:
            name = self._sql(ctx, self._dataset_at(ctx, alias).name)
            self._fail(ctx, f"Aggregate crosses a fan-out join: give {name} a key", aggregate)
        return grain

    def _fanout_per(self, projections: list[exp.Expr], ctx: ExpandContext) -> None:
        """
        Writes each aggregate of the scan that reads a one-to-many join, or a joined dataset's
        own calculation like AGG(store.total_employees) FROM store_sales, as a PER by its grain's
        key, SUM(x) becomes SUM(ANY_VALUE(x) PER (key)), so expand_per counts each row of the grain once.
        The query's own joins are read as generated ones are, and a permission's `having` counts
        its own source's rows whenever a join repeats them.
        """
        repeated = ctx.joins.keys() | ctx.to_one_joins.keys()
        if not (repeated or ctx.fanout_joins):
            return
        fans_out = (
            bool(ctx.fanout_parents)
            or bool(ctx.fanout_joins)
            or bool(ctx.outer_joins)
            or any(alias in repeated for alias in ctx.aggregate_grains.values())
        )
        # The only join that may repeat rows repeats just the root's if each of its rows matches one.
        unrepeated: str | None = None
        if len(ctx.fanout_joins) == 1 and not ctx.fanout_parents:
            [(only, parent)] = ctx.fanout_joins.items()
            unrepeated = only if parent is not None else None
        determined_by_grain: dict[str, dict[str, bool]] = {}
        grains: dict[str, tuple[exp.Expr, ...]] = {}
        for projection in projections:
            for aggregate in list(find_all_in_scope(projection, exp.AggFunc)):
                if isinstance(aggregate, exp.Grouping) or is_window_function(aggregate):
                    continue
                if aggregate.meta.get(_JOINED_ROWS):
                    continue
                having_grain = aggregate.meta.get(_HAVING_GRAIN)
                if not fans_out and (having_grain is None or having_grain not in repeated):
                    continue
                scan = aggregate.find_ancestor(exp.Select)
                referenced_aliases = {
                    column.table
                    for column in aggregate.find_all(exp.Column)
                    if column.table and not is_shadowed(column, column.table, scan)
                }
                own_alias = having_grain or ctx.aggregate_grains.get(id(aggregate), ctx.root_alias)
                fanout_aliases: set[str] = set()
                for alias in referenced_aliases:
                    if alias in ctx.fanout_grain_by_alias:
                        fanout_aliases.add(ctx.fanout_grain_by_alias[alias])
                    # A to-one join's rows repeat with the query's own join it's reached from,
                    # unless the aggregate counts the to-one join's own rows.
                    reached_from = alias
                    while reached_from != own_alias and (
                        parent := ctx.join_parents.get(reached_from)
                        or ctx.to_one_joins.get(reached_from)
                    ):
                        reached_from = parent
                    if reached_from in ctx.fanout_joins:
                        fanout_aliases.add(reached_from)
                grain_alias = max(
                    (*fanout_aliases, own_alias), key=lambda alias: ctx.join_depths.get(alias, 0)
                )
                if referenced_aliases:
                    self._reject_fanout_aggregate(
                        ctx, aggregate, grain_alias, referenced_aliases, determined_by_grain
                    )
                if grain_alias == unrepeated:
                    continue
                # ANY_VALUE(x) PER (key) keeps each row's value, not the order an aggregate reads rows in.
                ordered = isinstance(aggregate.this, (exp.Order, exp.Limit, exp.HavingMax))
                within_group = isinstance(aggregate.parent, exp.WithinGroup)
                if ordered or within_group:
                    self._fail(
                        ctx,
                        "Unsupported query - an ordered aggregate across joins",
                        aggregate.parent if within_group else aggregate,
                    )
                if grain_alias not in grains:
                    grains[grain_alias] = (
                        self._countable_grain(ctx, grain_alias, aggregate)
                        if _repeated_by_user_join(ctx, grain_alias)
                        else self._grain(ctx, grain_alias)
                    )
                key = grains[grain_alias]
                distinct = False
                match aggregate:
                    case exp.Count(this=exp.Star()):
                        value = key[0].copy()
                    case exp.AggFunc(this=exp.Distinct(expressions=[value])):
                        distinct = True
                    case exp.AggFunc(this=exp.Distinct()):
                        self._fail(ctx, "Expected one DISTINCT expression", aggregate)
                    case _:
                        value = aggregate.this
                # A row the join didn't match has NULL keys, so a value that isn't the joined
                # dataset's own column must not count for it.
                if (grain_alias != ctx.root_alias or ctx.outer_joins) and not (
                    isinstance(value, exp.Column) and value.table == grain_alias
                ):
                    value = exp.case().when(
                        key[0].copy().is_(exp.null()).not_(copy=False), then=value, copy=False
                    )
                # A key's rows are copies of one row, so ANY_VALUE can return any of them, and
                # unlike MAX it takes every type. A filter turns rows into NULLs that ANY_VALUE
                # may return, so a filtered value uses MAX.
                inner: exp.Expr = exp.AnyValue(this=value)
                if isinstance(aggregate.parent, exp.Filter):
                    inner = exp.Filter(
                        this=exp.func("MAX", value, copy=False),
                        expression=aggregate.parent.expression,
                    )
                    aggregate.parent.replace(aggregate)
                per = exp.Per(this=inner, expressions=[column.copy() for column in key])
                aggregate.set("this", exp.Distinct(expressions=[per]) if distinct else per)

    def _check_to_one_unnest(
        self,
        outer: ExpandContext,
        ctx: ExpandContext,
        target: RelationshipTarget,
        names: list[exp.Identifier],
        path: exp.Column | exp.Dot,
    ) -> None:
        """
        Fails unless `names`, read from a many-to-one relationship's `target`, reach a value, e.g.
        an array column, through many-to-one relationships only.
        """
        for name in names:
            # An entity's attributes are values, which the path's expansion checks.
            if not isinstance(target, DatasetTarget):
                return
            field = target.dataset.get_column(name)
            if not isinstance(field, Relationship):
                return
            target, cardinality = self._relationship_target(ctx, field)
            if cardinality is Cardinality.ONE_TO_MANY:
                self._fail(
                    outer,
                    "Unsupported query - UNNEST needs a path that starts with a one-to-many "
                    "relationship",
                    path,
                )
        self._fail(
            outer,
            "Unsupported query - UNNEST of a many-to-one relationship, which is one row: read "
            "its fields directly",
            path,
        )

    def _unnest_query(
        self, subquery: exp.Select, path: exp.Column | exp.Dot, outer: ExpandContext
    ) -> exp.Select:
        """Convert `UNNEST(<one-to-many path>)` to a select on the target dataset."""
        unnest = subquery.args["from_"].this
        head, *names = path_names(path)
        if head.name != outer.alias and head.name not in outer.datasets_by_alias:
            return subquery
        parent = self._context_for_alias(outer, head.name)
        relationship = parent.dataset.get_column(names[0]) if names else None
        if not isinstance(relationship, Relationship):
            # An array column, e.g. `UNNEST(revenue.managers)`, is the warehouse's to unnest.
            return subquery
        target, cardinality = self._relationship_target(parent, relationship)
        if isinstance(target, ConstellationTarget):
            self._fail(
                outer,
                "Unsupported query - UNNEST of a relationship to a constellation: read one of its "
                "metrics",
                path,
            )
        if cardinality is not Cardinality.ONE_TO_MANY:
            self._check_to_one_unnest(outer, parent, target, names[1:], path)
            return subquery
        if len(names) > 1:
            self._fail(
                outer,
                "Unsupported query - UNNEST's path ends at the one-to-many relationship: read "
                "its rows' fields in the subquery",
                path,
            )
        alias = unnest.alias
        unsupported = [
            arg
            for arg in (
                "joins",
                "group",
                "having",
                "qualify",
                "order",
                "limit",
                "offset",
                "distinct",
            )
            if subquery.args.get(arg)
        ]
        if not alias or unsupported:
            self._fail(
                outer,
                "Unsupported query - UNNEST of a relationship reads it as `FROM UNNEST(<path>) AS x`"
                " with an optional WHERE",
                path,
            )

        # The related rows get joins of their own, under a context of their own: none of them is
        # the outer query's, whose aliases they don't reuse.
        ctx = ExpandContext(
            registry=parent.registry,
            dataset=parent.dataset,
            alias=parent.alias,
            root_alias=parent.root_alias,
            expand=outer.expand,
            datasets_by_alias=outer.datasets_by_alias,
            arguments_by_alias=outer.arguments_by_alias,
            used_aliases=outer.used_aliases | set(outer.joins),
            dialect=outer.dialect,
            arguments=parent.arguments,
            windows=outer.windows,
        )
        if isinstance(target, DatasetTarget):
            self._register_dataset_join(
                ctx, relationship, target.dataset, cardinality, parent.dataset, parent.alias
            )

        def through_path(node: exp.Expr) -> exp.Expr:
            # `x.field` is the relationship's: `c.store_sales.field`.
            if isinstance(node, exp.Column) and not node.args.get("db") and node.table == alias:
                return exp.Dot(this=path.copy(), expression=node.this.copy())
            return node

        projections = [
            self._expand_expr(projection.transform(through_path), ctx)
            for projection in subquery.expressions
        ]
        where = subquery.args.get("where")
        condition = (
            self._expand_expr(where.this.transform(through_path), ctx)
            if where is not None
            else None
        )

        roots = [
            a for a in ctx.joins if ctx.join_parents[a] == parent.alias and a in ctx.fanout_parents
        ]
        if len(roots) != 1:
            self._fail(
                outer,
                "Unsupported query - UNNEST of an entity relationship reads its rows from one "
                "source: read one of its attributes in the WHERE",
                subquery,
            )
        (root,) = roots
        if len(ctx.fanout_parents) > 1 and any(
            is_aggregate_expression(projection) for projection in projections
        ):
            self._fail(
                outer,
                "Unsupported query - an aggregate over UNNEST of a path through several "
                "one-to-many relationships",
                subquery,
            )
        root_join = ctx.joins[root]
        query = exp.select(*projections).from_(root_join.this.copy(), copy=False)
        # ctx.joins is in registration order, so each join follows the ones its condition reads.
        query.set("joins", [join.copy() for a, join in ctx.joins.items() if a != root])
        query.where(
            root_join.args["on"].copy(), *([condition] if condition is not None else []), copy=False
        )
        self._with_windows(ctx, query)
        return query

    @staticmethod
    def _expand_constellation_joins(ctx: ExpandContext) -> None:
        """Each constellation join's query, whose metrics the scope has all read by now."""
        for joined in ctx.constellation_joins.values():
            joined.join.this.set("this", ctx.expand(joined.query))

    def _ordered_joins(self, user_joins: list[exp.Join], ctx: ExpandContext) -> list[exp.Join]:
        ordered: list[exp.Join] = []
        available = {ctx.root_alias}
        joins = {
            **ctx.joins,
            **{joined.alias: joined.join for joined in ctx.constellation_joins.values()},
        }

        def add_generated(alias: str) -> None:
            pending: list[str] = []
            while alias in joins and alias not in available:
                pending.append(alias)
                alias = ctx.join_parents[alias]
            if alias not in available:
                self._fail(ctx, f"JOIN ON needs {pending[0]} before {alias} is joined")
            for needed in reversed(pending):
                # A key can read other joins, e.g. `_item.i_item_id` in `_item_as_sold`'s.
                for dependency in sorted(other_table_names(joins[needed]) & joins.keys()):
                    add_generated(dependency)
                ordered.append(joins[needed])
                available.add(needed)

        for join in user_joins:
            needed = other_table_names(join)
            # An UNNEST reads its array from a source, e.g. `advertiser_current.periods`.
            if isinstance(join.this, exp.Unnest):
                needed |= exp.column_table_names(join.this)
            later = {other.alias_or_name for other in user_joins} - available
            if needed & later:
                self._fail(ctx, f"JOIN ON needs {min(needed & later)} before it is joined", join)
            for alias in sorted(needed & joins.keys()):
                add_generated(alias)
            ordered.append(join)
            available.add(join.alias_or_name)

        for alias in joins:
            add_generated(alias)
        return ordered

    @staticmethod
    def _join_terms(expression: exp.Expr, dialect: DialectType) -> set[exp.Expr]:
        return set(conjuncts(simplify(expression, dialect=dialect)))

    def _warn_unverified_join(
        self,
        ctx: ExpandContext,
        join: exp.Join,
        prior: dict[str, tuple[Registry, DatasetProxy]],
        alias: str,
        joined: tuple[Registry, DatasetProxy],
    ) -> None:
        if ctx.warned_joins:
            return
        joined_registry, joined_dataset = joined
        on = join.args.get("on")
        actual_terms = self._join_terms(on.copy(), ctx.dialect) if on is not None else set()
        dialect = joined_registry.dialect
        names: set[str] = set()
        sources: set[str] = set()
        for previous_alias, (registry, previous_dataset) in prior.items():
            if registry is not joined_registry:
                continue
            for parent_alias, parent_dataset, source_alias, source_dataset in (
                (previous_alias, previous_dataset, alias, joined_dataset),
                (alias, joined_dataset, previous_alias, previous_dataset),
            ):
                # Comparing modelled keys must not add joins or check unused fields in the query.
                comparison = ExpandContext(
                    registry=registry,
                    dataset=source_dataset,
                    alias=source_alias,
                    root_alias=source_alias,
                    dialect=ctx.dialect,
                    arguments=ctx.arguments_by_alias[source_alias],
                    used_aliases=set(ctx.used_aliases),
                    trusted=True,
                    expand=ctx.expand,
                )
                for name in parent_dataset.column_names():
                    relationship = parent_dataset.get_column(name)
                    if not isinstance(relationship, Relationship):
                        continue
                    try:
                        target = relationship_target(registry, relationship)
                        cardinality = relationship_cardinality(relationship, target, dialect)
                    except SchemaError:
                        continue
                    values = {
                        name: qualify_key(expr, parent_alias)
                        for name, expr in relationship.key.items()
                    }
                    try:
                        match target:
                            case EntityTarget(entity=entity):
                                source = entity.get_source(source_dataset.name)
                                if source is None:
                                    continue
                                condition = self._entity_join_on(
                                    comparison,
                                    relationship,
                                    entity,
                                    source,
                                    source_dataset,
                                    source_alias,
                                    values,
                                    cardinality,
                                )
                            case DatasetTarget(dataset=target_dataset):
                                if target_dataset.name != source_dataset.name:
                                    continue
                                condition = self._dataset_join_on(
                                    comparison, relationship, target_dataset, source_alias, values
                                )
                            case ConstellationTarget():
                                continue
                    except (ValueError, SchemaError):
                        # A key the query didn't use can only leave its join unverified.
                        condition = None
                    names.add(
                        f"{relationship.dataset.sql(dialect)}.{relationship.name.sql(dialect)}"
                    )
                    sources.add(previous_alias)
                    if (
                        condition is not None
                        and self._join_terms(condition, ctx.dialect) <= actual_terms
                    ):
                        return

        if not names:
            return
        relationship_names = sorted(names)
        description = (
            f"relationship {relationship_names[0]}"
            if len(relationship_names) == 1
            else f"relationships {', '.join(relationship_names)}"
        )
        logger.warning(
            "Join %s -> %s could not be verified as a subset of %s; "
            "results may have missing rows, and repeated ones where not aggregated",
            ", ".join(sorted(sources)),
            alias,
            description,
        )

    def _reject_fanout_aggregate(
        self,
        ctx: ExpandContext,
        aggregate: exp.AggFunc,
        grain_alias: str,
        referenced_aliases: set[str],
        determined_by_grain: dict[str, dict[str, bool]],
    ) -> None:
        """Reject values that are not single-valued at the aggregate grain."""
        determined = determined_by_grain.get(grain_alias)
        if determined is None:
            determined = {grain_alias: True}
            alias = grain_alias
            while (
                parent := ctx.fanout_parents.get(alias) or ctx.fanout_joins.get(alias)
            ) is not None:
                alias = parent
                determined[alias] = True
            determined_by_grain[grain_alias] = determined
        for referenced_alias in referenced_aliases:
            alias = referenced_alias
            path: list[str] = []
            while alias not in determined:
                path.append(alias)
                if alias in ctx.fanout_parents:
                    determined[alias] = False
                    break
                parent = ctx.join_parents.get(alias) or ctx.to_one_joins.get(alias)
                if parent is None:
                    determined[alias] = False
                    break
                alias = parent
            is_determined = determined[alias]
            for path_alias in path:
                determined[path_alias] = is_determined
            if not is_determined:
                self._fail(ctx, "Aggregate crosses a fan-out join", aggregate)

    @staticmethod
    def _context_for_alias(ctx: ExpandContext, alias: str) -> ExpandContext:
        if alias == ctx.alias:
            return ctx
        joined = ctx.datasets_by_alias.get(alias)
        if joined is None:
            return ctx
        return replace(
            ctx,
            registry=joined[0],
            dataset=joined[1],
            alias=alias,
            arguments=ctx.arguments_by_alias[alias],
        )

    def _expand_expr(
        self,
        expr: exp.Expr,
        ctx: ExpandContext,
        source_qualifier: exp.Identifier | None = None,
        *,
        calculation: bool = False,
        agg: bool = False,
        passed_keys: dict[str, exp.Expr] | None = None,
        fill: exp.Ordered | None = None,
        calculation_name: exp.Identifier | None = None,
        row_window: bool = False,
    ) -> exp.Expr:
        """
        Expands `expr`'s fields and paths.

        `passed_keys` are the values of the `:name` placeholders from relationships. `fill` is
        the fill whose key is `expr`, e.g. a calculation's body. `calculation_name` is the
        calculation whose body `expr` is, or with `row_window`, whose window `expr` is.
        """

        def recurse(node: exp.Expr, fill: exp.Ordered | None) -> exp.Expr:
            # A calculation's window is a column of its source, see _row_window, and so is a
            # window inside one, which the layer below computes.
            if (
                calculation_name is not None
                and isinstance(node, exp.Window)
                and not (row_window and node is root)
                and not _in_subquery(node)
                # One written over an aggregate needn't be expanded to tell it isn't.
                and not projection_has_aggregate(node)
                and (column := self._row_window(ctx, node, calculation_name)) is not None
            ):
                return column
            # `AGG(calc) FILTER (WHERE c)` filters every aggregate the calculation has, e.g.
            # `SUM(a) - SUM(b)` becomes `SUM(a) FILTER (WHERE c) - SUM(b) FILTER (WHERE c)`, and
            # an aggregate that already has a FILTER keeps it, ANDed with `c`.
            if isinstance(node, exp.Filter) and isinstance(node.this, exp.Agg):
                aggfunc = recurse(node.this, fill)
                # The condition filtered only a constellation's rows, see _constellation_metric.
                if node.args.get("expression") is None:
                    return aggfunc
                condition = self._expand_expr(
                    node.expression.this,
                    ctx,
                    source_qualifier,
                    calculation=calculation,
                    agg=agg,
                    calculation_name=calculation_name,
                )

                def in_query(inner: exp.Expr) -> bool:
                    """Whether `inner` is in a query of its own, e.g. a metric over no rows."""
                    parent = inner.parent
                    while parent is not None and parent is not aggfunc:
                        if isinstance(parent, exp.Query):
                            return True
                        parent = parent.parent
                    return False

                def filter_aggregate(inner: exp.Expr) -> exp.Expr:
                    if in_query(inner):
                        return inner
                    if isinstance(inner, exp.Filter):
                        both = exp.and_(inner.expression.this, condition)
                        return exp.Filter(this=inner.this, expression=exp.Where(this=both))
                    if isinstance(inner, exp.AggFunc) and not per_argument(inner):
                        return exp.Filter(this=inner, expression=exp.Where(this=condition.copy()))
                    return inner

                return aggfunc.transform(filter_aggregate, copy=False)
            if isinstance(node, exp.Per):
                node.meta[_PER_GRAIN] = [expression.copy() for expression in node.expressions]
                node.set(
                    "expressions",
                    [
                        column
                        for expression in node.expressions
                        for column in self._per_columns(expression, ctx)
                    ],
                )
                return node
            if isinstance(node, exp.Agg):
                match node.this:
                    case exp.Dot() as path:
                        path_ctx = self._context_for_alias(ctx, path.parts[0].name)
                        aggfunc = self._expand_relationship_path(path, path_ctx, agg=True)
                    case exp.Column() as column:
                        column_ctx = self._context_for_alias(ctx, column.table)
                        aggfunc = self._expand_col(column.this, column_ctx, aggregate=node)
                    case _:
                        self._fail(ctx, "Unsupported AGG argument", node)
                if not is_aggregate_expression(aggfunc):
                    self._fail(ctx, "AGG must be used on an aggregate calculation", node)
                return aggfunc
            if isinstance(node, exp.AggFunc) and not is_window_function(node):
                ctx.aggregate_grains[id(node)] = ctx.alias
            if passed_keys and isinstance(node, exp.Placeholder) and node.name in passed_keys:
                return passed_keys[node.name].copy()
            if calculation and isinstance(node, exp.Placeholder):
                parameters = {name.name: name for name in ctx.dataset.parameters}
                resolved = resolve_name(node.name, parameters)
                if resolved is None:
                    dataset = self._sql(ctx, ctx.dataset.name)
                    self._fail(ctx, f"Dataset {dataset} has no parameter {node.name}")
                name = parameters[resolved]
                parameter = ctx.dataset.parameters[name]
                return parameter_value(parameter, argument(ctx.arguments, name)).copy()
            if isinstance(node, exp.Dot | exp.Column) and is_shadowed(node, node.parts[0].name):
                return node
            # Subqueries are expanded first, so inside one only a reference to an outer source is
            # this expansion's, e.g. `universe.customer.birth_year` in a correlated EXISTS. The
            # rest is the subquery's own, e.g. a `sql` dataset's `SELECT name FROM call_topic`.
            if (
                isinstance(node, exp.Dot | exp.Column)
                and _in_subquery(node)
                and not _is_outer_reference(node, ctx, source_qualifier)
            ):
                return node
            # A relationship in a PER, or read by its collapse, is its key, as the PER's own
            # columns are.
            if isinstance(node, exp.Dot | exp.Column) and in_per(node):
                key = self._per_columns(node, ctx, fill)
                if len(key) > 1:
                    self._fail(
                        ctx, "Unsupported query - a composite key cannot be read as a value", node
                    )
                if key[0] is not node:
                    return key[0]
            # A calculation's path from its dataset, e.g. `UPPER(customer.current_address.state)`.
            # A query's paths start at an alias instead, which qualification adds.
            if (
                calculation
                and isinstance(node, exp.Dot | exp.Column)
                and isinstance(ctx.dataset.get_column(path_names(node)[0]), Relationship)
            ):
                return self._expand_path(list(path_names(node)), node, ctx, fill=fill, agg=agg)
            # Only a source's path is: not a field of a struct expression, e.g. `{'n': x}.n`, or of
            # an UNNEST's element, e.g. `h.segment`, nor a qualified function, e.g. `udfs.f(x)`.
            if (
                isinstance(node, exp.Dot)
                and isinstance(node.this, exp.Column | exp.Dot)
                and not isinstance(node.expression, exp.Func)
                and ((head := node.parts[0].name) == ctx.alias or head in ctx.datasets_by_alias)
            ):
                path_ctx = self._context_for_alias(ctx, head)
                return self._expand_relationship_path(node, path_ctx, fill, agg=agg)
            if isinstance(node, exp.Column):
                aggregate = node.find_ancestor(exp.AggFunc)
                if not node.table or node.args["table"] == source_qualifier:
                    return self._expand_col(node.this, ctx, agg=agg, aggregate=aggregate, fill=fill)
                if node.table == ctx.alias or node.table in ctx.datasets_by_alias:
                    column_ctx = self._context_for_alias(ctx, node.table)
                    return self._expand_col(
                        node.this, column_ctx, agg=agg, aggregate=aggregate, fill=fill
                    )
                # A struct column's field, e.g. `payload.a`, reads the column as its source's,
                # so a source that projects a window still carries it. Only in the dataset's
                # own expressions: a query's qualifier is another source's alias.
                struct, *members = path_names(node)
                if (calculation or ctx.physical) and isinstance(
                    ctx.dataset.get_column(struct), Column
                ):
                    value = self._expand_col(struct, ctx, agg=agg)
                    # A mask is an expression, which only parentheses let a field be read from.
                    if not isinstance(value, exp.Column):
                        value = exp.paren(value, copy=False)
                    return exp.Dot.build([value, *(member.copy() for member in members)])
            # The key's path writes the spine, e.g. `sold_date.year WITH FILL`.
            if isinstance(node, exp.Ordered) and node.args.get("with_fill") is not None:
                key = node.this
                # In place, so a PER's key is still in the PER.
                expanded = key.transform(
                    lambda n: expand(n, node if n is key else None), copy=False
                )
                # A new node, so transform doesn't expand the key again.
                return exp.Ordered(**{**node.args, "this": expanded})
            # A new node, so transform doesn't expand the select again. The expression is a copy,
            # so its own source isn't a subquery's.
            if (
                isinstance(node, exp.Select)
                and (unnested := _unnested_path(node)) is not None
                and not is_shadowed(unnested, unnested.parts[0].name)
            ):
                return self._unnest_query(node, unnested, ctx)
            return node

        def expand(node: exp.Expr, fill: exp.Ordered | None = None) -> exp.Expr:
            expanded = recurse(node, fill)
            if expanded is node or isinstance(node, exp.Ordered | exp.Query):
                return expanded
            # A field a constellation permission's condition reads is still the permission's
            # once expanded, so expand_per can tell its condition from the query's.
            if node.meta.get(TRUSTED):
                trust(expanded)
            # A struct's field binds tighter than any operator, but sqlglot keeps the
            # parentheses around a Dot.
            if isinstance(expanded, exp.Dot):
                return expanded

            # Like SQLGlot alias expansion, preserve grouping (c * 2 -> (a + b) * 2)
            # and let its simplifier remove parentheses that the surrounding SQL doesn't need.
            wrapped = node.replace(exp.paren(expanded, copy=False))
            return simplify_parens(wrapped, ctx.dialect)

        root = expr.copy()
        if calculation:
            _qualify_subquery_fields(root, ctx)
        key = root.unalias()
        return root.transform(lambda n: expand(n, fill if n is key else None), copy=False)

    @staticmethod
    def _sql(ctx: ExpandContext, name: exp.Expr) -> str:
        return name.sql(ctx.registry.dialect)

    def _expand_col(
        self,
        name: exp.Identifier,
        ctx: ExpandContext,
        *,
        agg: bool = False,
        aggregate: exp.AggFunc | None = None,
        fill: exp.Ordered | None = None,
    ) -> exp.Expr:
        field = self._get_field(ctx, ctx.dataset, name, ctx.alias)

        if not field and self.strict:
            dataset = self._sql(ctx, ctx.dataset.name)
            self._fail(ctx, f"Unknown field of dataset: {dataset}.{self._sql(ctx, name)}")

        if isinstance(field, Column):
            return self._column_value(ctx, ctx.dataset, field, ctx.alias)
        if isinstance(field, Calculation):
            if not self._validate_aggregate(ctx, field.expr, agg=agg, aggregate=aggregate):
                return exp.null()
            expanded = self._calculation_value(ctx, ctx.dataset, field, ctx.alias, fill=fill)
            if not self._validate_aggregate(ctx, expanded, agg=agg, aggregate=aggregate):
                return exp.null()
            return expanded
        if isinstance(field, Relationship):
            return self._relationship_value(ctx, field, ctx.dataset, ctx.alias, agg=agg)
        if field is None:
            return exp.column(col=name, table=ctx.alias)
        self._fail(ctx, f"Unknown field type: {type(field).__name__}")

    def _per_columns(
        self, expression: exp.Expr, ctx: ExpandContext, fill: exp.Ordered | None = None
    ) -> list[exp.Expr]:
        """
        The columns a PER expression adds to the grain: a relationship, bare or at the end of
        a path, stands for its key, e.g. PER (customer) groups by ss_customer_sk.
        """
        parts = list(path_names(expression)) if isinstance(expression, exp.Column | exp.Dot) else []
        if parts and (parts[0].name == ctx.alias or parts[0].name in ctx.datasets_by_alias):
            ctx, parts = self._context_for_alias(ctx, parts[0].name), parts[1:]
        if parts and isinstance(ctx.dataset.get_column(parts[0]), Relationship):
            expanded = self._expand_path(parts, expression, ctx, key=True, fill=fill)
            return (
                cast(list[exp.Expr], expanded.expressions)
                if isinstance(expanded, exp.Tuple)
                else [expanded]
            )
        return [expression]

    def _expand_relationship_path(
        self,
        dot: exp.Dot,
        ctx: ExpandContext,
        fill: exp.Ordered | None = None,
        *,
        agg: bool = False,
    ) -> exp.Expr:
        head, *tail = path_names(dot)
        if head.name != ctx.alias:
            self._fail(ctx, "Unsupported relationship path", dot)
        return self._expand_path(tail, dot, ctx, fill=fill, agg=agg, from_source=head)

    def _expand_path(
        self,
        parts: list[exp.Identifier],
        expr: exp.Expr,
        ctx: ExpandContext,
        key: bool = False,
        fill: exp.Ordered | None = None,
        *,
        agg: bool = False,
        from_source: exp.Identifier | None = None,
    ) -> exp.Expr:
        """`from_source` is the query's source the path starts at, e.g. `c` in `c.activity.m`."""
        # The walk alternates namespaces: a segment resolves against a dataset's
        # fields, or while a relationship is pending, against that entity's
        # attributes, whose source-qualified expressions continue the walk.
        dataset = ctx.dataset
        dataset_alias = ctx.alias
        relationship: Relationship | None = None
        entity: EntityProxy | None = None
        cardinality = Cardinality.MANY_TO_ONE
        remaining = deque(parts)
        while remaining:
            name = remaining.popleft()
            if relationship is None or entity is None:
                match self._get_field(ctx, dataset, name, dataset_alias):
                    case Relationship() as field:
                        if not remaining:
                            bare = self._relationship_value(
                                ctx, field, dataset, dataset_alias, agg=agg
                            )
                            if not key:
                                return bare
                            # A key is its STRUCT's fields, as GROUP BY takes, see expand_structs.
                            if (struct := bare.meta.get(STRUCT)) is not None:
                                return exp.Tuple(
                                    expressions=[
                                        p.expression.copy()
                                        for p in struct.expressions
                                        if p.expression.find(exp.Column)
                                    ]
                                )
                            bare_target, _ = self._relationship_target(ctx, field)
                            self._fail(
                                ctx,
                                bare_relationship_error(expr, bare_target, ctx.registry.dialect),
                            )
                        match self._relationship_target(ctx, field):
                            case EntityTarget(entity=target_entity), target_cardinality:
                                self._reach_entity(ctx, target_entity)
                                relationship, entity = field, target_entity
                                cardinality = target_cardinality
                            case ConstellationTarget(constellation=constellation), _:
                                return self._constellation_metric(
                                    ctx,
                                    field,
                                    constellation,
                                    list(remaining),
                                    expr,
                                    dataset_alias,
                                    agg=agg,
                                    from_source=from_source if dataset_alias == ctx.alias else None,
                                )
                            case DatasetTarget(dataset=target), cardinality:
                                # If a row always matches, its key field is our key value: no
                                # join. Otherwise join, so it's NULL when no row matches.
                                if (
                                    cardinality is Cardinality.MANY_TO_ONE
                                    and field.always_matches
                                    and len(remaining) == 1
                                    and remaining[0] in field.key
                                    and target.get_column(remaining[0]) is not None
                                ):
                                    value = self._relationship_key_value(
                                        ctx,
                                        field,
                                        DatasetTarget(target),
                                        remaining[0],
                                        dataset,
                                        dataset_alias,
                                        physical=False,
                                    )
                                    # Like a foreign key, a key with a NULL part matches nothing.
                                    if value is not None:
                                        value = self._unless_key_has_null(
                                            ctx, field, target, value, dataset, dataset_alias
                                        )
                                    # Read without a join, but filled from the target.
                                    if fill is not None:
                                        self._spine(
                                            fill,
                                            ctx,
                                            target,
                                            self._join_alias_for_path(
                                                ctx, dataset_alias, field.name, target.name
                                            ),
                                            exp.column(remaining[0]),
                                        )
                                    return exp.null() if value is None else value
                                dataset_alias = self._register_dataset_join(
                                    ctx, field, target, cardinality, dataset, dataset_alias
                                )
                                dataset = target
                    case Column() as column:
                        if remaining:
                            self._fail(ctx, "Unsupported relationship path", expr)
                        if fill is not None and dataset_alias != ctx.alias:
                            self._spine(fill, ctx, dataset, dataset_alias, exp.column(name))
                        return self._column_value(ctx, dataset, column, dataset_alias)
                    case Calculation(expr=exp.Column() | exp.Dot() as path) if remaining:
                        # A calculation that is a path continues as it, e.g. to a relationship.
                        remaining.extendleft(reversed(path_names(path)))
                    case Calculation() as calc:
                        # As a field of the query's own dataset, see _expand_col.
                        if not agg and projection_has_aggregate(calc.expr):
                            return exp.null()
                        # Unless joined, the body is the key, e.g. `sold_date.year`.
                        if fill is not None and dataset_alias != ctx.alias:
                            self._spine(fill, ctx, dataset, dataset_alias, exp.column(name))
                            fill = None
                        value = self._calculation_value(
                            ctx, dataset, calc, dataset_alias, fill=fill
                        )
                        return exp.null() if not agg and projection_has_aggregate(value) else value
                    case _:
                        self._fail(ctx, "Unsupported relationship path", expr)
                continue
            # An entity's key needs no join, matching or not: an entity is its key. A one-to-many
            # relationship's rows still need the join.
            if name in relationship.key and cardinality is Cardinality.MANY_TO_ONE:
                if remaining:
                    self._fail(ctx, "Unsupported relationship path", expr)
                # An optional key the relationship leaves unbound reads as NULL.
                value = self._relationship_key_value(
                    ctx,
                    relationship,
                    EntityTarget(entity),
                    name,
                    dataset,
                    dataset_alias,
                    physical=False,
                )
                return exp.null() if value is None else value
            attribute = self._get_attribute(ctx, entity, name)
            if attribute is None:
                entity_name = self._sql(ctx, entity.name)
                message = f"Unknown attribute: {entity_name}.{self._sql(ctx, name)}"
                if keys := key_names(entity):
                    key_list = ", ".join(self._sql(ctx, key) for key in keys)
                    message += f"; the key of {entity_name} is {key_list}"
                self._fail(ctx, message)
            permission = (
                self._permission(ctx, attribute.permissions)
                if attribute.id not in ctx.unmasked and not remaining and not ctx.trusted
                else None
            )
            if permission is not None and permission.mask is not None:
                unmasked_ctx = replace(ctx, unmasked=ctx.unmasked | {attribute.id})
                value = self._expand_path(parts, expr, unmasked_ctx, key, agg=agg)
                return apply_mask(permission.mask, attribute.name, value)
            attr_expr = attribute.expr
            if isinstance(attr_expr, exp.Column | exp.Dot):
                if len(attr_expr.parts) < 2:
                    self._fail(ctx, "Unsupported attribute expression", attr_expr)
                source, attr_path = self._attribute_source(ctx, entity, attr_expr)
                dataset_alias = self._register_join(
                    ctx, relationship, entity, cardinality, source, dataset, dataset_alias
                )
                relationship, entity = None, None
                dataset = self._dataset_for(ctx, source.dataset)
                remaining.extendleft(reversed(attr_path))
                continue
            # A general expression over one source dataset's columns.
            source = self._single_source(ctx, entity, attr_expr, "Unsupported attribute expression")
            if remaining:
                self._fail(ctx, "Unsupported relationship path", expr)
            join_alias = self._register_join(
                ctx, relationship, entity, cardinality, source, dataset, dataset_alias
            )
            source_dataset = self._dataset_for(ctx, source.dataset)
            if fill is not None:
                self._spine(fill, ctx, source_dataset, join_alias, attr_expr, source.dataset.this)
            value = self._expand_expr(
                attr_expr,
                replace(ctx, dataset=source_dataset, alias=join_alias),
                source_qualifier=source.dataset.this,
                agg=True,
            )
            typed_as_field(value, attribute.id, attr_expr, ctx.registry)
            # Whole, as a calculation is: e.g. COALESCE would turn a NULL inner field into 0.
            return exp.null() if not agg and projection_has_aggregate(value) else value
        self._fail(ctx, "Unsupported relationship path", expr)

    def _validate_aggregate(
        self, ctx: ExpandContext, expr: exp.Expr, *, agg: bool, aggregate: exp.AggFunc | None
    ) -> bool:
        if agg or not projection_has_aggregate(expr):
            return True
        if aggregate is not None and not isinstance(aggregate, exp.Agg):
            self._fail(ctx, "Only AGG can aggregate an aggregate calculation", aggregate)
        return aggregate is not None

    def _relationship_value(
        self,
        ctx: ExpandContext,
        relationship: Relationship,
        dataset: DatasetProxy,
        alias: str,
        *,
        agg: bool,
    ) -> exp.Expr:
        """
        A relationship read as a value: its target's key, as a STRUCT, e.g. `{'id': customer_id}`.
        It's built from the values the key binds, so it needs no join, unless the relationship
        binds another key than the one it gives. Like a foreign key, it's NULL when a key part is.

        NULL where it would need a join: one-to-many, or a key read through another relationship.
        Or where it would need what the dataset was reached with: a key read from a placeholder.
        """
        target, cardinality = self._relationship_target(ctx, relationship)
        if cardinality is Cardinality.ONE_TO_MANY or any(
            _reads_relationship(dataset, expr) or expr.find(exp.Placeholder)
            for expr in relationship.key.values()
        ):
            return exp.null()
        joined_ctx = None
        match target:
            case EntityTarget(entity=entity):
                names = list(entity.key)
                compared = key_names(entity)
            case DatasetTarget(dataset=target_dataset):
                # Every relationship to the target gives its key, so a reference to one row is the
                # same value.
                key = first_key(target_dataset)
                names = list(key.fields()) if key else []
                compared = [name for name in names if target_dataset.get_column(name) is not None]
                if names and not all(name in relationship.key for name in names):
                    # A key the relationship doesn't bind needs a join.
                    joined = self._register_dataset_join(
                        ctx, relationship, target_dataset, cardinality, dataset, alias
                    )
                    joined_ctx = replace(ctx, dataset=target_dataset, alias=joined)
        # A key of only conditions has no fields to be.
        if not names:
            return exp.null()
        # The target's row includes its key, so it types the fields.
        row = dataset.get_column_type(relationship.name)
        types = {
            column.this: column.args["kind"]
            for column in row.expressions
            if isinstance(column, exp.ColumnDef)
            and not column.args["kind"].is_type(exp.DType.UNKNOWN)
        }
        parts: dict[exp.Identifier, exp.Expr] = {}
        for name in names:
            # NULL for a key the relationship doesn't bind, so the shape matches the target's key.
            value: exp.Expr = exp.null()
            if joined_ctx is not None:
                value = self._expand_col(name, joined_ctx)
            elif name in relationship.key:
                value = (
                    self._relationship_key_value(
                        ctx, relationship, target, name, dataset, alias, physical=False
                    )
                    or value
                )
            if isinstance(value, exp.Null) and name in types:
                value = exp.cast(value, types[name].copy())
            parts[name] = value
        struct = key_struct(parts, types)
        if joined_ctx is None:
            compared = [name for name in compared if name in relationship.key]
        if not compared:
            struct.meta[STRUCT] = struct.copy()
            return _named(struct, relationship.name)
        matched = exp.and_(
            *(exp.Not(this=exp.Is(this=parts[n].copy(), expression=exp.null())) for n in compared),
            copy=False,
        )
        value = exp.case().when(matched, struct)
        # So expand_structs finds the fields without picking apart the CASE. They're NULL when
        # the value is, so a sale with only some key parts NULL groups with the other NULLs.
        fields = struct.copy()
        if len(parts) > 1:
            for prop in fields.expressions:
                prop.set("expression", exp.case().when(matched.copy(), prop.expression))
        value.meta[STRUCT] = fields
        return _named(value, relationship.name)

    def _constellation_metric(
        self,
        ctx: ExpandContext,
        relationship: Relationship,
        constellation: ConstellationProxy,
        remaining: list[exp.Identifier],
        expr: exp.Expr,
        alias: str,
        *,
        agg: bool,
        from_source: exp.Identifier | None,
    ) -> exp.Expr:
        """
        A metric of `constellation` read through `relationship`, a one-to-many relationship to the
        constellation's rows whose roles match the values it binds, e.g. for `activity` binding
        universe's `customer` role to `c_customer_sk`:

        - `AGG(c.activity.store_sales_amount)` is the metric over the constellation's rows matching
          any of a group's rows, each counted once, so a ratio is over the group's rows together.
          See _grouped_constellation_join. For each customer, group by its key.
        - `AGG(c.activity.m) FILTER (WHERE c)` reads it over the rows where `c` holds: a
          condition on the relationship's roles, e.g. `activity.transaction_date.year = 2002`,
          filters the constellation's rows, and any other the group's rows.
        - `AVG(AGG(c.activity.m) PER (c.c_customer_sk))` reads it for each group of the PER's
          grain, here each customer of a group.
        - `c.activity.store_sales_amount` is NULL, as a calculation with an aggregate is outside
          AGG.
        """
        names = path_names(expr) if isinstance(expr, exp.Column | exp.Dot) else ()
        prefix = names[: len(names) - len(remaining)]
        written = ".".join(name.sql(ctx.dialect) for name in prefix)
        target = self._sql(ctx, constellation.name)
        member = constellation.get_column(remaining[0])
        if not isinstance(member, Metric) or len(remaining) > 1:
            fact = exp.table_(remaining[0].copy(), db=constellation.name.args["db"].copy())
            if isinstance(member, Role):
                kind = "roles"
            elif len(remaining) > 1 and constellation.get_fact(fact) is not None:
                kind = "facts' fields"
            else:
                self._fail(ctx, f"Unknown metric of constellation {target}", expr)
            if agg or expr.find_ancestor(exp.AggFunc) is not None:
                self._fail(
                    ctx,
                    f"Unsupported query - aggregating the {kind} of a constellation read through "
                    "a relationship is not supported yet, read one of its metrics",
                    expr,
                )
            self._fail(
                ctx,
                f"Unsupported query - {written} is a one-to-many relationship to the "
                f"constellation {target}, so its {kind} have many values for each row: read one "
                f"of its metrics, e.g. {written}.<metric>",
                expr,
            )
        if not agg:
            return exp.null()
        # `AGG(...) FILTER (WHERE c)` filters the rows, in a join of its own.
        aggregate = expr.find_ancestor(exp.Agg)
        filtered = (
            aggregate.parent
            if aggregate is not None
            and isinstance(aggregate.parent, exp.Filter)
            and aggregate.parent.this is aggregate
            else None
        )
        condition = filtered.expression.this if filtered is not None else None
        rows_condition, roles_condition = self._split_filter(ctx, condition, prefix)
        # `AGG(...) OVER (...)` reads the metric over each row's window, not its group, which the
        # join doesn't compute. A window over its value, e.g. `SUM(AGG(...)) OVER ()`, is fine.
        windowed = filtered or aggregate
        if windowed is not None and isinstance(windowed.parent, exp.Window):
            self._fail(
                ctx,
                "Unsupported query - AGG OVER a window of a metric read through a relationship "
                "to a constellation is not supported yet",
                expr,
            )
        if filtered is not None:
            # The rest of the FILTER filters the aggregates of the query's own rows, see recurse.
            filtered.set(
                "expression", exp.Where(this=rows_condition) if rows_condition is not None else None
            )
        grain = _per_grain(windowed)
        key = (alias, relationship.name, condition, grain)
        joined = ctx.constellation_joins.get(key)
        if joined is None:
            if from_source is None:
                self._fail(
                    ctx,
                    "Unsupported query - AGG of a metric read through a relationship to a "
                    "constellation is only supported on the query's own sources, not yet "
                    "through a path or in a calculation",
                    expr,
                )
            joined = self._grouped_constellation_join(
                ctx, relationship, constellation, from_source, alias, rows_condition, grain
            )
            if roles_condition is not None:
                # The roles' paths, e.g. `transaction_date.year`, on the constellation's alias.
                joined.query.where(
                    roles_condition.transform(
                        lambda node: (
                            column_path(exp.to_identifier(joined.alias), *path_names(node))
                            if isinstance(node, exp.Column | exp.Dot) and node.meta.get(_ROLE_PATH)
                            else node
                        )
                    ),
                    copy=False,
                )
            ctx.constellation_joins[key] = joined
        if (name := joined.metrics.get(member.name)) is None:
            taken = {projection.alias_or_name for projection in joined.query.expressions}
            name = joined.metrics[member.name] = internal_alias(taken, member.name.name)
            metric = exp.Agg(this=exp.column(member.name.copy(), joined.alias))
            joined.query.select(exp.alias_(metric, name), copy=False)
        # A metric has one value for each group, which every row of the group reads, and is
        # NULL for a group the constellation has no rows for.
        value = exp.Max(this=exp.column(name, joined.alias))
        value.meta[_JOINED_ROWS] = True
        if joined.grouped:
            return value
        # Without groups, a query over no rows still has a row, and none to read the metric
        # from: it's the metric over no rows, as it is read directly, e.g. 0 for a COUNT.
        empty = exp.select(
            exp.alias_(exp.Agg(this=exp.column(member.name.copy(), "_empty")), name), copy=False
        ).from_(self._constellation_table(ctx, constellation, "_empty", alias), copy=False)
        over_no_rows = ctx.expand(empty.where(exp.false(), copy=False)).subquery(copy=False)
        rows = exp.Count(this=exp.Star())
        rows.meta[_JOINED_ROWS] = True
        return exp.case().when(rows.eq(0), over_no_rows).else_(value)

    def _split_filter(
        self,
        ctx: ExpandContext,
        condition: exp.Expr | None,
        prefix: Sequence[exp.Identifier],
    ) -> tuple[exp.Expr | None, exp.Expr | None]:
        """
        A FILTER's `condition` on the query's rows, and on the roles of the constellation that
        `prefix`, a relationship's path, reads, e.g. `customers.activity.transaction_date.year`,
        whose paths it marks, relative to the constellation, e.g. `transaction_date.year`.
        """
        if condition is None:
            return None, None
        rows: list[exp.Expr] = []
        roles: list[exp.Expr] = []
        for conjunct in (c.copy() for c in conjuncts(condition)):
            references = [
                ref
                for ref in column_references(conjunct)
                if not is_shadowed(ref, ref.parts[0].name)
            ]
            role_paths = [ref for ref in references if _starts_with(path_names(ref), prefix)]
            if not role_paths:
                rows.append(conjunct)
                continue
            if len(role_paths) != len(references):
                self._fail(
                    ctx,
                    "Unsupported query - a FILTER condition that reads both the roles of a "
                    "constellation read through a relationship and the query's rows is not "
                    "supported yet",
                    conjunct,
                )
            marked = conjunct
            for ref in role_paths:
                path = column_path(*(name.copy() for name in path_names(ref)[len(prefix) :]))
                path.meta[_ROLE_PATH] = True
                if ref is conjunct:
                    marked = path
                else:
                    ref.replace(path)
            roles.append(marked)
        return (
            exp.and_(*rows, copy=False) if rows else None,
            exp.and_(*roles, copy=False) if roles else None,
        )

    def _bound_roles(
        self, ctx: ExpandContext, relationship: Relationship, constellation: ConstellationProxy
    ) -> list[tuple[exp.Identifier, ...]]:
        """
        The path of each role `relationship` binds, in its key's order, e.g. `customer.sk`: a
        role that references an entity or a dataset is bound to its key.
        """
        where = f"{self._sql(ctx, relationship.dataset)}.{self._sql(ctx, relationship.name)}"
        paths: list[tuple[exp.Identifier, ...]] = []
        for name in relationship.key:
            role = constellation.get_column(name)
            parts = [(role.name if role is not None else name).copy()]
            target = ref_target(self._role_type(ctx, role)) if role is not None else None
            if target is not None:
                target = in_namespace(target, constellation.name.args["db"])
                keys: list[exp.Identifier] = []
                if (entity := ctx.registry.get_entity(target)) is not None:
                    keys = key_names(entity)
                elif (
                    referenced := ctx.registry.get_dataset(target)
                ) is not None and referenced.primary_key:
                    keys = list(referenced.primary_key.fields())
                if len(keys) != 1:
                    self._fail(
                        ctx,
                        f"Relationship {where} binds the role {self._sql(ctx, name)}, which "
                        f"references {self._sql(ctx, target)}: binding a role whose target's key "
                        "isn't one field is not supported yet",
                    )
                parts.append(keys[0].copy())
            paths.append(tuple(parts))
        return paths

    @staticmethod
    def _role_type(ctx: ExpandContext, role: Metric | Role) -> exp.DataType | None:
        """`role`'s declared type, else the one inferred from its facts, e.g. a REF."""
        if role.datatype is not None:
            return role.datatype
        resolved = ctx.registry.get_objects([role.id], include_resolved_types=True).get(role.id)
        text = getattr(resolved, "resolved_datatype", None)
        return exp.DataType.build(text, dialect=ctx.registry.dialect) if text else None

    @staticmethod
    def _constellation_table(
        ctx: ExpandContext, constellation: ConstellationProxy, alias: str, parent: str
    ) -> exp.Table:
        """
        `constellation` as `alias`, in the catalog of the source `parent` whose it is, and with
        its arguments, as every dataset its relationships reach is read.
        """
        name = constellation.name
        table = exp.table_(
            name.this.copy(),
            db=name.args["db"].copy(),
            catalog=catalog.copy() if (catalog := ctx.catalogs.get(parent)) else None,
        )
        table.set("alias", exp.TableAlias(this=exp.to_identifier(alias)))
        if ctx.arguments:
            table.meta[TABLE_ARGUMENTS] = ctx.arguments
        return table

    def _grouped_constellation_join(
        self,
        ctx: ExpandContext,
        relationship: Relationship,
        constellation: ConstellationProxy,
        source: exp.Identifier,
        parent: str,
        condition: exp.Expr | None,
        grain: tuple[exp.Expr, ...],
    ) -> ConstellationJoin:
        """
        The join of a constellation's metrics for each of the query's groups, over the
        constellation's rows whose roles match the values `relationship` binds in any of the
        group's rows, read from the query's `source`. `grain`, the expressions of the PERs the
        metric is read in, groups too. The query of the constellation joins the groups and
        values of the rows the query reads, after its joins and WHERE, e.g.

            LEFT JOIN (
              SELECT _rows._group AS _group, AGG(activity.m) AS m
              FROM universe AS activity JOIN (
                SELECT c.c_birth_year AS _group, c.c_customer_sk AS _customer FROM customers AS c
                GROUP BY c.c_birth_year, c.c_customer_sk
              ) AS _rows ON activity.customer.sk = _rows._customer
              GROUP BY _rows._group
            ) AS activity_by_group ON c.c_birth_year IS NOT DISTINCT FROM activity_by_group._group

        which counts each of the constellation's rows once for each group it matches. The rows
        are written as the query is, so the planner expands them with the query of the
        constellation. `condition`, an AGG's FILTER, filters them too. `parent` is the alias of
        the query's source whose relationship it is.
        """
        query = ctx.query
        assert query is not None
        alias = internal_alias(ctx.used_aliases, f"{relationship.name.name}_by_group")
        ctx.join_parents[alias] = ctx.root_alias
        groups = tuple(dict.fromkeys((*self._query_groups(ctx, query), *grain)))
        for group in groups:
            # The query and the rows each evaluate it, to values that never match.
            if group.find(*_VOLATILE) is not None:
                self._fail(
                    ctx,
                    "Unsupported query - grouping by an expression whose value differs each time "
                    "it's evaluated, with AGG of a metric read through a relationship to a "
                    "constellation, is not supported yet",
                    group,
                )
        where = f"{self._sql(ctx, relationship.dataset)}.{self._sql(ctx, relationship.name)}"
        values: list[exp.Expr] = []
        for key_expr in relationship.key.values():
            if key_expr.find(exp.Placeholder) is not None:
                self._fail(
                    ctx,
                    f"Relationship {where} passes on a key to a constellation, which AGG doesn't "
                    "support yet",
                    key_expr,
                )
            values.append(
                key_expr.transform(
                    lambda node: (
                        column_path(source.copy(), *path_names(node))
                        if isinstance(node, exp.Column)
                        else node
                    )
                )
            )
        taken: set[str] = set()
        group_names = [internal_alias(taken, "_group") for _ in groups]
        value_names = [internal_alias(taken, f"_{name.name}") for name in relationship.key]
        rows = exp.select(
            *(
                exp.alias_(group.copy(), name)
                for group, name in zip(groups, group_names, strict=True)
            ),
            *(exp.alias_(value, name) for value, name in zip(values, value_names, strict=True)),
            copy=False,
        ).from_(query.args["from_"].copy(), copy=False)
        rows.set("joins", [join.copy() for join in query.args.get("joins") or []])
        conditions = [
            c.copy() for c in (query.args.get("where") and query.args["where"].this, condition) if c
        ]
        if conditions:
            rows.where(*conditions, copy=False)
        if groups or values:
            rows.set(
                "group",
                exp.Group(
                    expressions=[*(group.copy() for group in groups), *(v.copy() for v in values)]
                ),
            )
        else:
            # A relationship binding no roles matches every row, if the query has any.
            rows.select(exp.alias_(exp.Literal.number(1), "_row"), copy=False).limit(1, copy=False)
        # The CTEs the rows read, which the planner expands them with.
        if ctes := _ctes_read(rows, query):
            rows.set("with_", exp.With(expressions=ctes))
        rows_alias = "_rows"
        matches = [
            exp.EQ(
                this=column_path(exp.to_identifier(alias), *path),
                expression=exp.column(name, rows_alias),
            )
            for path, name in zip(
                self._bound_roles(ctx, relationship, constellation), value_names, strict=True
            )
        ]
        rows_join = exp.Join(
            this=rows.subquery(rows_alias, copy=False),
            on=exp.and_(*matches, copy=False) if matches else exp.true(),
            kind="INNER",
        )
        # Each of the rows is a group and the values it binds, which a row matches at most once.
        rows_join.meta[TO_ONE] = True
        constellation_query = exp.select(
            *(exp.alias_(exp.column(name, rows_alias), name) for name in group_names), copy=False
        ).from_(self._constellation_table(ctx, constellation, alias, parent), copy=False)
        constellation_query.append("joins", rows_join)
        if groups:
            constellation_query.set(
                "group",
                exp.Group(expressions=[exp.column(name, rows_alias) for name in group_names]),
            )
        # A NULL group is a group, so it's matched with IS NOT DISTINCT FROM.
        on = [
            exp.NullSafeEQ(this=self._expand_expr(group, ctx), expression=exp.column(name, alias))
            for group, name in zip(groups, group_names, strict=True)
        ]
        return self._constellation_join(constellation_query, alias, on, grouped=bool(groups))

    def _query_groups(self, ctx: ExpandContext, query: exp.Select) -> tuple[exp.Expr, ...]:
        """The GROUP BY expressions of the query as written, or none."""
        if not isinstance(group := query.args.get("group"), exp.Group):
            return ()
        grouping_sets = normalize_group(group)
        if len(grouping_sets) != 1:
            self._fail(
                ctx,
                "Unsupported query - GROUPING SETS, CUBE and ROLLUP with AGG of a metric read "
                "through a relationship are not supported yet",
            )
        groupings = grouping_sets[0]
        if group.args.get("all") and not groupings:
            groupings = tuple(query.expressions[i].unalias() for i in group_all_keys(query))
        return tuple(dict.fromkeys(groupings))

    @staticmethod
    def _constellation_join(
        query: exp.Select, alias: str, on: Sequence[exp.Expr], *, grouped: bool
    ) -> ConstellationJoin:
        join = exp.Join(
            this=query.subquery(alias, copy=False),
            on=exp.and_(*on, copy=False) if on else exp.true(),
            side="LEFT",
        )
        return ConstellationJoin(join=join, query=query, grouped=grouped)

    def _column_value(
        self, ctx: ExpandContext, dataset: DatasetProxy, column: Column, alias: str
    ) -> exp.Expr:
        mask = self._mask(ctx, dataset, column, alias)
        value = self._physical_column(column.name, alias, column.datatype) if mask is None else mask
        return _named(value, column.name)

    def _calculation_value(
        self,
        ctx: ExpandContext,
        dataset: DatasetProxy,
        calculation: Calculation,
        alias: str,
        fill: exp.Ordered | None = None,
    ) -> exp.Expr:
        mask = self._mask(ctx, dataset, calculation, alias)
        if mask is not None:
            return _named(mask, calculation.name)
        source_ctx = replace(ctx, dataset=dataset, alias=alias)
        value = self._expand_expr(
            calculation.expr,
            source_ctx,
            calculation=True,
            agg=True,
            fill=fill,
            calculation_name=calculation.name,
        )
        typed_as_field(value, calculation.id, calculation.expr, ctx.registry)
        return _named(value, calculation.name)

    def _filters_by_aggregates(self, ctx: ExpandContext, alias: str) -> bool:
        """Whether the caller's permission filters the source at `alias` by aggregated results."""
        return ctx.guard is not None and (
            alias in ctx.group_filtered
            or self._permission_having(ctx, self._dataset_at(ctx, alias), alias) is not None
        )

    def _check_row_access(self, ctx: ExpandContext, alias: str) -> None:
        if self._filters_by_aggregates(ctx, alias):
            dataset = self._sql(ctx, self._dataset_at(ctx, alias).name)
            # The caller's permission decides it, so a star leaves the field out.
            raise Denied(
                f"Unsupported query - a row-level window can't read {dataset} "
                "because its permission filters by aggregated results"
            )

    def _row_window(
        self, ctx: ExpandContext, window: exp.Window, name: exp.Identifier
    ) -> exp.Column | None:
        """
        The column of its source that `window`, of the calculation `name`, is. A window runs over
        its dataset's own rows, before a query filters, joins or groups them, so the source
        computes it, see _with_windows. None if it reads an aggregate, e.g.
        `LAG(AGG(revenue)) OVER (...)`, which runs over the query's groups.
        """
        windows = ctx.windows.get(ctx.alias)
        if windows is None:
            own = ExpandContext(
                registry=ctx.registry,
                dataset=ctx.dataset,
                alias=ctx.alias,
                root_alias=ctx.alias,
                expand=ctx.expand,
                used_aliases={ctx.alias},
                dialect=ctx.dialect,
                arguments=ctx.arguments,
                guard=ctx.guard,
                warehouse=ctx.warehouse,
                governed=ctx.governed & {ctx.alias},
                # So a key the source was reached with is still the query's, which _check_reads
                # finds, rather than one it was never given.
                reached_with={
                    alias: keys for alias, keys in ctx.reached_with.items() if alias == ctx.alias
                },
            )
            # A window reads another of the source's as its column too, from the layer below.
            windows = own.windows[ctx.alias] = _RowWindows(own)
        reader = replace(
            windows.ctx,
            trusted=ctx.trusted,
            unmasked=ctx.unmasked,
            physical=ctx.physical,
        )
        value = self._expand_expr(
            window, reader, calculation=True, agg=True, calculation_name=name, row_window=True
        )
        # A field in the arguments or ordering can itself expand to an aggregate.
        if projection_has_aggregate(value):
            return None
        dataset = self._sql(ctx, ctx.dataset.name)
        if any(
            isinstance(p, exp.PartitionByExcluding) for p in value.args.get("partition_by") or []
        ):
            self._fail(
                ctx,
                f"Unsupported query - a window of {dataset} runs over its own rows, "
                "before any GROUP BY, so it can't PARTITION BY EXCLUDING: list its PARTITION BY",
                value,
            )
        for inner in find_all_in_scope(value, exp.Window):
            if inner is not value:
                self._fail(
                    ctx,
                    f"Unsupported query - a window of {dataset} runs over its own rows, "
                    f"so it can't read {inner.sql(ctx.dialect)}, which runs over the query's rows",
                    value,
                )
        ctx.windows[ctx.alias] = windows
        column = windows.columns.get(value)
        if column is None:
            # Unquoted, as no column a query reads is, so until _name_windows names it no rule
            # takes it for a column of the same name.
            taken = {other.name.lower() for other in windows.columns.values()}
            column = reserve_name(exp.to_identifier(f"_{name.name}", quoted=False), taken)
            column.meta[_WINDOW] = column.name.lower()
            windows.columns[value] = column
        return exp.column(column.copy(), table=ctx.alias)

    @staticmethod
    def _name_windows(ctx: ExpandContext, scan: exp.Select) -> dict[str, list[exp.Column]]:
        """
        The columns `scan` reads of each source whose row-level windows it reads. Names those
        windows' columns as the source's subquery will compute them: unlike any column it
        carries, e.g. a warehouse column the dataset doesn't declare.
        """
        read: dict[str, list[exp.Column]] = {
            alias: [] for alias in _scan_sources(scan) if alias in ctx.windows
        }
        if not read:
            return read
        # Depth first, so the source computes its windows in the order the query reads them.
        for node in scan.find_all(exp.Column, bfs=False):
            if (
                node.table in read
                and isinstance(node.this, exp.Identifier)
                and not is_shadowed(node, node.table, scan)
            ):
                read[node.table].append(node)
        read = {alias: columns for alias, columns in read.items() if any(map(_is_window, columns))}
        for alias, columns in read.items():
            windows = ctx.windows[alias]
            own = windows.ctx
            computed = _windows_read(windows, columns)
            carried = _carried(own, columns, computed.values())
            # A fan-out's key is read after this.
            taken = _grain_names(own.dataset)
            taken.update(column.name.lower() for column in carried if not _is_window(column))
            taken.update(name.name.lower() for name in windows.names.values())
            written = {name.meta[_WINDOW]: name for name in windows.columns.values()}
            for key in sorted(computed.keys() - windows.names.keys()):
                name = reserve_name(exp.to_identifier(written[key].name, quoted=True), taken)
                name.meta[_WINDOW] = key
                windows.names[key] = name
            for column in columns:
                if _is_window(column):
                    column.set("this", windows.names[column.this.meta[_WINDOW]].copy())
        return read

    def _with_windows(
        self,
        ctx: ExpandContext,
        scan: exp.Select,
        *,
        permissions: list[exp.Expr] | None = None,
        filtering: str | None = None,
    ) -> None:
        """
        Has each source of `scan` compute the row-level windows `scan` reads of it, in a
        subquery, so they run over the source's own rows, before the scan filters them.

        `permissions` are a constellation's conditions in the query's WHERE, as written, given
        for the query's own scan, whose FROM they filter first. `filtering` is the source a
        permission's `where` filters in `scan`.
        """
        read = self._name_windows(ctx, scan)
        if not read:
            return
        sources = _scan_sources(scan)
        for alias, columns in read.items():
            windows, source = ctx.windows[alias], sources[alias]
            dataset = self._sql(ctx, windows.ctx.dataset.name)
            if alias == filtering:
                self._fail_filtered_window(
                    windows.ctx, next(iter(_windows_read(windows, columns).values()))
                )
            # The subquery lists the columns the scan names, which a pattern doesn't.
            if selector := next(iter(find_all_in_scope(scan, exp.Columns)), None):
                self._fail(
                    ctx,
                    f"Unsupported query - a query that reads a row-level window of {dataset} "
                    "can't select columns with COLUMNS(...): name the fields",
                    selector,
                )
            rows: list[exp.Expr] = []
            if permissions is not None and isinstance(source, exp.From):
                rows = self._window_rows(ctx, scan, windows, permissions)
            else:
                self._check_row_access(ctx, alias)
            source.set("this", self._windowed(windows, source.this, columns, rows))

    def _windowed(
        self,
        windows: _RowWindows,
        source: exp.Expr,
        columns: list[exp.Column],
        rows: list[exp.Expr],
    ) -> exp.Expr:
        """
        `source` in a subquery that also computes the windows among `columns`, those a scan reads
        of it, over the rows that `rows` keep. It lists the columns it carries, so a window's
        can't hide a warehouse column, and has a layer for each window that reads another's.
        """
        own, alias = windows.ctx, windows.ctx.alias
        pending = _windows_read(windows, columns)
        for window in pending.values():
            self._check_reads(own, window)
        # Unmarked: the layers below compute them, so to this one they are columns like the rest.
        names = {key: exp.to_identifier(windows.names[key].name, quoted=True) for key in pending}
        columns_carried = self._carried_names(own, _carried(own, columns, pending.values()), names)

        def named(expression: exp.Expr) -> exp.Expr:
            for column in _unshadowed_columns(expression):
                if column.table == alias and _is_window(column):
                    column.set("this", names[column.this.meta[_WINDOW]].copy())
            return expression

        while pending:
            ready = [
                key
                for key, window in pending.items()
                if not any(
                    _is_window(c) and c.this.meta[_WINDOW] in pending
                    for c in _source_columns(own, window)
                )
            ]
            computed = [pending.pop(key) for key in ready]
            joined = _joins_read(own, *computed, *rows)
            layer = exp.select(
                *(exp.column(name.copy(), table=alias) for name in columns_carried),
                *(
                    exp.alias_(named(window.copy()), names[key].copy(), copy=False)
                    for key, window in zip(ready, computed, strict=True)
                ),
                copy=False,
            ).from_(source, copy=False)
            layer.set("joins", [named(join.copy()) for a, join in own.joins.items() if a in joined])
            if rows:
                layer.where(*rows, copy=False)
                rows = []
            # A joined source computes its own windows that this layer reads.
            self._with_windows(own, layer)
            source = layer.subquery(alias, copy=False)
            columns_carried.extend(names[key] for key in ready)
        return source

    def _carried_names(
        self, own: ExpandContext, columns: list[exp.Column], names: dict[str, exp.Identifier]
    ) -> list[exp.Identifier]:
        """
        The names of the source's own columns among `columns`, which its subquery lists beside
        the windows it computes as `names`.
        """
        # As written, since two columns can differ by case alone.
        fields = dict.fromkeys(column.this for column in columns if not _is_window(column))
        # expand_per has copied the scan's columns by now, so a name can't change to make room.
        taken = {name.name.lower() for name in names.values()}
        for carried in fields:
            if carried.name.lower() in taken:
                self._fail(
                    own,
                    f"Unsupported query - a column of {self._sql(own, own.dataset.name)} is named "
                    "as a row-level window's is in this query",
                    carried,
                )
        return sorted(fields, key=lambda name: name.name)

    def _window_rows(
        self,
        ctx: ExpandContext,
        scan: exp.Select,
        windows: _RowWindows,
        permissions: list[exp.Expr],
    ) -> list[exp.Expr]:
        """
        The permissions' conditions that filter the root's rows before its windows run, as a
        dataset's `where` does: a constellation's `where`, as `permissions`, and a `having`
        that filters each row of a query that doesn't aggregate. Each is expanded again, in the
        source's own context, so what it reads is joined inside, and leaves `scan`'s WHERE, so
        it filters once. The query's own conditions stay there, and filter after the windows.
        """
        own, alias = windows.ctx, windows.ctx.alias
        rows = [self._expand_expr(row, own) for row in permissions]
        where = scan.args.get("where")
        outer = conjuncts(where.this) if where is not None else []
        moved = [condition for condition in outer if condition.meta_get(TRUSTED)]
        each_row = [c for c in outer if c.meta.get(_HAVING_GRAIN) == alias]
        having = self._having(own, alias) if each_row else None
        if having is None:
            # A `having` left to filter groups does it after the window, which would read
            # their rows.
            self._check_row_access(ctx, alias)
        else:
            rows.append(_each_row(having))
            moved += each_row
        for row in rows:
            if any(map(_is_window, _source_columns(own, row))):
                self._fail_filtered_window(own, row)
            self._check_reads(own, row)
        if rows and ctx.outer_joins:
            # The join matches the rows before a permission filters them. Filtered first, a row
            # it hides would stop matching, and the join would return its partner alone.
            raise Denied(
                "Unsupported query - a row-level window can't read "
                f"{self._sql(own, own.dataset.name)} beside a RIGHT or FULL JOIN because its "
                "permission filters each row"
            )
        self._filter_once(ctx, scan, moved)
        return rows

    @staticmethod
    def _filter_once(ctx: ExpandContext, scan: exp.Select, moved: list[exp.Expr]) -> None:
        """
        Removes `moved` from `scan`'s WHERE: its copies of the conditions that filter inside its
        root's subquery, which would filter the same rows again. A join only they read goes too.
        """

        def columns(expression: exp.Expr) -> list[exp.Column]:
            return [
                column
                for column in expression.find_all(exp.Column)
                if not is_shadowed(column, column.table, scan)
            ]

        read = {column.table for condition in moved for column in columns(condition)}
        for condition in moved:
            node = condition
            while isinstance(node.parent, exp.Paren):
                node = node.parent
            parent = node.parent
            if isinstance(parent, exp.And):
                parent.replace(parent.expression if parent.this is node else parent.this)
            elif isinstance(parent, exp.Where):
                parent.pop()
        # A many-to-one relationship has one row at most for each of the scan's, so with no
        # condition left to read it, it changes nothing.
        for join in reversed(list(scan.args.get("joins") or [])):
            joined = join.alias_or_name
            if (
                joined in read
                and joined in ctx.joins
                and joined not in ctx.fanout_grain_by_alias
                and not any(
                    column.table == joined and column.find_ancestor(exp.Join) is not join
                    for column in columns(scan)
                )
            ):
                read |= exp.column_table_names(join.args["on"])
                join.pop()

    def _fail_filtered_window(self, own: ExpandContext, expr: exp.Expr) -> NoReturn:
        self._fail(
            own,
            "Unsupported query - a permission's condition reads a window of "
            f"{self._sql(own, own.dataset.name)}, which runs over the rows it filters",
            expr,
        )

    def _check_reads(self, own: ExpandContext, expression: exp.Expr) -> None:
        """
        Fails unless what `expression`, a window or a condition on the rows it runs over, reads
        of other sources keeps one row for each of its own, which the caller may read, and
        reads nothing of the query around them.
        """
        dataset = self._sql(own, own.dataset.name)
        for alias, column in _joins_read(own, expression).items():
            if alias in own.fanout_grain_by_alias:
                self._fail(
                    own,
                    f"Unsupported query - a window of {dataset} runs over its own rows, so it "
                    f"can't read {column.sql(own.dialect)} through a one-to-many relationship, "
                    "which would repeat its rows",
                    expression,
                )
            self._check_row_access(own, alias)
            for other in _unshadowed_columns(own.joins[alias].args["on"]):
                if other.table != own.alias and other.table not in own.joins:
                    self._fail(
                        own,
                        f"Unsupported query - a window of {dataset} runs over its own rows, so it "
                        f"can't read {column.sql(own.dialect)} through a relationship that passes "
                        f"on a key {dataset} was reached with",
                        expression,
                    )

    def _mask(
        self, ctx: ExpandContext, dataset: DatasetProxy, field: Column | Calculation, alias: str
    ) -> exp.Expr | None:
        """The mask reads the dataset's fields unmasked, its own included."""
        if ctx.physical or ctx.trusted:
            return None
        permission = self._permission(ctx, field.permissions, alias)
        if permission is None or permission.mask is None:
            return None
        mask_ctx = replace(ctx, dataset=dataset, alias=alias, trusted=True)
        return self._expand_expr(permission.mask, mask_ctx, calculation=True, agg=True)

    @staticmethod
    def _physical_column(
        name: exp.Identifier, alias: str, datatype: exp.DataType | None
    ) -> exp.Expr:
        column = exp.column(col=name, table=alias)
        if datatype:
            column.type = datatype.copy()
        return column

    @staticmethod
    def _physical(
        ctx: ExpandContext,
        dataset: DatasetProxy,
        arguments: dict[str, exp.Expr],
        alias: str,
    ) -> exp.Expr:
        """
        The dataset's SQL, whose tables are marked final, because a physical table can share a
        name with a semantic one. An entity's rows read its sources, which are expanded in the
        catalog of the source that reads them, with the entity's permissions in place of theirs
        if it has any, as when a relationship reads it.
        """
        missing = [
            name
            for name, parameter in dataset.parameters.items()
            if parameter.default is None and resolve_name(name.name, arguments) is None
        ]
        if missing:
            name = dataset.name.sql(ctx.dialect)
            listed = ", ".join(parameter.name for parameter in missing)
            passed = ", ".join(f"{parameter.name} => ..." for parameter in missing)
            raise ValueError(
                f"Missing argument {listed} of {name}, which has no default: pass it, e.g. "
                f"{dataset.name.name}({passed})"
            )
        source: exp.Expr
        if isinstance(dataset, EntityDatasetAdapter):
            rows = dataset.from_(arguments)
            catalog = ctx.catalogs.get(alias)
            governed = ctx.guard is not None and ctx.guard.governs(dataset.entity.permissions)
            for table in rows.find_all(exp.Table):
                if catalog is not None:
                    table.set("catalog", catalog.copy())
                if governed:
                    table.meta[GOVERNED] = True
            source = ctx.expand(rows).subquery(copy=False)
        else:
            source = dataset.from_(arguments)
        for table in source.find_all(exp.Table):
            if table.meta.get(FINAL):
                continue
            table.meta[FINAL] = True
            if ctx.warehouse is not None and table.meta.get(WAREHOUSE_TABLE):
                ctx.warehouse.qualify(table)
        return source

    def _dataset_for(self, ctx: ExpandContext, name: exp.Table) -> DatasetProxy:
        dataset = ctx.registry.get_dataset(name)
        if dataset is None:
            self._fail(ctx, f"Unknown dataset: {self._sql(ctx, name)}")
        return dataset

    def _entity(self, ctx: ExpandContext, name: exp.Table) -> EntityProxy:
        entity = ctx.registry.get_entity(name)
        if entity is None:
            self._fail(ctx, f"Unknown entity: {self._sql(ctx, name)}")
        return entity

    def _attribute_source(
        self, ctx: ExpandContext, entity: EntityProxy, column: exp.Column | exp.Dot
    ) -> tuple[Source, tuple[exp.Identifier, ...]]:
        reference = resolve_attribute_reference(entity.name, column, entity.get_source)
        source = reference.source or self._entity_source(ctx, entity, reference.dataset)
        return source, reference.path

    def _single_source(
        self, ctx: ExpandContext, entity: EntityProxy, expr: exp.Expr, message: str
    ) -> Source:
        sources: dict[Id, Source] = {}
        for reference in resolve_attribute_references(entity.name, expr, entity.get_source):
            source = reference.source or self._entity_source(ctx, entity, reference.dataset)
            sources[source.id] = source
        if len(sources) != 1:
            self._fail(ctx, message, expr)
        return next(iter(sources.values()))

    def _relationship_target(
        self, ctx: ExpandContext, relationship: Relationship
    ) -> tuple[RelationshipTarget, Cardinality]:
        """What `relationship` targets, and its cardinality, checked against a declared one."""
        try:
            target = relationship_target(ctx.registry, relationship)
            return target, relationship_cardinality(relationship, target, ctx.registry.dialect)
        except SchemaError as error:
            self._fail(ctx, str(error))

    def _entity_source(self, ctx: ExpandContext, entity: EntityProxy, dataset: exp.Table) -> Source:
        source = entity.get_source(dataset)
        if source is None:
            entity_name, dataset_name = self._sql(ctx, entity.name), self._sql(ctx, dataset)
            self._fail(ctx, f"No source for {entity_name} on {dataset_name}")
        return source

    def _key_columns(
        self, ctx: ExpandContext, dataset: DatasetProxy, alias: str
    ) -> tuple[exp.Expr, ...] | None:
        """The physical columns of `dataset`'s key, read as `alias`."""
        key = first_key(dataset)
        # A condition's parameters aren't fields of the rows, so they can't identify them.
        if key is None or key.conditions():
            return None
        alias_ctx = replace(ctx, dataset=dataset, alias=alias, physical=True)
        return tuple(self._expand_col(name, alias_ctx, agg=False) for name in key.fields())

    def _grain(self, ctx: ExpandContext, alias: str) -> tuple[exp.Expr, ...]:
        grain = self._grain_or_none(ctx, alias)
        if grain is None:
            dataset = self._dataset_at(ctx, alias)
            reason = "its key has a condition" if all_keys(dataset) else "give it a key"
            self._fail(ctx, f"Cannot determine the grain of {dataset.name}: {reason}")
        return grain

    def _grain_or_none(self, ctx: ExpandContext, alias: str) -> tuple[exp.Expr, ...] | None:
        """
        Expressions identifying the rows of the source `alias`: its dataset's key, else the key of
        the entity source it was joined through, else of its dataset's only entity source.
        """
        dataset = self._dataset_at(ctx, alias)
        key = self._key_columns(ctx, dataset, alias)
        if key is not None:
            return key
        # An entity join's ON is the entity's, so the key's conditions aren't applied there.
        if (
            alias in ctx.fanout_parents
            and alias not in ctx.grain_sources
            and first_key(dataset) is not None
        ):
            grain = self._conditioned_grain(ctx, dataset, alias)
            if grain is not None:
                return grain
        source = ctx.grain_sources.get(alias)
        if source is not None:
            return self._entity_keys_from_on(ctx, source, alias)
        grains = {
            frozenset(keys): keys
            for keys in (
                self._entity_keys_from_on(ctx, entity_source, alias)
                for entity_source in dataset.get_entity_sources().values()
            )
        }
        return next(iter(grains.values())) if len(grains) == 1 else None

    def _conditioned_grain(
        self, ctx: ExpandContext, dataset: DatasetProxy, alias: str
    ) -> tuple[exp.Expr, ...] | None:
        """Grain of a one-to-many join through a key with conditions."""
        key = first_key(dataset)
        assert key is not None
        parameters = {name for condition in key.conditions() for name in condition.parameters}
        if not parameters <= ctx.reached_with.get(alias, {}).keys():
            return None
        # Each placeholder value matches one row per field values, so these columns identify it.
        columns = dict.fromkeys(key.fields())
        for condition in key.conditions():
            for column in condition.on.find_all(exp.Column):
                if column.table or isinstance(column.parent, exp.Dot):
                    return None
                columns[column.this] = None
        alias_ctx = replace(ctx, dataset=dataset, alias=alias, physical=True)
        return tuple(self._expand_col(name, alias_ctx, agg=False) for name in columns)

    @staticmethod
    def _dataset_at(ctx: ExpandContext, alias: str) -> DatasetProxy:
        """The dataset the source `alias` reads: the root, a generated join, or a user join."""
        if alias == ctx.root_alias:
            return ctx.dataset
        if alias in ctx.join_datasets:
            return ctx.join_datasets[alias]
        return ctx.datasets_by_alias[alias][1]

    def _entity_keys_from_on(
        self, ctx: ExpandContext, source: Source, alias: str
    ) -> tuple[exp.Expr, ...]:
        entity = self._entity(ctx, source.entity)
        bindings = {
            name: qualify_key(value, alias)
            for name, value in source_key_bindings(
                source, entity, ctx.dialect, on=self._source_on(ctx, source, alias)
            ).items()
        }
        if not entity.key or bindings.keys() != entity.key.keys():
            entity_name = self._sql(ctx, source.entity)
            self._fail(ctx, f"Cannot derive {entity_name} key from source", source.on)
        return tuple(bindings[name] for name in entity.key)

    def _source_on(self, ctx: ExpandContext, source: Source, alias: str) -> exp.Expr:
        dataset = self._dataset_for(ctx, source.dataset)
        return self._expand_expr(
            source.on, replace(ctx, dataset=dataset, alias=alias, physical=True)
        )

    @staticmethod
    def _join_alias_for_path(
        ctx: ExpandContext,
        parent_alias: str,
        name: exp.Identifier,
        dataset: exp.Table,
        preferred: str | None = None,
    ) -> str:
        path = (parent_alias, name, dataset)
        if path in ctx.join_aliases:
            return ctx.join_aliases[path]

        base = name.name if parent_alias == ctx.root_alias else f"{parent_alias}_{name.name}"
        if preferred is not None:
            base = preferred
        alias = internal_alias(ctx.used_aliases, base)
        ctx.join_aliases[path] = alias
        ctx.join_parents[alias] = parent_alias
        ctx.join_depths[alias] = ctx.join_depths.get(parent_alias, 0) + 1
        return alias

    def _register_join(
        self,
        ctx: ExpandContext,
        relationship: Relationship,
        entity: EntityProxy,
        cardinality: Cardinality,
        source: Source,
        parent: DatasetProxy,
        parent_alias: str,
    ) -> str:
        """
        Joins the entity `source` a path reads, through `relationship` from `parent`: on its `on`
        if many-to-one, else on the fields the key binds, fanning out.
        """
        # An entity read as a table joins its sources, which read best by their own names.
        preferred = source.dataset.name if isinstance(parent, EntityDatasetAdapter) else None
        alias = self._join_alias_for_path(
            ctx, parent_alias, relationship.name, source.dataset, preferred
        )
        if cardinality is Cardinality.ONE_TO_MANY:
            ctx.fanout_grain_by_alias[alias] = alias
            ctx.fanout_parents[alias] = parent_alias
        elif parent_alias in ctx.fanout_grain_by_alias:
            ctx.fanout_grain_by_alias[alias] = ctx.fanout_grain_by_alias[parent_alias]
        if ctx.guard is not None and ctx.guard.governs(entity.permissions):
            ctx.governed.add(alias)
        dataset = self._dataset_for(ctx, source.dataset)
        # Each time, as a trusted expansion may have joined it first.
        self._read_dataset(ctx, dataset, alias)
        if alias in ctx.joins:
            return alias
        ctx.join_datasets[alias] = dataset
        ctx.join_entities[alias] = entity
        # The entity's key, from the source's `on`, is the grain of the rows it joins.
        ctx.grain_sources[alias] = source
        values = self._key_values(ctx, relationship, EntityTarget(entity), parent, parent_alias)
        ctx.reached_with[alias] = {
            name: value for name, value in values.items() if name in entity.key
        }
        on = self._entity_join_on(
            ctx, relationship, entity, source, dataset, alias, values, cardinality
        )
        entity_rows = self._entity_rows(ctx, entity, source, alias)
        ctx.joins[alias] = exp.Join(
            this=self._joined(ctx, dataset, alias, ctx.arguments, entity_rows), on=on, side="LEFT"
        )
        return alias

    def _entity_rows(
        self, ctx: ExpandContext, entity: EntityProxy, source: Source, alias: str
    ) -> exp.Expr | None:
        permission = self._permission(ctx, entity.permissions)
        if permission is None or permission.where is None:
            return None
        return self._entity_condition(ctx, entity, source, alias, permission.where)

    def _entity_condition(
        self,
        ctx: ExpandContext,
        entity: EntityProxy,
        source: Source,
        alias: str,
        condition: exp.Expr,
    ) -> exp.Expr:
        """`condition` over `entity`'s attributes, read from its `source` joined as `alias`."""
        dataset = self._dataset_for(ctx, source.dataset)

        def attribute(node: exp.Expr) -> exp.Expr:
            if not isinstance(node, exp.Column) or node.table:
                return node
            found = entity.get_column(node.this)
            if found is None:
                self._fail(ctx, f"Unknown attribute: {self._sql(ctx, entity.name)}.{node.sql()}")
            if self._single_source(ctx, entity, found.expr, "") != source:
                self._fail(
                    ctx,
                    f"A permission of {self._sql(ctx, entity.name)} reads "
                    f"{self._sql(ctx, node.this)}, which {self._sql(ctx, source.dataset)} "
                    "doesn't provide",
                )
            return self._expand_expr(
                found.expr,
                replace(ctx, dataset=dataset, alias=alias, trusted=True),
                source_qualifier=source.dataset.this,
                agg=True,
            )

        return condition.transform(attribute)

    def _entity_join_on(
        self,
        ctx: ExpandContext,
        relationship: Relationship,
        entity: EntityProxy,
        source: Source,
        dataset: DatasetProxy,
        alias: str,
        values: dict[exp.Identifier, exp.Expr],
        cardinality: Cardinality,
    ) -> exp.Expr:
        """Match the source's key for a to-one join or its bound fields for a to-many join."""
        if cardinality is Cardinality.MANY_TO_ONE:
            return self._bind_join_keys(ctx, self._source_on(ctx, source, alias), values, alias)
        keys = dict(zip(entity.key, self._entity_keys_from_on(ctx, source, alias), strict=True))
        source_ctx = replace(ctx, dataset=dataset, alias=alias, physical=True)
        terms: list[exp.Expr] = []
        for name, value in values.items():
            if name in keys:
                field = keys[name]
            else:
                match entity.get_column(name):
                    case Attribute(expr=exp.Column() as column) if (
                        self._attribute_source(ctx, entity, column)[0] == source
                    ):
                        field = self._expand_col(column.this, source_ctx, agg=False)
                    case _:
                        where = (
                            f"{self._sql(ctx, relationship.dataset)}."
                            f"{self._sql(ctx, relationship.name)}"
                        )
                        self._fail(
                            ctx,
                            f"Relationship {where} binds {self._sql(ctx, entity.name)}."
                            f"{self._sql(ctx, name)}, which isn't a column of the source it "
                            f"reads, {self._sql(ctx, source.dataset)}",
                        )
            terms.append(field.eq(value.copy()))
        return exp.and_(*terms, copy=False)

    def _register_dataset_join(
        self,
        ctx: ExpandContext,
        relationship: Relationship,
        target: DatasetProxy,
        cardinality: Cardinality,
        parent: DatasetProxy,
        parent_alias: str,
    ) -> str:
        """Joins `target` through `relationship` from `parent`, fanning out if one-to-many."""
        alias = self._join_alias_for_path(ctx, parent_alias, relationship.name, target.name)
        if cardinality is Cardinality.ONE_TO_MANY:
            ctx.fanout_grain_by_alias[alias] = alias
            ctx.fanout_parents[alias] = parent_alias
        elif parent_alias in ctx.fanout_grain_by_alias:
            ctx.fanout_grain_by_alias[alias] = ctx.fanout_grain_by_alias[parent_alias]
        # Each time, as a trusted expansion may have joined it first.
        self._read_dataset(ctx, target, alias)
        if alias in ctx.joins:
            return alias
        ctx.join_datasets[alias] = target
        values = self._key_values(ctx, relationship, DatasetTarget(target), parent, parent_alias)
        names = {name for key in all_keys(target) for name in key.names()}
        ctx.reached_with[alias] = {name: value for name, value in values.items() if name in names}
        ctx.joins[alias] = exp.Join(
            this=self._joined(ctx, target, alias, ctx.arguments),
            on=self._dataset_join_on(ctx, relationship, target, alias, values),
            side="LEFT",
        )
        return alias

    def _dataset_join_on(
        self,
        ctx: ExpandContext,
        relationship: Relationship,
        target: DatasetProxy,
        alias: str,
        values: dict[exp.Identifier, exp.Expr],
    ) -> exp.Expr:
        """
        The condition joining `target` as `alias` to the `values` of a relationship's key: each
        field it binds equal to its value, in the order of the target's key, then the
        relationship's, and each condition of the target's keys it binds, its placeholders
        bound, e.g. `sr.sr_item_sk = ss.ss_item_sk AND sr.sr_ticket_number = ss.ss_ticket_number`.
        """
        where = (
            f"Relationship {self._sql(ctx, relationship.dataset)}."
            f"{self._sql(ctx, relationship.name)}"
        )
        target_name = self._sql(ctx, target.name)
        target_ctx = replace(ctx, dataset=target, alias=alias, physical=True)
        keys = all_keys(target)
        parameters = placeholders(target)
        fields = dict.fromkeys(
            (*(name for key in keys for name in key.fields()), *relationship.key)
        )
        terms: list[exp.Expr] = [
            self._expand_col(name, target_ctx, agg=False).eq(values[name].copy())
            for name in fields
            if name in values and name not in parameters
        ]
        for condition in (condition for key in keys for condition in key.conditions()):
            bound = condition.parameters.keys() & values.keys()
            if not bound:
                continue
            if bound != condition.parameters.keys():
                self._fail(
                    ctx,
                    f"{where} binds {sorted(name.name for name in bound)} but not all "
                    f"placeholders of a key condition of {target_name}, "
                    f"{sorted(name.name for name in condition.parameters)}",
                )
            # The condition's own columns are the target's; its placeholders are bound after.
            on = self._expand_expr(condition.on, target_ctx)
            terms.append(self._bind_join_keys(ctx, on, values, alias))
        if not terms:
            self._fail(ctx, f"{where} binds nothing of {target_name}")
        return exp.and_(*terms, copy=False)

    def _key_values(
        self,
        ctx: ExpandContext,
        relationship: Relationship,
        target: RelationshipTarget,
        dataset: DatasetProxy,
        alias: str,
    ) -> dict[exp.Identifier, exp.Expr]:
        """
        `relationship`'s key, read from `dataset` joined as `alias`, without the optional keys
        that pass on a key `alias` wasn't reached with, see _key_value.
        """
        values: dict[exp.Identifier, exp.Expr] = {}
        for name in relationship.key:
            value = self._relationship_key_value(
                ctx, relationship, target, name, dataset, alias, physical=True
            )
            if value is not None:
                values[name] = value
        return values

    def _unless_key_has_null(
        self,
        ctx: ExpandContext,
        relationship: Relationship,
        target: DatasetProxy,
        value: exp.Expr,
        dataset: DatasetProxy,
        alias: str,
    ) -> exp.Expr:
        """
        `value`, or NULL where any of the key values `relationship` compares with `=` is NULL. A
        value a key condition reads, e.g. `:as_of`, may match even when NULL.
        """
        parameters = placeholders(target)
        names = [name for name in relationship.key if name not in parameters]
        if len(names) < 2:
            return value
        parts = [
            self._relationship_key_value(
                ctx, relationship, DatasetTarget(target), name, dataset, alias, physical=False
            )
            for name in names
        ]
        conditions = [
            exp.Not(this=exp.Is(this=part, expression=exp.null())) for part in parts if part
        ]
        return exp.case().when(exp.and_(*conditions), value)

    def _relationship_key_value(
        self,
        ctx: ExpandContext,
        relationship: Relationship,
        target: RelationshipTarget,
        name: exp.Identifier,
        dataset: DatasetProxy,
        alias: str,
        *,
        physical: bool,
    ) -> exp.Expr | None:
        """With `physical`, for joins, else read like any other field, masked."""
        value = self._key_value(ctx, relationship.key[name], dataset, alias, physical=physical)
        if value is not None:
            return value
        match target:
            case EntityTarget(entity=entity) if name in entity.key and entity.key[name].optional:
                return None
        where = f"{self._sql(ctx, relationship.dataset)}.{self._sql(ctx, relationship.name)}"
        self._fail(
            ctx,
            f"Relationship {where} can't bind {self._sql(ctx, name)}: "
            f"{self._sql(ctx, dataset.name)} wasn't reached with the key it passes on, and only "
            "an entity's optional key can be left unbound",
        )

    def _key_value(
        self,
        ctx: ExpandContext,
        expr: exp.Expr,
        dataset: DatasetProxy,
        alias: str,
        *,
        physical: bool,
    ) -> exp.Expr | None:
        """
        A value of a relationship's key, read from `dataset` joined as `alias` like a calculation
        is, so it can read other fields and paths, e.g. `_item.i_item_id`.

        A `:name` placeholder passes on a key value `alias` was reached with.
        """
        placeholders = list(expr.find_all(exp.Placeholder))
        passed: dict[str, exp.Expr] = {}
        if placeholders:
            parameters = [name.name for name in dataset.parameters]
            keys = {name.name: name for name in self._passable_keys(ctx, dataset)}
            reached_with = ctx.reached_with.get(alias, {})
            for placeholder in placeholders:
                key = resolve_name(placeholder.name, keys)
                is_parameter = resolve_name(placeholder.name, parameters) is not None
                dataset_name = self._sql(ctx, dataset.name)
                if key is None:
                    if not is_parameter:
                        self._fail(
                            ctx,
                            f"Dataset {dataset_name} has no parameter or key {placeholder.name}",
                        )
                    continue
                if is_parameter:
                    self._fail(
                        ctx,
                        f":{placeholder.name} of dataset {dataset_name} is ambiguous: it names "
                        "both a parameter and a key the dataset can be reached with",
                    )
                value = reached_with.get(keys[key])
                if value is None:
                    return None
                passed[placeholder.name] = value
        return self._expand_expr(
            expr,
            replace(ctx, dataset=dataset, alias=alias, physical=physical),
            calculation=True,
            agg=False,
            passed_keys=passed,
        )

    def _passable_keys(self, ctx: ExpandContext, dataset: DatasetProxy) -> set[exp.Identifier]:
        names = {name for key in all_keys(dataset) for name in key.names()}
        for source in dataset.get_entity_sources().values():
            names.update(self._entity(ctx, source.entity).key)
        return names

    def _bind_join_keys(
        self,
        ctx: ExpandContext,
        on: exp.Expr,
        values: dict[exp.Identifier, exp.Expr],
        source_alias: str,
    ) -> exp.Expr:
        """
        Binds the `:name` placeholders of `on` to `values`, and qualifies its own columns with
        `source_alias`, e.g. `c_customer_sk = :sk` gives `customer.c_customer_sk = ss_customer_sk`.
        """

        names = {name.name: name for name in values}

        def bind(node: exp.Expr) -> exp.Expr:
            if isinstance(node, exp.Placeholder):
                resolved = resolve_name(node.name, names)
                if resolved is None:
                    self._fail(ctx, f"Unbound join key: :{node.name}")
                return values[names[resolved]].copy()
            if isinstance(node, exp.Column) and not node.table:
                return exp.column(node.this, table=source_alias)
            return node

        return on.transform(bind)


def sums_to_zero(projection: exp.Expr) -> bool:
    """
    Whether the projection is a SUM or COUNT, filtered, cast or negated or not, which a metric's
    arithmetic counts as 0 when its fact has no rows. One with a window over aggregates in it
    isn't, e.g. `SUM(LAG(SUM(x)) OVER (...) PER (k))`, as the LAG is NULL for the first group. A
    row-level window is, e.g. `SUM(LAG(x) OVER (...))`. Nor is one known to be of a type that
    can't be 0, e.g. a SUM of INTERVALs.
    """
    aggregate = fill_operand(projection.unalias())
    if isinstance(aggregate, exp.Filter):
        aggregate = aggregate.this
    return (
        isinstance(aggregate, exp.Sum | exp.Count)
        and not _over_aggregates(aggregate)
        and (aggregate.type is None or aggregate.is_type(exp.DType.UNKNOWN, *_ZERO_TYPES))
    )


# The types a sum filled with 0 can have, and a cast of it can be to. A BIT or MONEY isn't one, as
# DuckDB can't COALESCE a BIT with 0, nor PostgreSQL a MONEY, so it stays NULL in every dialect.
_ZERO_TYPES = exp.DataType.NUMERIC_TYPES - {exp.DType.BIT, exp.DType.MONEY, exp.DType.SMALLMONEY}


def fill_operand(expression: exp.Expr) -> exp.Expr:
    """
    The value a side of a metric's arithmetic reads through parentheses, numeric casts and a unary
    minus, e.g. the SUM in `-CAST(SUM(x) AS DECIMAL(18, 2))`, which are 0 when it is. A cast that
    gives NULL or a default when the value doesn't fit isn't, e.g. a TRY_CAST or Oracle's
    `DEFAULT NULL ON CONVERSION ERROR`, nor a cast to another type, e.g. a DATE.
    """
    expression = expression.unnest()
    while isinstance(expression, exp.Neg) or (
        isinstance(expression, exp.Cast)
        and not isinstance(expression, exp.TryCast)
        and not expression.args.get("safe")
        and not expression.args.get("default")
        and expression.to.is_type(*_ZERO_TYPES)
    ):
        expression = cast(exp.Expr, expression.this).unnest()
    return expression


def _over_aggregates(expression: exp.Expr) -> bool:
    """
    Whether a window in the expression runs over aggregates, e.g. `LAG(SUM(x)) OVER (...)`. A
    subquery's windows are its own, e.g. in `SUM(x) FILTER (WHERE EXISTS (SELECT ...))`.
    """
    return any(
        projection_has_aggregate(window) for window in find_all_in_scope(expression, exp.Window)
    )


def _fill_missing(expression: Expr, sums: set[UUID], windowed: set[UUID]) -> Expr:
    """
    Drops each FILL_MISSING COALESCE of a leaf that isn't a SUM or COUNT, or of a sum of leaves
    one of which computes a window over aggregates, and every mark.
    """
    for fill in list(expression.find_all(exp.Coalesce)):
        mark = fill.args.get(FILL_MISSING)
        fill.set(FILL_MISSING, None)
        if (isinstance(mark, UUID) and mark not in sums) or (
            isinstance(mark, tuple) and not windowed.isdisjoint(mark)
        ):
            fill.replace(fill.this)
    return expression


def _set_apart(
    select: exp.Select, grouping_set: tuple[exp.Expr, ...], nulls: dict[exp.Expr, exp.Expr]
) -> exp.Select:
    """
    The select of grouping_set alone, one of select's sets, whose groupings are the keys of
    nulls: the others are their NULL, there and in subqueries, and GROUPING and GROUPING_ID
    are the literal of their membership. Without groupings or aggregates, its one row needs no rows to read.
    """
    absent = {grouping: null for grouping, null in nulls.items() if grouping not in grouping_set}

    def roll_up(node: exp.Expr, outer: bool) -> exp.Expr:
        if outer and isinstance(node, exp.Grouping | exp.GroupingId):
            bits = [int(arg not in grouping_set) for arg in node.expressions]
            weights = grouping_weights(len(bits))
            return exp.Literal.number(sum(b * w for b, w in zip(bits, weights, strict=True)))
        # A grouping the set has is its value, whatever it reads.
        if node in grouping_set:
            return node
        if node in absent and not any(
            is_shadowed(column, column.table, part) for column in node.find_all(exp.Column)
        ):
            return absent[node].copy()
        # What the query's aggregate reads is each row's.
        if outer and (is_aggregate(node) or isinstance(node, exp.AggFunc)):
            return node
        for child in list(node.iter_expressions()):
            if (rolled := roll_up(child, outer and not isinstance(child, exp.Query))) is not child:
                child.replace(rolled)
        return node

    part = select.copy()
    for projection in part.expressions:
        roll_up(projection, True)
    if not grouping_set and not any(map(projection_has_aggregate, part.expressions)):
        return exp.select(*part.expressions, copy=False)
    part.set("group", group_of_sets([tuple(grouping.copy() for grouping in grouping_set)]))
    return part


def _starts_with(names: Sequence[exp.Identifier], prefix: Sequence[exp.Identifier]) -> bool:
    return len(names) > len(prefix) and all(
        name.name == part.name for name, part in zip(names, prefix, strict=False)
    )


def _per_grain(aggregate: exp.Expr | None) -> tuple[exp.Expr, ...]:
    """
    The expressions, as written, of every PER `aggregate` is read in, outermost last, e.g. `id`
    for the AGG of `AVG(AGG(activity.amount) PER (id))`.
    """
    grain: list[exp.Expr] = []
    node = aggregate
    while node is not None:
        parent = node.parent
        # Not one whose expressions read it.
        if isinstance(parent, exp.Per) and parent.this is node:
            grain.extend(parent.meta[_PER_GRAIN])
        node = parent
    return tuple(dict.fromkeys(grain))


def _ctes_read(rows: exp.Query, query: exp.Query) -> list[exp.CTE]:
    """
    Copies of the CTEs that `rows` reads, and of the ones those read, in the order they're
    written. `rows` is written as `query` is, so they're among the ones `query` can read: its
    WITH's and those of the queries around it, where a CTE `query` is in reads only the ones
    before it.
    """
    # By lowercase name, the innermost first, which hides one of its name around it.
    visible: dict[str, exp.CTE] = {}
    node: exp.Expr | None = query
    within: exp.CTE | None = None
    while node is not None:
        if isinstance(node, exp.CTE):
            within = node
        elif isinstance(node, exp.Query) and isinstance(with_ := node.args.get("with_"), exp.With):
            ctes = with_.expressions
            if within is not None and within.parent is with_:
                # Nor `within` itself: its copy has `query`, which the planner would expand
                # again, endlessly.
                ctes = ctes[: next(i for i, cte in enumerate(ctes) if cte is within)]
            for cte in reversed(ctes):
                visible.setdefault(cte.alias.lower(), cte)
        node = node.parent
    read: set[str] = set()
    pending: list[exp.Expr] = [rows]
    while pending:
        for table in pending.pop().find_all(exp.Table):
            name = table.name.lower()
            if not table.db and name in visible and name not in read:
                read.add(name)
                pending.append(visible[name])
    return [cte.copy() for name, cte in reversed(visible.items()) if name in read]


def _is_window(column: exp.Column) -> bool:
    """Whether `column` is one its source computes with a row-level window."""
    return column.this.meta_get(_WINDOW) is not None


def _grain_names(dataset: DatasetProxy) -> set[str]:
    """The lowercase names of the columns a grain of `dataset` can read, see _grain_or_none."""
    keys = all_keys(dataset)
    names = {name.name.lower() for key in keys for name in key.fields()}
    conditions = [condition.on for key in keys for condition in key.conditions()]
    conditions += [source.on for source in dataset.get_entity_sources().values()]
    return names | {column.name.lower() for on in conditions for column in on.find_all(exp.Column)}


def _windows_read(windows: _RowWindows, columns: Iterable[exp.Column]) -> dict[str, exp.Expr]:
    """
    The windows among `columns` of their source, and the windows those read, each by the name
    expansion wrote for its column.
    """
    written = {name.meta[_WINDOW]: window for window, name in windows.columns.items()}
    read: dict[str, exp.Expr] = {}
    pending = [column.this.meta[_WINDOW] for column in columns if _is_window(column)]
    while pending:
        key = pending.pop()
        if key not in read and key in written:
            read[key] = written[key]
            pending.extend(
                column.this.meta[_WINDOW]
                for column in _source_columns(windows.ctx, read[key])
                if _is_window(column)
            )
    return read


def _joins_read(ctx: ExpandContext, *expressions: exp.Expr) -> dict[str, exp.Column]:
    """
    The joins of `ctx` that `expressions` read, each with the column that reads it: its own, or
    through another join, which is reached from it or matches on it, e.g. a key that reads
    `_item.i_item_id`.
    """
    pending = {c.table: c for expression in expressions for c in _unshadowed_columns(expression)}
    read: dict[str, exp.Column] = {}
    while pending:
        alias, column = pending.popitem()
        if alias in ctx.joins and alias not in read:
            read[alias] = column
            pending.setdefault(ctx.join_parents[alias], column)
            for other in _unshadowed_columns(ctx.joins[alias].args["on"]):
                pending.setdefault(other.table, column)
    return read


def _source_columns(own: ExpandContext, expression: exp.Expr) -> list[exp.Column]:
    """
    The columns of `own`'s source that `expression` needs: the ones it reads, and the ones the
    joins it reads match on.
    """
    parts = [expression, *(own.joins[alias].args["on"] for alias in _joins_read(own, expression))]
    return [
        column
        for part in parts
        for column in _unshadowed_columns(part)
        if column.table == own.alias and isinstance(column.this, exp.Identifier)
    ]


def _scan_sources(scan: exp.Select) -> dict[str, exp.Expr]:
    """The FROM and the joins of `scan`, by alias."""
    sources = (scan.args.get("from_"), *(scan.args.get("joins") or []))
    return {source.alias_or_name: source for source in sources if source is not None}


def _carried(
    own: ExpandContext, columns: Iterable[exp.Column], windows: Iterable[exp.Expr]
) -> list[exp.Column]:
    """`columns`, read of `own`'s source, and the ones `windows` need of it."""
    return [*columns, *(column for window in windows for column in _source_columns(own, window))]


def _unshadowed_columns(expr: exp.Expr) -> list[exp.Column]:
    """`expr`'s columns of the sources around it, not a nested query's own."""
    return [c for c in expr.find_all(exp.Column) if not is_shadowed(c, c.table)]


def typed_as_field(value: exp.Expr, field_id: Id, definition: exp.Expr, registry: Registry) -> None:
    """
    Types `value`, the expansion of the field `field_id`, in the dialect its `definition` is
    written in, with the type the registry infers for the field on its root. The compiler's later
    pass over the query skips a typed node and everything under it.
    """
    annotate_types(
        value, dialect=definition.meta.get("dialect") or registry.dialect, overwrite_types=False
    )
    resolver = registry.type_resolver
    try:
        datatype = resolver.expand_type(resolver.infer(field_id))
    except (SchemaError, OptimizeError):
        # A cycle or an invalid definition leaves the field with its own nodes' types.
        return
    if not datatype.is_type(exp.DType.UNKNOWN):
        value.type = datatype


def key_struct(
    parts: Mapping[exp.Identifier, exp.Expr], types: Mapping[exp.Identifier, exp.DataType]
) -> exp.Struct:
    properties = []
    for name, value in parts.items():
        prop = exp.PropertyEQ(this=name.copy(), expression=value)
        # Trino casts a STRUCT to its fields' types.
        if name in types:
            prop.type = types[name].copy()
        properties.append(prop)
    struct = exp.Struct(expressions=properties)
    if all(name in types for name in parts):
        struct.type = exp.DataType(
            this=exp.DType.STRUCT,
            expressions=[
                exp.ColumnDef(this=name.copy(), kind=types[name].copy()) for name in parts
            ],
            nested=True,
        )
    return struct


def _named(value: exp.Expr, name: exp.Identifier) -> exp.Expr:
    """`value`, the expansion of the field `name`, which a rule can name it with, e.g. `net`."""
    value.meta[FIELD_NAME] = name.copy()
    return value


def _is_alias(node: exp.Expr, select: exp.Select) -> bool:
    """Whether node reads one of select's projections by its alias."""
    return (
        isinstance(node, exp.Column)
        and not node.table
        and node.name in {projection.alias for projection in select.expressions}
    )


def _repeated_by_user_join(ctx: ExpandContext, alias: str) -> bool:
    """Whether a join of the query's own may repeat the rows of the source `alias`."""
    if alias == ctx.root_alias:
        return bool(ctx.fanout_joins)
    return alias in ctx.to_one_joins or alias in ctx.fanout_joins


def _each_row(having: exp.Expr) -> exp.Expr:
    """
    A query that doesn't aggregate treats each row as its own group. An aggregate of the outer
    row's columns would aggregate the outer query, so each row gets a one-row subquery instead.

    BOOL_AND(o.region = 'NA')
    -> (SELECT BOOL_AND(_row._0 = 'NA') FROM (SELECT o.region AS _0) AS _row)
    """
    names: dict[exp.Expr, str] = {}

    def read(node: exp.Expr) -> exp.Expr:
        if isinstance(node, exp.Column):
            name = names.setdefault(node, f"_{len(names)}")
            return exp.column(name, table="_row")
        return node

    aggregated = having.transform(read)
    # `COUNT(*) > 3` reads no columns but still needs one row.
    row = exp.select(
        *([column.as_(name) for column, name in names.items()] or [exp.Literal.number(1)])
    )
    query = exp.select(aggregated).from_(row.subquery("_row", copy=False), copy=False)
    if (grain := having.meta.get(_HAVING_GRAIN)) is not None:
        query.meta[_HAVING_GRAIN] = grain
    return exp.paren(query, copy=False)
