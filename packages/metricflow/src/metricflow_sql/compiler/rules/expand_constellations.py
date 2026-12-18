from __future__ import annotations

import logging
from collections import defaultdict
from dataclasses import dataclass, field
from typing import NoReturn
from uuid import UUID, uuid4

from sqlglot import exp
from sqlglot.dialects.dialect import DialectType
from sqlglot.errors import OptimizeError, SchemaError
from sqlglot.helper import find_new_name
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.qualify_columns import quote_identifiers
from sqlglot.optimizer.scope import find_all_in_scope, find_in_scope, traverse_scope
from sqlglot.optimizer.simplify import simplify_parens

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.protocols import ColumnLike
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.compiler.guard import GOVERNED, GROUP_FILTERED, TRUSTED, Guard, trust
from metricflow_sql.compiler.rules.constellation_permissions import trusted_condition
from metricflow_sql.compiler.rules.expand_datasets import (
    FILL_MISSING,
    ExpandDatasetsRule,
    fill_operand,
    key_struct,
    sums_to_zero,
    typed_as_field,
)
from metricflow_sql.compiler.rules.expand_per import expand_over
from metricflow_sql.compiler.rules.expand_structs import STRUCT
from metricflow_sql.compiler.table_arguments import TABLE_ARGUMENTS
from metricflow_sql.objects.base import Id, Prefix, apply_mask
from metricflow_sql.objects.constellation import Metric, Role, field_id
from metricflow_sql.objects.dataset import Relationship, first_key
from metricflow_sql.registry.reference_resolution import (
    resolve_metric,
    resolve_metric_references,
)
from metricflow_sql.registry.registry import (
    ConstellationProxy,
    Registry,
)
from metricflow_sql.server.errors import UserError
from metricflow_sql.utils.sql import (
    column_path,
    group_all_keys,
    group_of_sets,
    grouping_bits,
    in_per,
    internal_alias,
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


class MissingRole(UserError, ValueError):
    """A query reads a role from a fact that doesn't provide it, so it can't be compiled."""


# Query clauses that can't be compiled on constellations yet. HAVING, QUALIFY, DISTINCT,
# ORDER BY, LIMIT and OFFSET never get here, since isolate_fragments moves them to an outer
# query first.
# - JOIN other than INNER, LEFT and CROSS, and the JOIN of a CTE, see _check_join.

# On a column of a source the query joins, e.g. `d.year` of `JOIN dates AS d`. In meta, as a
# join's alias can be a role's name too.
_JOINED = "joined"


def _prefixed(column: exp.Column, name: exp.Identifier) -> exp.Expr:
    """`bill_customer.birth_year` -> `catalog_sales.bill_customer.birth_year`"""
    # `name` prefixes every column of an expression.
    return column_path(name.copy(), *path_names(column))


def _joined_column(node: exp.Expr, alias: str) -> str | None:
    """The name a column of the joined rows reads, e.g. universe.sales_amount gives sales_amount."""
    if isinstance(node, exp.Column) and node.table == alias:
        return node.name
    return None


def _mark_fill(node: exp.Expr, side: str) -> None:
    """
    Wraps a side of a metric's arithmetic in a COALESCE(side, 0) that _fill_missing decides. A sum
    of sums isn't wrapped, as its own sides are.
    """
    operand = node.args[side]
    if not isinstance(operand.unnest(), exp.Add | exp.Sub):
        fill = exp.Coalesce(this=operand, expressions=[exp.Literal.number(0)])
        fill.set(FILL_MISSING, True)
        node.set(side, fill)


def _replace(node: exp.Expr, replacement: exp.Expr) -> exp.Expr:
    """
    Returns `replacement` to stand in for `node` in a transform, parenthesized when `node` sits
    inside a larger expression, e.g. a metric `a + b` in `100 * AGG(metric)` gives `100 * (a + b)`.

    sqlglot doesn't parenthesize a replaced node, so it's always wrapped here, and the rule drops
    the parentheses that aren't needed once the query is expanded. A column needs none, and a
    transform doesn't look inside a replacement, so wrapping it would leave them in.
    """
    if node.parent is not None and not isinstance(replacement, exp.Column):
        return exp.paren(replacement, copy=False)
    return replacement


@dataclass(frozen=True)
class Leaf:
    """
    An aggregate over a single dataset, computed by that dataset's branch.

    Metrics are unfolded until only leaves are left. For example, with

        store_return_rate   = AGG(store_return_amount) / AGG(store_sales_amount)
        store_return_amount = AGG(store_returns.return_amount)
        store_sales_amount  = AGG(store_sales.sales_amount)

    so `AGG(store_return_rate)` unfolds to two leaves: `AGG(return_amount)` on `store_returns`
    and `AGG(sales_amount)` on `store_sales`.

    A leaf is named after what it computes: the calculation (`return_amount`), or the metric
    for an aggregate written inline in it (`catalog_sales_amount = SUM(...)`).

    Each fact gets its own branch, so a dataset that's two facts is read twice.
    """

    fact: exp.Table
    expr: exp.Expr
    name: str
    # A filter over roles that only this aggregate applies, from a query's
    # `AGG(metric) FILTER (WHERE ...)`, e.g. `customer.birth_year > 1960`.
    condition: exp.Expr | None


@dataclass
class ConstellationContext:
    registry: Registry
    constellation: ConstellationProxy
    catalog: str
    # The name the query's FROM gives the constellation, e.g. `u` in `FROM universe AS u`.
    # qualify prefixes the constellation's columns with it.
    alias: str
    # `FROM universe(min_birth_year => 1985)` reads each branch's dataset with them.
    arguments: dict[str, exp.Expr]
    # The schema branches are qualified against before ExpandDatasetsRule expands them.
    cluster: Cluster
    # The query's GROUP BY expressions, i.e. the join keys, mapped to the column the branches
    # output them as, e.g. `item.category` -> `item_category`. Matched structurally, since
    # qualify writes every use of a GROUP BY expression the same way.
    keys: dict[exp.Expr, str] = field(default_factory=dict)
    # The grouping sets of a GROUP BY with ROLLUP, CUBE or GROUPING SETS, by key name, which each
    # branch groups by, or None for a plain GROUP BY.
    grouping_sets: list[tuple[str, ...]] | None = None
    # The column each branch outputs GROUPING of a key as, for the keys a grouping set rolls up.
    # The join matches on them too, so a rolled up NULL and a real NULL are different keys.
    grouping_columns: dict[str, str] = field(default_factory=dict)
    # Keyed by (fact, aggregate, filter), so an aggregate shared by several metrics is
    # computed once.
    leaves: dict[tuple[exp.Table, exp.Expr, exp.Expr | None], Leaf] = field(default_factory=dict)
    # Metrics being unfolded right now, to catch a metric that references itself. Keyed by
    # constellation too, as imported metrics may share a name.
    expanding: set[tuple[exp.Table, exp.Identifier]] = field(default_factory=set)
    # Whether the query has no GROUP BY or AGG, so it reads the datasets' rows, stacked.
    stack: bool = False
    # An ORDER BY WITH FILL, by the names of the keys it orders by, which each branch fills.
    order: list[tuple[str, exp.Ordered]] = field(default_factory=list)
    # The query's dialect, used to qualify branches, normalize metrics and print errors.
    dialect: DialectType = None
    guard: Guard | None = None
    # The constellations the fields the query reads are from, as they're resolved.
    read_from: set[exp.Table] = field(default_factory=set)
    # The query's joins and the planner's joins of subqueries, which each branch joins on the
    # roles they read, e.g. the rows of a dataset a relationship to the constellation binds its
    # roles from.
    joins: list[exp.Join] = field(default_factory=list)
    ctes: frozenset[str] = frozenset()
    # The leaves a metric's arithmetic fills with 0 if missing, by name, mapped to the mark
    # ExpandDatasetsRule decides it by, see _fill_missing.
    filled: defaultdict[str, UUID] = field(default_factory=lambda: defaultdict(uuid4))


class ExpandConstellationsRule:
    """
    Sqlglot optimizer rule that compiles queries over constellations with drill across.

    A constellation's metrics can read from several datasets, e.g. a return rate divides
    returns from `store_returns` by sales from `store_sales`. Joining those datasets row by row
    through a shared role such as the item category would pair every sale with every return
    in the same category, and inflate both sums (the chasm trap). So the rule compiles:

    1. One branch per fact the metrics read from: a query that aggregates its dataset by
       the query's GROUP BY expressions, so it has exactly one row per key, e.g. sales per
       category. A GROUP BY expression can be any expression over roles, e.g. a birth decade,
       and each branch computes it from its own assignments, like it does the WHERE.
    2. A full outer join of the branches on those keys. Since every branch has one row per key,
       the join can't multiply anything, and being full it keeps keys that only some datasets
       have.
    3. The metric arithmetic, on the joined rows. In a metric, `+`, `-` and a division's
       numerator treat a missing SUM or COUNT as 0, and a division by 0 gives NULL; arithmetic
       written in the query is left as written.

    HAVING, ORDER BY and LIMIT were already moved to an outer query by isolate_fragments, which
    also selects any metric they use, so e.g. an ORDER BY metric's dataset joins like any other.
    An ORDER BY WITH FILL stays too, and each branch fills its own rows.

    A JOIN of the query is made by every branch, like the WHERE: joining the stacked rows of the
    facts is joining each fact's rows. Its ON reads roles, which each branch reads from its own
    assignments, and the joined source's columns can be GROUP BY keys and filter the rows. When
    it can repeat a fact's rows, the fact's dataset counts each once, by its key.

    With ROLLUP, CUBE or GROUPING SETS, each branch groups by the grouping sets itself, so every
    set's aggregates are computed from the dataset's rows, not summed from finer ones, which a
    distinct count's total needs. A branch then has a row per key and grouping set, and a rolled
    up key is NULL like a real NULL, so each branch also outputs GROUPING of the keys some set
    rolls up, and the join matches on those too. A query's GROUPING(...) reads them.

    For example, `SELECT item.category, AGG(store_return_rate) FROM universe GROUP BY 1` becomes
    return amounts per category from `store_returns`, full outer joined with sales per category
    from `store_sales`, and the rate is their ratio. Without GROUP BY, each branch is a single
    row and the join matches them all.

    Without metrics, the constellation stands for all its datasets stacked, so every dataset
    that provides all the roles the query uses gets a branch with just the keys, and the join
    merges them. Without GROUP BY either, the query reads the stacked rows themselves, so its
    projections are the keys and the branches are stacked with UNION ALL instead. A metric listed
    there is NULL and its datasets are the ones stacked, so a row is NULL for a role its dataset
    doesn't provide too, e.g. a store sale's `ship_date`.
    """

    @staticmethod
    def _fail(ctx: ConstellationContext, message: str, expr: exp.Expr | None = None) -> NoReturn:
        if expr is not None:
            message = f"{message}: {expr.sql(dialect=ctx.dialect)}"
        raise ValueError(message)

    def __call__(
        self,
        expression: exp.Expr,
        cluster: Cluster,
        dialect: DialectType = None,
        guard: Guard | None = None,
    ) -> exp.Expr:
        for scope, select, table in table_scopes(expression):
            if not (registry_and_constellation := cluster.get_constellation(table)):
                continue
            registry, constellation = registry_and_constellation
            # Only a semantic catalog has constellations.
            if not isinstance(cluster.get_catalog(table.catalog), SemanticCatalog):
                continue

            ctx = ConstellationContext(
                registry=registry,
                constellation=constellation,
                catalog=table.catalog,
                alias=table.alias_or_name,
                arguments=table.meta.get(TABLE_ARGUMENTS, {}),
                cluster=cluster,
                dialect=dialect,
                guard=guard,
                ctes=frozenset(scope.cte_sources),
            )
            self._reach(constellation, ctx)

            query = self._expand_scope(select, ctx).transform(simplify_parens, dialect, copy=False)

            select.replace(query)

            if not scope.parent:
                return query

        return expression

    @classmethod
    def read(
        cls,
        registry: Registry,
        constellation: ConstellationProxy,
        found: ColumnLike,
        cluster: Cluster,
        guard: Guard,
    ) -> None:
        """Reads `constellation`'s field alone, as the caller, raising the guard's `Denied`."""
        ctx = ConstellationContext(
            registry=registry,
            constellation=constellation,
            catalog="",
            alias=constellation.name.name,
            arguments={},
            cluster=cluster,
            guard=guard,
        )
        rule = cls()
        rule._reach(constellation, ctx)
        reads: list[tuple[exp.Table, exp.Expr]] = []
        match found:
            case Metric(name=name):
                rule._expand_metric(name, ctx)
                reads = [(leaf.fact, leaf.expr) for leaf in ctx.leaves.values()]
            case Role(name=name):
                rule._use(found, ctx, trusted=False)
                reads = [
                    (fact, assignment.expr)
                    for fact in constellation.fact_names()
                    if (assignment := constellation.get_assignment(fact, name)) is not None
                ]
        # As the branches would read them, unless the constellation's permissions replace theirs.
        if rule._governed(ctx):
            return
        for fact, expr in reads:
            dataset = registry.get_dataset(rule._dataset(fact, ctx))
            if dataset is None:
                continue
            for column in expr.find_all(exp.Column):
                ExpandDatasetsRule.read(registry, dataset, path_names(column)[0], guard)

    def _expand_scope(self, select: exp.Select, ctx: ConstellationContext) -> exp.Select:
        """
        Rewrites one SELECT over a constellation, following the steps in the class docstring.

        Rewriting the projections registers the leaves, and the leaves decide which branches get
        built and joined. Without leaves, every dataset that provides the roles the query uses gets a
        branch.
        """
        ctx.joins = select.args.get("joins") or []
        joined = {join.alias_or_name for join in ctx.joins}
        for column in find_all_in_scope(select, exp.Column):
            # qualify starts every path with its source, e.g. `u.item.sk` and `d.year`.
            if path_names(column)[0].name in joined:
                column.meta[_JOINED] = True
        for join in ctx.joins:
            self._check_join(join, ctx)

        ctx.keys, ctx.grouping_sets, ctx.grouping_columns = self._group(select, ctx)
        condition = None
        if isinstance(where := select.args.get("where"), exp.Where):
            condition = where.this
            self._check_condition(
                condition,
                "WHERE on a constellation can only use roles, use HAVING for metrics",
                ctx,
            )
        ctx.stack = not ctx.keys and not find_in_scope(select, exp.AggFunc)
        if ctx.stack:
            # Each projection over roles is read from every dataset's rows, named like a GROUP BY
            # key, e.g. `customer_birth_year`. _expand_expr rejects the rest, or NULLs metrics.
            for projection in select.expressions:
                expr = projection.unalias()
                paths = self._paths(expr)
                if (
                    paths
                    and not expr.find(exp.Query)
                    and all(
                        self._role_parts(path, ctx) is not None or self._is_joined(path)
                        for path in paths
                    )
                ):
                    parts = self._role_parts(expr, ctx)
                    name = (
                        "_".join(part.name for part in parts) if parts else projection.alias_or_name
                    )
                    ctx.keys.setdefault(expr, find_new_name(set(ctx.keys.values()), name))
        # The alias is reused as an identifier, so a quoted name like `"Sales"` stays quoted.
        projections = [
            exp.alias_(
                self._expand_expr(projection.unalias(), ctx),
                alias.copy()
                if isinstance(alias := projection.args.get("alias"), exp.Identifier)
                else projection.alias_or_name,
                copy=False,
            )
            for projection in select.expressions
        ]
        collapse = self._pushdown_per(projections, ctx)
        self._fill_missing(projections, ctx)
        ctx.order = self._order(select, ctx)
        if ctx.order and (collapse or ctx.stack):
            self._fail(ctx, "Unsupported query - WITH FILL on a constellation query with PER")
        if ctx.order and ctx.grouping_sets is not None:
            self._fail(
                ctx,
                "Unsupported query - WITH FILL on a constellation query with GROUPING SETS, "
                "CUBE or ROLLUP",
            )
        if ctx.leaves:
            facts = list(dict.fromkeys(leaf.fact for leaf in ctx.leaves.values()))
        elif ctx.keys:
            facts = self._key_facts(condition, ctx)
        else:
            self._fail(ctx, "Constellation queries must aggregate a metric or group by roles")

        if collapse:
            return self._collapse_over_branches(projections, facts, condition, ctx)
        if ctx.stack:
            branches = [self._branch(fact, condition, ctx) for fact in facts]
            rows = exp.union(*branches, distinct=False, copy=False) if branches[1:] else branches[0]
        else:
            rows = self._join_branches(facts, condition, ctx)
        joined = rows.subquery(ctx.alias, copy=False)
        return exp.select(*projections, copy=False).from_(joined, copy=False)

    def _order(
        self, select: exp.Select, ctx: ConstellationContext
    ) -> list[tuple[str, exp.Ordered]]:
        """The keys an ORDER BY WITH FILL orders by, by name, or nothing without a fill."""
        order = select.args.get("order")
        if order is None or not any(o.args.get("with_fill") for o in order.expressions):
            return []
        # qualify writes a grouped ORDER BY key as its projection's alias.
        aliased = {projection.alias: projection.unalias() for projection in select.expressions}
        keys: list[tuple[str, exp.Ordered]] = []
        for ordered in order.expressions:
            key = ordered.this
            if isinstance(key, exp.Column) and not key.table and key.name in aliased:
                key = aliased[key.name]
            name = ctx.keys.get(key)
            if name is not None:
                keys.append((name, ordered))
            elif ordered.args.get("with_fill") is not None:
                self._fail(ctx, "Unsupported query - GROUP BY must include the WITH FILL key", key)
        return keys

    def _group(
        self, select: exp.Select, ctx: ConstellationContext
    ) -> tuple[dict[exp.Expr, str], list[tuple[str, ...]] | None, dict[str, str]]:
        """
        Returns the query's GROUP BY expressions, mapped to their column names.

        A role is named after its path, and any other expression after its output name, e.g.
        `SELECT item.category, customer.birth_year // 10 * 10 AS decade ... GROUP BY 1, 2` gives
        `{item.category: "item_category", customer.birth_year // 10 * 10: "decade"}`.
        GROUP BY ALL groups by every projection that doesn't aggregate.

        With ROLLUP, CUBE or GROUPING SETS, the keys are those of every grouping set, and it also
        returns the grouping sets, by key name, and the column of GROUPING of each key a set rolls
        up; else None and none. Each branch then groups by the grouping sets itself, so each set's
        aggregates are computed from the rows, e.g. a distinct count's total counts each value once.
        """
        if not isinstance(group := select.args.get("group"), exp.Group):
            return {}, None, {}
        projections = [projection.unalias() for projection in select.expressions]
        # qualify reads a number as a projection's position only at the top of a GROUP BY, not in
        # ROLLUP, CUBE or GROUPING SETS.
        grouping_sets = [
            tuple(
                projections[int(g.name) - 1]
                if g.is_int and 0 < int(g.name) <= len(projections)
                else g
                for g in grouping_set
            )
            for grouping_set in normalize_group(group)
        ]
        groupings = tuple(dict.fromkeys(g for grouping_set in grouping_sets for g in grouping_set))
        # A bare GROUP BY ALL; with expressions, ALL is just the default quantifier.
        if group.args.get("all") and not groupings:
            groupings = tuple(projections[i] for i in group_all_keys(select))

        output_names = {
            projection.unalias(): projection.alias_or_name for projection in select.expressions
        }
        keys: dict[exp.Expr, str] = {}
        for grouping in groupings:
            # A GROUP BY expression is computed by every branch, so it can only read roles, and
            # the columns of the sources every branch joins.
            paths = self._paths(grouping)
            if (
                not paths
                or grouping.find(exp.AggFunc, exp.Window, exp.Query)
                or any(
                    self._role_parts(path, ctx) is None and not self._is_joined(path)
                    for path in paths
                )
            ):
                self._fail(ctx, "GROUP BY on a constellation must reference roles", grouping)
            if grouping not in keys:
                parts = self._role_parts(grouping, ctx)
                name = (
                    "_".join(part.name for part in parts)
                    if parts
                    else output_names.get(grouping, "key")
                )
                keys[grouping] = find_new_name(set(keys.values()), name)

        # SQL repeats the rows of a set listed twice, e.g. by `GROUP BY a, ROLLUP (a)`, but the
        # join of several branches would merge them, so unlike SQL, each set is grouped once.
        sets = list(
            dict.fromkeys(
                tuple(dict.fromkeys(keys[g] for g in grouping_set))
                for grouping_set in grouping_sets
            )
        )
        if len(sets) == 1:
            return keys, None, {}
        taken = set(keys.values())
        return (
            keys,
            sets,
            {
                name: internal_alias(taken, f"_grouping_{name}")
                for name in keys.values()
                if any(name not in grouping_set for grouping_set in sets)
            },
        )

    def _check_join(self, join: exp.Join, ctx: ConstellationContext) -> None:
        # Every branch would return a RIGHT or FULL join's unmatched rows, once each. A dataset's
        # query doesn't expand the source of a SEMI or ANTI join, or an ASOF join's
        # MATCH_CONDITION. A NATURAL join that qualify didn't expand has no ON for a branch to
        # translate, and POSITIONAL pairs rows by an order facts don't share.
        if (
            join.side not in ("", "LEFT")
            or join.kind not in ("", "INNER", "OUTER", "CROSS")
            or join.method
        ):
            self._fail(
                ctx,
                "Unsupported query - a constellation only supports INNER, LEFT and CROSS JOIN",
                join,
            )
        source = join.this
        # A branch reads a joined source by its alias, which a group of joins doesn't have.
        if (
            not isinstance(source, exp.Table | exp.Subquery)
            or source.args.get("alias") is None
            or source.args.get("joins")
        ):
            self._fail(
                ctx,
                "Unsupported query - a constellation can only JOIN tables and subqueries, "
                "one at a time",
                join,
            )
        # A branch is qualified on its own, without the query's WITH.
        if any(table.name in ctx.ctes for table in source.find_all(exp.Table)):
            self._fail(
                ctx,
                "Unsupported query - JOIN of a CTE on a constellation is not supported yet: "
                "join its query as a subquery",
                join,
            )
        if (on := join.args.get("on")) is not None:
            self._check_condition(
                on, "ON of a JOIN on a constellation can only use roles, not metrics", ctx
            )

    def _expand_expr(self, expr: exp.Expr, ctx: ConstellationContext) -> exp.Expr:
        """
        Rewrites an expression over the constellation in terms of the joined columns, e.g.

            item.category                 ->  item_category
            customer.birth_year // 10     ->  decade (for `customer.birth_year // 10 AS decade`)
            AGG(store_return_rate)        ->  return_amount / sales_amount
            100 * AGG(store_return_rate)  ->  100 * (return_amount / sales_amount)
            GROUPING(item.category)       ->  _grouping_item_category
        """
        # Any other aggregate or window would run over the joined rows, not the datasets' rows.
        # A PER collapse is expanded in a branch or over the join, with whatever the PER holds.
        for node in find_all_in_scope(expr, exp.AggFunc, exp.Window):
            if not (
                isinstance(node, exp.Agg | exp.Grouping | exp.GroupingId)
                or (isinstance(node, exp.AggFunc) and per_argument(node) is not None)
                or node.find_ancestor(exp.Per) is not None
            ):
                self._fail(ctx, "Only AGG(metric) can aggregate over a constellation", node)

        def rewrite(node: exp.Expr) -> exp.Expr:
            if (key := ctx.keys.get(node)) is not None:
                return exp.column(key, ctx.alias)
            if self._role_parts(node, ctx) is not None:
                # A role in a PER, or read by its collapse, is a dimension of the PER's grain,
                # translated for the branches.
                if in_per(node):
                    return node
                self._fail(ctx, "Roles used on a constellation must appear in GROUP BY", node)
            match node:
                case exp.Filter(
                    this=exp.Agg(this=exp.Column() as column), expression=exp.Where() as where
                ) if isinstance(self._field(column, ctx), Metric):
                    self._check_condition(
                        where.this, "FILTER on a constellation can only use roles", ctx
                    )
                    return _replace(
                        node,
                        self._expand_metric(
                            column.this, ctx, where.this, trusted=bool(column.meta.get(TRUSTED))
                        ),
                    )
                case exp.Filter():
                    self._fail(ctx, "FILTER on a constellation must be on AGG(metric)", node)
                case exp.Grouping() | exp.GroupingId():
                    return _replace(node, self._grouping(node, ctx))
                # A FILTER's subqueries were checked with its condition above.
                case exp.Query():
                    self._fail(ctx, "Subqueries are not supported on constellations yet", node)
                case exp.Agg(this=exp.Column() as column) if isinstance(
                    self._field(column, ctx), Metric
                ):
                    trusted = bool(column.meta.get(TRUSTED))
                    return _replace(node, self._expand_metric(column.this, ctx, trusted=trusted))
                case exp.Agg():
                    self._fail(ctx, "AGG on a constellation must reference a metric", node)
                case exp.Column() if isinstance(self._field(node, ctx), Metric):
                    # A metric has no value per row, so it's NULL, which lets e.g. a Superset
                    # virtual dataset list it as a column. Its leaves still pick the datasets.
                    if ctx.stack:
                        self._expand_metric(node.this, ctx)
                        return exp.null()
                    self._fail(ctx, "Metrics must be aggregated with AGG", node)
                case exp.Column() if self._is_joined(node):
                    # A PER's dimension, like a role in it.
                    if in_per(node):
                        return node
                    self._fail(
                        ctx, "Columns joined to a constellation must appear in GROUP BY", node
                    )
                case exp.Column():
                    self._fail(
                        ctx, "Constellation queries can only use roles and AGG(metric)", node
                    )
            return node

        return expr.copy().transform(rewrite, copy=False)

    def _grouping(
        self, grouping: exp.Grouping | exp.GroupingId, ctx: ConstellationContext
    ) -> exp.Expr:
        """
        GROUPING over the joined rows, from each key's GROUPING column, or 0 for a key every
        grouping set has, e.g. GROUPING(item.category, day) gives
        `_grouping_item_category * 2 + _grouping_day`.
        """
        bits: list[exp.Expr] = []
        for key in grouping.expressions:
            if (name := ctx.keys.get(key)) is None:
                self._fail(ctx, "GROUPING on a constellation must reference GROUP BY keys", key)
            column = ctx.grouping_columns.get(name)
            bits.append(exp.column(column, ctx.alias) if column else exp.Literal.number(0))
        return grouping_bits(bits)

    def _expand_metric(
        self,
        name: exp.Identifier,
        ctx: ConstellationContext,
        condition: exp.Expr | None = None,
        source: exp.Table | None = None,
        *,
        trusted: bool = False,
    ) -> exp.Expr:
        """
        Unfolds a metric into leaves and returns its expression over them, e.g.

            store_return_rate
            -> AGG(store_return_amount) / AGG(store_sales_amount)
            -> AGG(store_returns.return_amount) / AGG(store_sales.sales_amount)
            -> return_amount / sales_amount

        A metric built from other metrics unfolds them by calling this again. `condition` is
        passed down to every leaf, so a filtered ratio filters both its sides.

        Its parts are looked up in the queried constellation, then in `source`, the
        constellation defining the metric that uses them.
        """
        metric = resolve_metric(ctx.registry, ctx.constellation, name, source)
        if metric is None:
            self._fail(
                ctx,
                f"Unknown metric: {self._sql(ctx, ctx.constellation.name)}.{self._sql(ctx, name)}",
            )
        self._use(metric, ctx, trusted=trusted)
        key = (metric.constellation, name)
        if key in ctx.expanding:
            self._fail(
                ctx,
                f"Metric references itself: {self._sql(ctx, metric.constellation)}.{self._sql(ctx, name)}",
            )
        ctx.expanding.add(key)
        expr = metric.expr.copy()
        # E.g. `revenue.accounts.account_count` reads `accounts.account_count` on the fact
        # `revenue`.
        reads = {
            id(reference): (fact, members)
            for reference, fact, members in resolve_metric_references(
                metric, expr, lambda name: ctx.constellation.get_fact(name) is not None
            )
        }
        for window in expr.find_all(exp.Window):
            if window.find_ancestor(exp.Per) is None:
                self._fail(ctx, "Windows in metrics are not supported yet", window)

        def rewrite(node: exp.Expr) -> exp.Expr:
            match node:
                case exp.Filter(this=exp.Agg()):
                    self._fail(ctx, "FILTER on AGG in a metric is not supported yet", node)
                # `AGG(dataset.calculation)` is a leaf; `AGG(metric)` composes another metric.
                case exp.Agg(this=exp.Column() | exp.Dot() as path) if id(path) in reads:
                    table, parts = reads[id(path)]
                    agg = exp.Agg(this=column_path(*parts))
                    return self._leaf(table, agg, parts[-1].name, condition, ctx)
                case exp.Agg(this=exp.Column() as column):
                    part = self._expand_metric(
                        column.this, ctx, condition, metric.constellation, trusted=trusted
                    )
                    return _replace(node, part)
                case exp.Agg():
                    self._fail(
                        ctx, "AGG in a metric must reference a metric or a dataset field", node
                    )
                # A PER collapse keeps its shape, windows included, for _pushdown_per or the join.
                case exp.AggFunc() if per_argument(node) is not None or is_window_function(node):
                    return node
                # A FILTER belongs to its aggregate, so the branch computes both.
                case exp.AggFunc() | exp.Filter():
                    read = {
                        reads[id(path)][0] if id(path) in reads else None
                        for path in self._paths(node)
                    }
                    fact = read.pop() if len(read) == 1 else None
                    if fact is None:
                        self._fail(
                            ctx, "An aggregate in a metric must read from exactly one fact", node
                        )
                    # Inside the copied metric, so its paths are reused.
                    local = node.transform(
                        lambda n: column_path(*reads[id(n)][1]) if id(n) in reads else n,
                        copy=False,
                    )
                    return self._leaf(fact, local, name.name, condition, ctx)
                # Columns inside aggregates were replaced above, so this one is outside them, e.g.
                # a role in `AGG(m) * item.category` or a metric missing its AGG.
                case exp.Column() if node.find_ancestor(exp.Per) is None:
                    self._fail(
                        ctx, "Columns outside aggregates in metrics are not supported yet", node
                    )
                # A side of `+` or `-` may be filled with 0, see _fill_missing. Nested sums aren't,
                # nor a subquery's, whose arithmetic is plain SQL.
                case exp.Add() | exp.Sub() if node.find_ancestor(exp.Query) is None:
                    for side in ("this", "expression"):
                        _mark_fill(node, side)
                # Divisions use `a / NULLIF(b, 0)`, so a denominator of 0 gives NULL instead of an
                # error or infinity, e.g. `store_return_rate` for an item class with store sales of 0.
                # The numerator may be filled with 0 like a side of `+`, so a class with sales but
                # no returns has a return rate of 0. The denominator isn't: without sales, there's
                # no rate.
                case exp.Div():
                    node.set("safe", True)
                    if node.find_ancestor(exp.Query) is None:
                        _mark_fill(node, "this")
            return node

        expanded = expr.transform(rewrite, copy=False)
        # The queried constellation's overrides can change an imported metric's type. A metric
        # it doesn't have, e.g. one an imported metric reads, is typed where it's defined.
        queried = ctx.constellation
        queried_id = (
            field_id(queried.name, metric.name)
            if queried.get_column(metric.name) == metric
            else metric.id
        )
        typed_as_field(expanded, queried_id, metric.expr, ctx.registry)
        ctx.expanding.discard(key)
        mask = None if trusted else self._mask(metric, ctx)
        return expanded if mask is None else apply_mask(mask, metric.name, expanded)

    def _use(self, found: Metric | Role, ctx: ConstellationContext, *, trusted: bool) -> None:
        """
        Asks the guard whether the caller can use a field the query reads, and the constellation
        it's imported from, if it is. Its `where` filters the branches too,
        but its `having` can't apply to a query of another constellation.
        """
        if ctx.guard is None or trusted:
            return
        ctx.guard.require(
            found.permissions, exp.column(found.name, table=ctx.constellation.name.this)
        )
        if found.constellation in ctx.read_from:
            return
        ctx.read_from.add(found.constellation)
        source = ctx.registry.get_constellation(found.constellation)
        if source is None or source.name == ctx.constellation.name:
            return
        self._reach(source, ctx)
        permission = ctx.guard.permission(source.permissions)
        if permission is not None and permission.having is not None:
            self._fail(
                ctx,
                f"{self._sql(ctx, found.name)} is imported from {self._sql(ctx, source.name)}, "
                "whose permission has `having`, so it can only be queried there",
            )

    @staticmethod
    def _reach(constellation: ConstellationProxy, ctx: ConstellationContext) -> None:
        if ctx.guard is not None:
            ctx.guard.require(constellation.permissions, constellation.name)

    @staticmethod
    def _governed(ctx: ConstellationContext) -> bool:
        """
        Whether the permissions that apply replace those of the datasets the branches read: the
        queried constellation's own, or those of every constellation the query reads fields from.
        """
        guard = ctx.guard
        if guard is None:
            return False
        if guard.governs(ctx.constellation.permissions):
            return True
        sources = [ctx.registry.get_constellation(name) for name in ctx.read_from]
        return bool(sources) and all(
            source is not None and guard.governs(source.permissions) for source in sources
        )

    def _imported_rows(self, fact: exp.Table, ctx: ConstellationContext) -> list[exp.Expr]:
        """
        The `where` of each constellation the query reads fields from other than its own, for
        `fact`'s branch: the rows those fields read are filtered as they'd be there.
        """
        guard = ctx.guard
        rows: list[exp.Expr] = []
        for name in sorted(ctx.read_from - {ctx.constellation.name}, key=lambda name: name.sql()):
            source = ctx.registry.get_constellation(name)
            permission = guard.permission(source.permissions) if guard and source else None
            if source is None or permission is None or permission.where is None:
                continue
            # It's read as a query of this constellation, so its roles must be the same here.
            for column in permission.where.find_all(exp.Column):
                theirs = source.get_column(column.this)
                ours = ctx.constellation.get_column(column.this)
                if theirs is not None and (ours is None or ours.id != theirs.id):
                    self._fail(
                        ctx,
                        f"A permission of {self._sql(ctx, source.name)} reads "
                        f"{self._sql(ctx, column.this)}, which "
                        f"{self._sql(ctx, ctx.constellation.name)} doesn't import from it",
                    )
            alias = exp.to_identifier(ctx.alias, quoted=True)
            rows.append(self._translate(trusted_condition(permission.where, alias), fact, ctx))
        return rows

    @staticmethod
    def _mask(field: Metric | Role, ctx: ConstellationContext) -> exp.Expr | None:
        permission = ctx.guard.permission(field.permissions) if ctx.guard is not None else None
        return permission.mask if permission is not None else None

    def _pushdown_per(self, projections: list[exp.Expr], ctx: ConstellationContext) -> bool:
        """
        Makes each f(... PER (roles)) a leaf of the one fact its metrics read, e.g.
        AVG(AGG(store_sales_amount) PER (customer)) becomes AVG(AGG(sales_amount) PER (customer))
        on store_sales, which its branch computes like any dataset query with a PER.

        When any collapse reads several facts, none is pushed down: the branches are then
        grouped by the PER grain for the join, and a PER of their own would overlap it. Returns
        whether a PER is left to collapse over the join.
        """
        by_name = {leaf.name: leaf for leaf in ctx.leaves.values()}
        keys = {name: key for key, name in ctx.keys.items()}

        leaves: dict[int, list[Leaf]] = {}
        for projection in projections:
            for node in find_all_in_scope(projection, exp.AggFunc):
                if per_argument(node) is None:
                    continue
                if ctx.grouping_sets is not None:
                    self._fail(
                        ctx,
                        "PER with GROUPING SETS, CUBE or ROLLUP is not supported on constellations "
                        "yet",
                    )
                read = [
                    by_name[name]
                    for column in find_all_in_scope(node, exp.Column)
                    if (name := _joined_column(column, ctx.alias)) in by_name
                ]
                if not read:
                    self._fail(ctx, "PER on a constellation must aggregate a metric", node)
                if len({leaf.fact for leaf in read}) > 1:
                    return True
                leaves[id(node)] = read
        if not leaves:
            return False

        def as_roles(node: exp.Expr) -> exp.Expr:
            if (name := _joined_column(node, ctx.alias)) in keys:
                return keys[name].copy()
            return node

        def as_aggregates(node: exp.Expr) -> exp.Expr:
            if (name := _joined_column(node, ctx.alias)) in by_name:
                return self._filtered(by_name[name], ctx).copy()
            return node

        def rewrite(node: exp.Expr) -> exp.Expr:
            if id(node) not in leaves:
                return node
            fact = leaves[id(node)][0].fact
            pushed = self._translate(node.transform(as_roles), fact, ctx).transform(
                as_aggregates, copy=False
            )
            name = f"{node.key}_{leaves[id(node)][0].name}"
            return _replace(node, self._leaf(fact, pushed, name, None, ctx))

        for projection in projections:
            projection.transform(rewrite, copy=False)
        # A leaf only a pushed-down PER reads is computed inside that leaf.
        referenced = {
            _joined_column(column, ctx.alias)
            for projection in projections
            for column in find_all_in_scope(projection, exp.Column)
        }
        ctx.leaves = {key: leaf for key, leaf in ctx.leaves.items() if leaf.name in referenced}
        return False

    def _collapse_over_branches(
        self,
        projections: list[exp.Expr],
        facts: list[exp.Table],
        condition: exp.Expr | None,
        ctx: ConstellationContext,
    ) -> exp.Select:
        """
        Collapses the PERs over several datasets' metrics, e.g. AVG(AGG(margin) PER (customer))
        with margin = AGG(orders.order) - AGG(costs.cost): expand_per derives the grouping sets,
        the keys and the PER columns, and reads the branches grouped by them as its scan.
        """
        leaf_names = {leaf.name for leaf in ctx.leaves.values()}

        def read(node: exp.Expr) -> exp.Expr:
            # A metric outside a PER has one value per key row, read like a plain aggregate.
            if (
                _joined_column(node, ctx.alias) in leaf_names
                and node.find_ancestor(exp.AggFunc) is None
            ):
                return exp.Max(this=node)
            return node

        projections = [projection.transform(read, copy=False) for projection in projections]
        groups: list[tuple[exp.Expr, ...]] = [
            tuple(exp.column(name, ctx.alias) for name in ctx.keys.values())
        ]

        def scan(
            projections: list[exp.Expr],
            requested_groups: list[tuple[exp.Expr, ...]],
            needs: dict[str, list[tuple[exp.Expr, ...]]],
        ) -> exp.Select:
            return self._scan_branches(facts, condition, ctx, projections, requested_groups, needs)

        expanded = expand_over(projections, groups, scan, ctx.dialect)
        assert expanded is not None, "the projections hold a PER"
        return expanded[0]

    def _scan_branches(
        self,
        facts: list[exp.Table],
        condition: exp.Expr | None,
        ctx: ConstellationContext,
        projections: list[exp.Expr],
        requested_groups: list[tuple[exp.Expr, ...]],
        needs: dict[str, list[tuple[exp.Expr, ...]]],
    ) -> exp.Select:
        """
        The scan of a collapse over the branches: each branch grouped by the sets its leaves are
        read at, its keys and PER columns translated, full outer joined on them, and the
        projections over the joined rows, each leaf merged by MAX as in _join_branches and each
        GROUPING read from the branches, where the grouping happened.
        """
        keys = {name: key for key, name in ctx.keys.items()}
        by_name = {leaf.name: leaf for leaf in ctx.leaves.values()}
        taken = set(by_name)
        # A dimension as the projections write it, a key column or a role path, to its name.
        dims: dict[exp.Expr, str] = {}
        for group in requested_groups:
            for dim in group:
                if dim in dims:
                    continue
                if (name := _joined_column(dim, ctx.alias)) in keys:
                    dims[dim] = internal_alias(taken, name)
                elif (parts := self._role_parts(dim, ctx)) is not None:
                    dims[dim] = internal_alias(taken, "_".join(part.name for part in parts))
                elif any(
                    self._role_parts(path, ctx) is not None or self._is_joined(path)
                    for path in self._paths(dim)
                ):
                    dims[dim] = internal_alias(taken, "_per_dimension")
                else:
                    self._fail(ctx, "PER on a constellation can only use roles", dim)
        exprs = {name: keys.get(name, dim) for dim, name in dims.items()}
        grouping: dict[str, str] = {}
        # A branch groups by the sets the projections reading its leaves need.
        read_at: dict[exp.Table, dict[tuple[exp.Expr, ...], None]] = {}
        for projection in projections:
            groups = needs.get(projection.alias, requested_groups)
            for node in find_all_in_scope(projection, exp.Grouping, exp.Column):
                if isinstance(node, exp.Grouping):
                    name = dims[node.expressions[0]]
                    if name not in grouping:
                        grouping[name] = internal_alias(taken, f"_grouping_{name}")
                elif (name := _joined_column(node, ctx.alias)) in by_name:
                    read_at.setdefault(by_name[name].fact, {}).update(dict.fromkeys(groups))

        branch_names = self._branch_names(facts)
        per_columns = frozenset(name for name in dims.values() if name not in keys)
        branches = [
            self._branch(
                fact,
                condition,
                ctx,
                exprs,
                [
                    tuple(dims[dim] for dim in group)
                    for group in read_at.get(fact, dict.fromkeys(requested_groups))
                ],
                grouping,
                per_columns,
            ).subquery(branch_names[fact], copy=False)
            for fact in facts
        ]
        names = list(branch_names.values())
        columns = {
            name: self._coalesce(name, names) for name in (*dims.values(), *grouping.values())
        }
        leaf_alias = {name: branch_names[leaf.fact] for name, leaf in by_name.items()}

        def rewrite(node: exp.Expr) -> exp.Expr:
            if node in dims:
                return columns[dims[node]].copy()
            if isinstance(node, exp.Grouping):
                return columns[grouping[dims[node.expressions[0]]]].copy()
            if (name := _joined_column(node, ctx.alias)) in leaf_alias:
                column = exp.column(name, leaf_alias[name])
                aggregate = node.find_ancestor(exp.AggFunc)
                if aggregate is not None and not is_window_function(aggregate):
                    return column
                return exp.Max(this=column)
            return node

        scan = exp.select(
            *(projection.transform(rewrite, copy=False) for projection in projections), copy=False
        ).from_(branches[0], copy=False)
        scan = self._full_join(scan, branches, names, list(columns))
        return scan.group_by(
            *(column.copy() for column in columns.values() if column.find(exp.Column)),
            copy=False,
        )

    def _leaf(
        self,
        fact: exp.Table,
        expr: exp.Expr,
        name: str,
        condition: exp.Expr | None,
        ctx: ConstellationContext,
    ) -> exp.Expr:
        """
        Registers an aggregate over `fact` as a leaf and returns its joined column.

        The same aggregate always gets the same leaf, so `AGG(sales_amount)` on `store_sales` is
        computed once when both `store_sales_amount` and `store_return_rate` are selected. The
        leaf is called `name` when that's free, e.g. `sales_amount`, and gets a numbered suffix
        otherwise, e.g. `sales_amount_2` for a second dataset with a `sales_amount`.
        """
        self._dataset(fact, ctx)
        leaf_key = (fact, expr, condition)
        if (leaf := ctx.leaves.get(leaf_key)) is None:
            taken = {
                *ctx.keys.values(),
                *ctx.grouping_columns.values(),
                *(other.name for other in ctx.leaves.values()),
            }
            leaf = Leaf(fact=fact, expr=expr, name=find_new_name(taken, name), condition=condition)
            ctx.leaves[leaf_key] = leaf
        return exp.column(leaf.name, ctx.alias)

    def _join_branches(
        self, facts: list[exp.Table], condition: exp.Expr | None, ctx: ConstellationContext
    ) -> exp.Select:
        """
        Builds one branch per fact and joins them on the keys (step 2 in the class docstring).

        The result outputs each key and GROUPING column once, taken from whichever branch has
        it, and each leaf from the branch that computes it.
        """
        branch_names = self._branch_names(facts)
        branches = [
            self._branch(
                fact, condition, ctx, sets=ctx.grouping_sets, grouping=ctx.grouping_columns
            ).subquery(branch_names[fact], copy=False)
            for fact in facts
        ]
        names = list(branch_names.values())
        keys = {
            name: self._coalesce(name, names)
            for name in (*ctx.keys.values(), *ctx.grouping_columns.values())
        }
        # A NULL key is a proper group, e.g. sales with no customer, but `=` never matches NULL,
        # so with several branches it comes out as one row per branch. Grouping by the keys merges
        # them into one, like GROUP BY does, and MAX picks each column's only non-NULL value.
        # This assumes leaves are values MAX accepts: Postgres, for one, has no MAX(boolean), so
        # a metric like BOOL_OR(...) only merges on engines that do.
        merge = bool(keys) and len(branches) > 1
        outputs = [exp.alias_(key, name) if len(facts) > 1 else key for name, key in keys.items()]
        for leaf in ctx.leaves.values():
            column = exp.column(leaf.name, branch_names[leaf.fact])
            outputs.append(exp.alias_(exp.Max(this=column), leaf.name) if merge else column)
        joined = exp.select(*outputs, copy=False).from_(branches[0], copy=False)

        joined = self._full_join(joined, branches, names, list(keys))
        if merge:
            joined = joined.group_by(*keys.values(), copy=False)
        return joined

    @staticmethod
    def _branch_names(facts: list[exp.Table]) -> dict[exp.Table, str]:
        """
        Names each fact's branch by its name without its namespace, numbered when facts of two
        namespaces share it, e.g. `sales` and `sales_2`.
        """
        names: dict[exp.Table, str] = {}
        for fact in facts:
            names[fact] = find_new_name(set(names.values()), fact.name)
        return names

    def _full_join(
        self, joined: exp.Select, branches: list[exp.Subquery], names: list[str], keys: list[str]
    ) -> exp.Select:
        """Full outer joins branches after the first on keys."""
        for n, branch in enumerate(branches[1:], start=1):
            # A key can be missing from any earlier branch, so compare with all of them. Without
            # keys, every branch is a single row, so they all match.
            conditions = [
                exp.column(name, names[n]).eq(self._coalesce(name, names[:n])) for name in keys
            ]
            on = exp.and_(*conditions) if conditions else exp.true()
            joined = joined.join(branch, join_type="FULL OUTER", on=on, copy=False)
        return joined

    def _key_facts(self, condition: exp.Expr | None, ctx: ConstellationContext) -> list[exp.Table]:
        """
        Returns the facts a query without metrics reads its keys from: every fact whose
        dataset provides all the roles the query uses.

        The constellation stands for all its datasets stacked, so e.g.
        `SELECT customer.birth_year FROM universe GROUP BY 1` gives the birth years of the
        customers in `store_sales`, `catalog_sales` and the other datasets with a customer, and
        `ship_date.year` skips `store_sales`, which has no ship date.
        """
        roles = {
            parts[0]
            for expr in (*ctx.keys, condition, *(join.args.get("on") for join in ctx.joins))
            if expr is not None
            for path in self._paths(expr)
            if (parts := self._role_parts(path, ctx)) is not None
        }
        facts = [
            fact
            for fact in sorted(
                ctx.constellation.fact_names(), key=lambda name: (name.db, name.name)
            )
            if all(ctx.constellation.get_assignment(fact, role) is not None for role in roles)
        ]
        if not facts:
            names = ", ".join(sorted(self._sql(ctx, role) for role in roles))
            self._fail(ctx, f"No fact provides every role the query uses: {names}")
        return facts

    def _branch(
        self,
        fact: exp.Table,
        condition: exp.Expr | None,
        ctx: ConstellationContext,
        dims: dict[str, exp.Expr] | None = None,
        sets: list[tuple[str, ...]] | None = None,
        grouping: dict[str, str] | None = None,
        per_columns: frozenset[str] = frozenset(),
    ) -> exp.Query:
        """
        Builds the query for one fact: its keys and leaves over its dataset's rows that pass
        `condition`, with one row per key, or per row when stacking.

        For example, `store_sales` by `item.category` gives the sales amount per item category,
        with the category read through `store_sales`' own assignment for the `item` role.

        A query with grouping sets, or a collapse over the branches, asks for its own dims by
        name, the keys and any per_columns, grouped by the grouping sets of their names, and
        for GROUPING of some of them, named by grouping. A dim in none of the sets is NULL, with
        GROUPING 1. A dim the dataset assigns as a constant can't be grouped by, so its GROUPING
        is the literal of its membership, and when that differs between the sets, each set is its
        own select, whose GROUPING is always a literal.
        """
        if dims is None:
            dims = {name: expr for expr, name in ctx.keys.items()}
        dataset = self._dataset(fact, ctx)
        required = {name for group in sets for name in group} if sets is not None else dims.keys()
        translated = {
            name: (
                self._per_column(expr, fact, ctx)
                if name in per_columns
                else self._translate(expr, fact, ctx)
            )
            for name, expr in dims.items()
            if name in required
        }
        # Constant keys like `'store'` don't need grouping, and some engines reject or
        # misread `GROUP BY <literal>`.
        groupable = [name for name, expr in translated.items() if expr.find(exp.Column)]

        def leaves() -> list[exp.Expr]:
            projections = []
            for leaf in ctx.leaves.values():
                if leaf.fact != fact or ctx.stack:
                    continue
                projection = exp.alias_(self._filtered(leaf, ctx), leaf.name)
                if (mark := ctx.filled.get(leaf.name)) is not None:
                    projection.meta[FILL_MISSING] = mark
                projections.append(projection)
            return projections

        def query(
            projections: list[exp.Expr], group: exp.Group | None, order: exp.Order | None = None
        ) -> exp.Select:
            table = exp.table_(dataset.this, db=dataset.args["db"], catalog=ctx.catalog)
            alias = self._fact_alias(fact, ctx)
            if alias != dataset.this:
                table.set("alias", exp.TableAlias(this=alias.copy()))
            table.meta[TABLE_ARGUMENTS] = ctx.arguments
            if self._governed(ctx):
                table.meta[GOVERNED] = True
                permission = (
                    ctx.guard.permission(ctx.constellation.permissions) if ctx.guard else None
                )
                if permission is not None and permission.having is not None:
                    table.meta[GROUP_FILTERED] = True
            branch = exp.select(*projections, copy=False).from_(table, copy=False)
            for join in ctx.joins:
                # The copy keeps TO_ONE: a join that matches each of the constellation's rows at
                # most once does the same to the fact's.
                pushed = join.copy()
                if (on := join.args.get("on")) is not None:
                    pushed.set("on", self._translate(on, fact, ctx))
                branch.append("joins", pushed)
            for rows in self._imported_rows(fact, ctx):
                branch.where(rows, copy=False)
            if condition is not None:
                branch.where(self._translate(condition, fact, ctx), copy=False)
            branch.set("group", group)
            branch.set("order", order)
            if ctx.joins:
                # What the fact assigns and aggregates is written by its dataset's names, which
                # a joined source can have too.
                for column in list(find_all_in_scope(branch, exp.Column)):
                    if not column.meta.get(_JOINED):
                        column.replace(_prefixed(column, alias))
            # ExpandDatasetsRule expects qualified SQL. Keys are named after the query's output
            # names, which can match a column of the dataset, so they mustn't be read as alias
            # references. Its aliases are normalized names, which normalizing again could
            # change, so they're quoted.
            qualified = qualify(
                quote_identifiers(branch, dialect=ctx.dialect),
                schema=ctx.cluster,
                dialect=ctx.dialect,
                quote_identifiers=False,
                expand_alias_refs=False,
            )
            # Without leaves or a GROUP BY, e.g. just `'store' AS sales_channel`, the branch has a
            # row per row of the dataset, which the join would multiply by every other branch's
            # rows. The DISTINCT goes outside, since ExpandDatasetsRule rebuilds the dataset's
            # select without it.
            if ctx.leaves or ctx.stack or group is not None:
                return qualified
            return (
                exp.select("*")
                .from_(qualified.subquery(fact.name, copy=False), copy=False)
                .distinct()
            )

        def grouped(grouping_sets: list[tuple[str, ...]]) -> exp.Select:
            present = {name for grouping_set in grouping_sets for name in grouping_set}
            projections = [
                exp.alias_(
                    translated[name]
                    if name in present
                    else typed_null(translated[name].type if name in translated else None),
                    name,
                )
                for name in dims
            ]
            projections += leaves()
            projections += [
                exp.alias_(
                    exp.Grouping(expressions=[translated[dim].copy()])
                    if dim in groupable and dim in present and len(grouping_sets) > 1
                    else exp.Literal.number(0 if dim in present else 1),
                    name,
                )
                for dim, name in (grouping or {}).items()
            ]
            if not present and not ctx.leaves:
                # The empty set's row is an aggregate's, there even when no row passes, and
                # without leaves it's all literals, which need no rows.
                return exp.select(*projections, copy=False)
            group = group_of_sets(
                [
                    tuple(translated[name].copy() for name in grouping_set if name in groupable)
                    for grouping_set in grouping_sets
                ]
            )
            return query(projections, group)

        if sets is not None:
            # GROUPING can't tell a set's dims from the rest when a dim isn't grouped by, as the
            # dataset assigns it a constant, or when two dims are grouped by one expression, as
            # the dataset assigns them alike, e.g. day and order_day both as ordered_at. Then
            # each set is its own select, whose GROUPING is a literal.
            assigned = [translated[name] for name in required if name in groupable]
            if (len(sets) > 1 and len(set(assigned)) < len(assigned)) or any(
                name not in groupable and any(name not in grouping_set for grouping_set in sets)
                for name in required
            ):
                return exp.union(
                    *(grouped([grouping_set]) for grouping_set in sets), distinct=False, copy=False
                )
            return grouped(sets)

        projections: list[exp.Expr] = [
            exp.alias_(expr, name) for name, expr in translated.items()
        ] + leaves()
        if not projections:
            projections = [exp.Literal.number(1)]
        groupings = [translated[name] for name in groupable]
        group = exp.Group(expressions=groupings) if groupings and not ctx.stack else None
        order = None
        if ctx.order:
            order = exp.Order(
                expressions=[
                    exp.Ordered(**{**ordered.copy().args, "this": translated[name].copy()})
                    for name, ordered in ctx.order
                ]
            )
        return query(projections, group, order)

    def _per_column(self, expr: exp.Expr, fact: exp.Table, ctx: ConstellationContext) -> exp.Expr:
        """
        A PER column for a fact: the role path translated, or for a bare entity role the key of
        the relationship its assignment names, as a PER by that relationship takes.
        """
        parts = self._role_parts(expr, ctx)
        if parts is None or len(parts) > 1:
            return self._translate(expr, fact, ctx)
        role = ctx.constellation.get_column(parts[0])
        if role is None or not role.datatype or not role.datatype.is_type(exp.DType.REF):
            return self._translate(expr, fact, ctx)
        assignment = ctx.constellation.get_assignment(fact, parts[0])
        proxy = ctx.registry.get_dataset(self._dataset(fact, ctx))
        relationship = (
            proxy.get_column(assignment.expr.this)
            if assignment is not None
            and proxy is not None
            and isinstance(assignment.expr, exp.Column)
            else None
        )
        if not isinstance(relationship, Relationship):
            role = self._sql(ctx, parts[0])
            name = f"{self._sql(ctx, ctx.constellation.name)}.{role}"
            raise MissingRole(
                f"Fact {self._sql(ctx, fact)} does not provide role {name} as a relationship, "
                f"so its metrics can't be computed PER {role}. Leave {role} out of the PER, or "
                f"query only metrics whose facts relate to it"
            )
        if len(relationship.key) != 1:
            self._fail(ctx, "PER by a role with a composite key is not supported yet", expr)
        return next(iter(relationship.key.values())).copy()

    def _translate(self, expr: exp.Expr, fact: exp.Table, ctx: ConstellationContext) -> exp.Expr:
        """
        Rewrites an expression over roles, i.e. a key, the WHERE or a FILTER condition, for
        `fact`, replacing each role with the fact's assignment for it, e.g.

            customer.birth_year on store_sales            ->  customer.birth_year
            customer.birth_year on catalog_sales          ->  bill_customer.birth_year
            customer.birth_year // 10 on catalog_sales    ->  bill_customer.birth_year // 10
            sales_channel on store_sales                  ->  'store'
            ship_date on store_sales, stacked             ->  NULL

        since `catalog_sales` assigns the role `customer` as its `bill_customer` relationship,
        and `store_sales` assigns `sales_channel` as the constant `'store'`, and no `ship_date`,
        which is an error unless its rows are read stacked.
        """

        def rewrite(node: exp.Expr) -> exp.Expr:
            # A subquery's columns are its own tables', e.g. `c.customer`, but not
            # `universe.customer.birth_year`.
            correlated = node.find_ancestor(exp.Query) is not None
            if (correlated and not self._is_outer(node, ctx)) or (
                parts := self._role_parts(node, ctx)
            ) is None:
                return node
            role, *path = parts
            if (assignment := ctx.constellation.get_assignment(fact, role)) is None:
                # A stacked row is its fact's own, so it has no value for a role the fact doesn't
                # provide. A permission's condition is never read against one.
                if ctx.stack and not node.meta.get(TRUSTED):
                    return _replace(node, self._missing_role(role, path, ctx))
                raise MissingRole(self._missing_role_message(node, role, fact, ctx))
            # The branch reads the dataset by its own name, not the fact's.
            dataset = self._fact_alias(fact, ctx)
            assigned = (
                assignment.expr.transform(
                    lambda n: _prefixed(n, dataset) if isinstance(n, exp.Column) else n
                )
                if correlated
                else assignment.expr.copy()
            )
            if not path:
                field = ctx.constellation.get_column(role)
                is_reference = (
                    field is not None
                    and field.datatype is not None
                    and field.datatype.is_type(exp.DType.REF)
                )
                # The fact's relationship, which reads as its key, so facts line up on it.
                if is_reference:
                    return _replace(node, assigned)
                if field is not None:
                    assigned = self._as_role(assigned, role, fact, ctx)
                trusted = bool(node.meta.get(TRUSTED))
                mask = self._mask(field, ctx) if field is not None and not trusted else None
                return _replace(
                    node, assigned if mask is None else apply_mask(mask, role, assigned)
                )
            if not isinstance(assigned, exp.Column | exp.Dot):
                self._fail(
                    ctx,
                    f"Role {self._sql(ctx, role)} is not a relationship on fact "
                    f"{self._sql(ctx, fact)}",
                    assigned,
                )
            return exp.Dot.build([assigned, *path])

        def carry(node: exp.Expr) -> exp.Expr:
            # What stands for a role a permission reads is the permission's too: a condition
            # that is only a role, e.g. `where: is_public`, has no other node to tell it by.
            translated = rewrite(node)
            if translated is not node and node.meta.get(TRUSTED):
                trust(translated)
            return translated

        return expr.transform(carry)

    def _missing_role_message(
        self, node: exp.Expr, role: exp.Identifier, fact: exp.Table, ctx: ConstellationContext
    ) -> str:
        name = self._sql(ctx, role)
        missing = (
            f"Fact {self._sql(ctx, fact)} does not provide role "
            f"{self._sql(ctx, ctx.constellation.name)}.{name}"
        )
        # The caller can't change a permission, only the constellation's owner can.
        if node.meta.get(TRUSTED):
            return (
                f"{missing}, which a permission's condition reads, so the fact's rows can't be "
                f"checked against it. Ask the constellation's owner to assign {name} on the fact"
            )
        return (
            f"{missing}, so its metrics can't be grouped or filtered by {name}. Leave {name} "
            f"out of the query, or query only metrics whose facts provide it"
        )

    def _missing_role(
        self, role: exp.Identifier, path: list[exp.Identifier], ctx: ConstellationContext
    ) -> exp.Expr:
        null = exp.null()
        resolver = ctx.registry.type_resolver
        datatype = resolver.infer(field_id(ctx.constellation.name, role))
        for name in path:
            if (target := ref_target(datatype)) is None:
                return null
            datatype = resolver.infer(Id(Prefix.FIELD, (target, name)))
        if (target := ref_target(datatype)) is not None:
            # A relationship reads as its target's key, written as a fact with the role writes
            # it: each warehouse has its own STRUCT, and not all of them cast a NULL to it.
            names: list[exp.Identifier] = []
            if (entity := ctx.registry.get_entity(target)) is not None:
                names = list(entity.key)
            elif (dataset := ctx.registry.get_dataset(target)) is not None:
                names = list(key.fields()) if (key := first_key(dataset)) else []
            # A key of only conditions has no fields to be.
            if not names:
                return null
            # The target's row includes its key, so it types the fields.
            types = {
                column.this: column.kind
                for column in resolver.expand_type(datatype).expressions
                if not column.kind.is_type(exp.DType.UNKNOWN)
            }
            parts: dict[exp.Identifier, exp.Expr] = {
                name: exp.Cast(this=exp.null(), to=types[name].copy())
                if name in types
                else exp.null()
                for name in names
            }
            struct = key_struct(parts, types)
            value = exp.case().when(exp.false(), struct)
            # So expand_structs sorts and groups by its fields, as it does by a key's.
            value.meta[STRUCT] = struct.copy()
            return value
        null = typed_null(datatype)
        # The role's mask, as a fact with the role reads through it: it can give a NULL a value,
        # or the column another type.
        field = None if path else ctx.constellation.get_column(role)
        mask = self._mask(field, ctx) if field is not None else None
        return null if mask is None else apply_mask(mask, role, null)

    def _as_role(
        self, assigned: exp.Expr, role: exp.Identifier, fact: exp.Table, ctx: ConstellationContext
    ) -> exp.Expr:
        """
        A fact's `assigned` value for `role`, cast to the role's numeric type when the fact's own
        differs: the role is the common type of its facts, as a UNION ALL of them would be.
        """
        assignment = ctx.constellation.get_assignment(fact, role)
        assert assignment is not None
        typed_as_field(
            assigned,
            field_id(ctx.constellation.name, role),
            assignment.expr,
            ctx.registry,
        )
        resolver = ctx.registry.type_resolver
        try:
            own = resolver.expand_type(
                resolver.infer_assignment(assignment, self._dataset(fact, ctx))
            )
        except (SchemaError, OptimizeError):
            return assigned
        target = assigned.type
        # A fact's number is widened to the role's, e.g. an INT to a DOUBLE, which changes what
        # its operators compute. Text reads the same at any length, and other types are declared.
        numeric = exp.DataType.NUMERIC_TYPES
        if target is None or own == target or not {own.this, target.this} <= numeric:
            return assigned
        assigned.type = own
        cast = exp.Cast(this=assigned, to=target.copy())
        cast.type = target
        return cast

    @staticmethod
    def _fill_missing(projections: list[exp.Expr], ctx: ConstellationContext) -> None:
        """
        Fills each side of a metric's `+` or `-`, and each numerator of its `/`, with 0 that is a
        SUM or COUNT, like dbt's `safe_add`.

        A leaf is NULL for keys its fact has no rows for, so `AGG(revenue) - AGG(refunds)` becomes
        `COALESCE(revenue, 0) - COALESCE(refunds, 0)`, and a day without refunds gives its revenue.
        Likewise `AGG(refunds) / AGG(revenue)` is 0 for a day without refunds. Only a SUM or COUNT
        counts as 0 when missing, so a difference is NULL when a side is undefined, e.g.
        `MAX(amount)` on a day without orders, and so is a ratio without its denominator. A leaf's aggregate is only known
        once ExpandDatasetsRule resolves it, so the COALESCE gets a mark the leaf's branch carries
        too, and that rule decides. A PER collapsed over the join is a SUM or COUNT or not here,
        and that rule checks the leaves it reads for windows over aggregates. Runs once
        _pushdown_per has made each PER it can its leaf.
        """
        names = {leaf.name for leaf in ctx.leaves.values()}
        for projection in projections:
            for fill in list(find_all_in_scope(projection, exp.Coalesce)):
                if not fill.args.get(FILL_MISSING):
                    continue
                name = _joined_column(fill_operand(fill.this), ctx.alias)
                if name in names:
                    fill.set(FILL_MISSING, ctx.filled[name])
                # Its windows read the leaves, which are aggregates. A leaf it reads may compute a
                # window over aggregates itself, e.g. a LAG, which ExpandDatasetsRule resolves.
                elif sums_to_zero(fill.this) and find_in_scope(fill.this, exp.Window) is None:
                    read = {
                        ctx.filled[name]: None
                        for column in find_all_in_scope(fill.this, exp.Column)
                        if (name := _joined_column(column, ctx.alias)) in names
                    }
                    fill.set(FILL_MISSING, tuple(read) or None)
                else:
                    fill.replace(fill.this)

    def _dataset(self, fact: exp.Table, ctx: ConstellationContext) -> exp.Table:
        """The dataset of the fact named `fact`, e.g. `events` for `visits`."""
        if (found := ctx.constellation.get_fact(fact)) is None:
            self._fail(
                ctx,
                f"Metrics read datasets through facts, and {self._sql(ctx, fact)} is "
                f"not a fact of constellation {self._sql(ctx, ctx.constellation.name)}",
            )
        dataset = found.dataset
        if ctx.registry.get_dataset(dataset) is None:
            self._fail(ctx, f"Unknown dataset in metric: {self._sql(ctx, dataset)}")
        return dataset

    def _fact_alias(self, fact: exp.Table, ctx: ConstellationContext) -> exp.Identifier:
        taken = {join.alias_or_name.lower() for join in ctx.joins}
        return reserve_name(self._dataset(fact, ctx).this, taken)

    def _role_parts(
        self, expr: exp.Expr, ctx: ConstellationContext
    ) -> tuple[exp.Identifier, ...] | None:
        """
        Returns the name path of a role reference, or None if `expr` isn't one.

        For example, `customer.birth_year` gives `("customer", "birth_year")`, and a metric such
        as `store_sales_amount` gives None.
        """
        if not isinstance(expr, exp.Column | exp.Dot) or self._is_joined(expr):
            return None
        # qualify writes role references as `universe.item.category`, so drop the alias.
        parts = list(path_names(expr))
        if parts and parts[0].name == ctx.alias:
            parts = parts[1:]
        if not parts or not isinstance(role := ctx.constellation.get_column(parts[0]), Role):
            return None
        self._use(role, ctx, trusted=bool(expr.meta.get(TRUSTED)))
        return tuple(parts)

    def _filtered(self, leaf: Leaf, ctx: ConstellationContext) -> exp.Expr:
        """
        Returns a leaf's aggregate with its condition translated for its dataset, e.g.
        `customer.birth_year > 1960` on `catalog_sales` gives
        `AGG(sales_amount) FILTER (WHERE bill_customer.birth_year > 1960)`. A filter the metric's
        own definition has keeps applying, combined with `AND`.
        """
        if leaf.condition is None:
            return leaf.expr
        condition = self._translate(leaf.condition, leaf.fact, ctx)
        if isinstance(leaf.expr, exp.Filter):
            own = leaf.expr.expression.this
            return exp.Filter(
                this=leaf.expr.this.copy(), expression=exp.Where(this=exp.and_(own, condition))
            )
        return exp.Filter(this=leaf.expr.copy(), expression=exp.Where(this=condition))

    def _check_condition(
        self, condition: exp.Expr, message: str, ctx: ConstellationContext
    ) -> None:
        """
        Fails unless `condition` only reads roles and the sources the query joins, since it's
        translated into each branch. A metric only has a value per key, after aggregating, and
        any other column, e.g. one of an outer query, would be read from each branch's own
        dataset instead.
        """
        # A subquery that doesn't read the constellation's rows is pushed down as is, e.g.
        # `item.brand IN (SELECT brand FROM ...)`, and each branch runs its own copy.
        for subquery in find_all_in_scope(condition, exp.Query):
            scopes = traverse_scope(subquery)
            own = {name for scope in scopes for name in scope.sources}
            for column in (column for scope in scopes for column in scope.columns):
                path: exp.Column | exp.Dot = column
                while isinstance(path.parent, exp.Dot):
                    path = path.parent
                # qualify can read an outer role as a field of the subquery's own table, e.g.
                # `universe.customer.birth_year` as `c.universe.customer.birth_year`.
                # TODO: an unqualified role, e.g. `item.category` read as `r.item.category`,
                # can't be told apart from the subquery's own relationship.
                if ctx.alias in (part.name for part in path.parts[1:-1]):
                    self._fail(
                        ctx, "Correlated subqueries are not supported on constellations yet", path
                    )
                if column.table not in own and (
                    column.table != ctx.alias or self._role_parts(path, ctx) is None
                ):
                    self._fail(
                        ctx,
                        "A correlated subquery on a constellation can only read its roles",
                        path,
                    )
        invalid = find_in_scope(condition, exp.AggFunc, exp.Window) or next(
            (
                path
                for path in self._paths(condition)
                if self._role_parts(path, ctx) is None and not self._is_joined(path)
            ),
            None,
        )
        if invalid:
            self._fail(ctx, message, invalid)

    @staticmethod
    def _is_joined(path: exp.Expr) -> bool:
        return any(column.meta.get(_JOINED) for column in path.find_all(exp.Column))

    @staticmethod
    def _is_outer(path: exp.Expr, ctx: ConstellationContext) -> bool:
        """
        Whether a path in a subquery reads the constellation, e.g. in

            WHERE EXISTS (SELECT 1 FROM c WHERE c.year = universe.customer.birth_year)

        but not in `... FROM (SELECT ...) AS universe WHERE universe.customer = 1`.
        """
        if not isinstance(path, exp.Column | exp.Dot):
            return False
        names = path_names(path)
        if not names or names[0].name != ctx.alias:
            return False
        select = path.find_ancestor(exp.Select)
        while select is not None:
            sources = [select.args.get("from_"), *select.args.get("joins", [])]
            if any(source and source.this.alias_or_name == ctx.alias for source in sources):
                return False
            select = select.find_ancestor(exp.Select)
        return True

    @staticmethod
    def _paths(expr: exp.Expr) -> list[exp.Expr]:
        """
        Returns the column paths in `expr`, each whole: sqlglot parses `customer.birth_year` as
        dots over the `customer` column, so that column gives the full `customer.birth_year`.
        Columns of a subquery belong to its own tables, so they're skipped.
        """
        paths = []
        for column in find_all_in_scope(expr, exp.Column):
            path: exp.Expr = column
            while isinstance(path.parent, exp.Dot):
                path = path.parent
            paths.append(path)
        return paths

    @staticmethod
    def _field(column: exp.Column, ctx: ConstellationContext) -> Metric | Role | None:
        """
        Returns the metric or role a column of the constellation names, e.g. the `Metric` for
        `store_sales_amount`. A column of any other table gives None.
        """
        if column.table and column.table != ctx.alias:
            return None
        return ctx.constellation.get_column(column.this)

    @staticmethod
    def _sql(ctx: ConstellationContext, name: exp.Expr) -> str:
        return name.sql(ctx.registry.dialect)

    @staticmethod
    def _coalesce(name: str, branches: list[str]) -> exp.Expr:
        """
        Reads a key from the first of the `branches`, by alias, that has it, since the key may be
        missing from any of them. A single branch's column is returned as is.
        """
        columns = [exp.column(name, branch) for branch in branches]
        if len(columns) == 1:
            return columns[0]
        return exp.Coalesce(this=columns[0], expressions=columns[1:])
