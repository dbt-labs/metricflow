"""
Rewrites a plan as its output dialect's warehouse needs, e.g. so it runs faster there, in one step.

This is a last resort. A rewrite belongs here only when it can't go into sqlglot: SQL that is
valid in the dialect but performs badly in its warehouse, e.g. BigQuery's IS NOT DISTINCT FROM in
a join, which it doesn't hash, or a difference too nuanced to be worth the complexity in sqlglot,
e.g. ClickHouse's NULLs in outer joins. If the dialect needs different SQL to mean the same thing,
or rejects the SQL sqlglot generates, that's usually a transpilation bug: fix it in sqlglot's
generator for the dialect instead.

Only the output dialect's rewrites run. The plan is typed by then, so a rewrite can read its
operands' types.
"""

from __future__ import annotations

from collections.abc import Iterator

from sqlglot import exp
from sqlglot.dialects.bigquery import BigQuery
from sqlglot.dialects.clickhouse import ClickHouse

from metricflow_sql.utils.sql import NodeRule, NodeRules


def _expand_null_safe_join(condition: exp.Expr) -> exp.Expr:
    """
    Writes an IS NOT DISTINCT FROM that a join's ON is a conjunction of as an equality or both NULL:

        FROM a JOIN b ON a.d = b.d AND a.k IS NOT DISTINCT FROM b.k
        =>
        FROM a JOIN b ON a.d = b.d AND (a.k = b.k OR (a.k IS NULL AND b.k IS NULL))

    BigQuery hashes a join on an equality but not on IS NOT DISTINCT FROM, which it compares for
    each pair of rows instead, so a join of many rows, e.g. WITH FILL's of a spine with its
    partitions, can run for minutes rather than seconds.

    This isn't for sqlglot: BigQuery supports IS NOT DISTINCT FROM, so generating it is correct
    transpilation. The rewrite is an optimization for joins only, where it's safe.

    The two differ only where one operand is NULL, which IS NOT DISTINCT FROM reads as false and
    the rewrite as NULL; the ON of a join matches neither, so only its conjuncts are rewritten.
    They also differ for a NaN on both sides, which IS NOT DISTINCT FROM matches and = doesn't, so
    the rewrite needs one operand known not to be a float, which is never NaN. It repeats its
    operands, which a nondeterministic expression, e.g. RAND()'s, would read differently each time,
    so both must be columns.
    """
    assert isinstance(condition, exp.NullSafeEQ)
    left, right = condition.this, condition.expression
    if not (isinstance(left, exp.Column) and isinstance(right, exp.Column)):
        return condition
    if not (_is_never_nan(left) or _is_never_nan(right)):
        return condition
    node: exp.Expr = condition
    while isinstance(node.parent, (exp.And, exp.Paren)):
        node = node.parent
    if not (isinstance(node.parent, exp.Join) and node.arg_key == "on"):
        return condition
    return exp.paren(
        exp.or_(
            exp.EQ(this=left.copy(), expression=right.copy()),
            exp.and_(left.copy().is_(exp.null()), right.copy().is_(exp.null())),
        ),
        copy=False,
    )


def _is_never_nan(column: exp.Column) -> bool:
    """Whether the column's type is known and has no float, e.g. a STRUCT's field, to be NaN."""
    if column.type is None:
        return False
    return not any(
        t.this in exp.DataType.FLOAT_TYPES or t.this == exp.DType.UNKNOWN
        for t in column.type.find_all(exp.DataType)
    )


def _use_standard_nulls(query: exp.Expr) -> exp.Expr:
    """
    Sets ClickHouse to read an outer join's unmatched values and a rollup's keys as NULL, as the
    plan expects, rather than as their types' defaults, e.g. `1970-01-01`, `0` or `''`; and an
    aggregate over no rows, e.g. a filtered metric's, as NULL rather than `0` or `nan`.

    ClickHouse 26.6 and earlier can return wrong rows with `group_by_use_nulls`, when grouping sets
    read a table joined twice.
    """
    # Only the statement itself, inside any parentheses around it: its subqueries inherit them.
    parent = query.parent
    while isinstance(parent, exp.Subquery):
        parent = parent.parent
    if parent is None:
        for name in ("join_use_nulls", "group_by_use_nulls", "aggregate_functions_null_for_empty"):
            query.append("settings", exp.EQ(this=exp.var(name), expression=exp.Literal.number(1)))
    return query


def _guard_filtered_arguments(filtered: exp.Expr) -> exp.Expr:
    """
    Keeps a filtered aggregate's computed arguments off the rows its FILTER drops:

        SUM(intDiv(a, b)) FILTER (WHERE b <> 0)
        =>
        SUM(if(b <> 0, intDiv(a, b), defaultValueOfTypeName(toTypeName(intDiv(a, b))))) FILTER (WHERE b <> 0)

    ClickHouse runs FILTER as its -If combinator, which computes the arguments on every row, so one
    that raises on a dropped row, e.g. a division by zero, fails the query. CASE without the FILTER
    isn't enough: ClickHouse rewrites it into that same combinator.

    The other branch is a default of the argument's own type, not NULL: the type of an argument is
    often unknown here, and ClickHouse has no NULL for an array. The aggregate never reads it.
    Skipping the branch relies on ClickHouse's short circuit evaluation, on by default.

    Unguarded: aggregate parameters, which must stay constant; an argument that reads no column,
    is an untuple, or has an aggregate, a subquery or arrayJoin in it; and any argument under a
    condition with a subquery.
    """
    assert isinstance(filtered, exp.Filter)
    condition = filtered.expression.this
    # The walk visits the condition's copies too, so each level of subqueries would double it.
    if condition.find(exp.Query):
        return filtered
    aggregate = filtered.this
    while isinstance(aggregate, (exp.IgnoreNulls, exp.RespectNulls)):
        aggregate = aggregate.this
    # Collected first: replacing while walking would revisit the new nodes.
    for argument in list(_aggregate_arguments(aggregate)):
        # A column can't raise, and a constant raises with or without a guard.
        if isinstance(argument, (exp.Column, exp.Lambda)) or not argument.find(exp.Column):
            continue
        # A window's inner aggregate has run already, and a guard can't go inside it. A
        # subquery may have to stay constant, and would be copied at every level.
        if argument.find(exp.AggFunc, exp.Query):
            continue
        # arrayJoin runs whatever the condition says, and untuple expands into several arguments,
        # which toTypeName can't take.
        if argument.find(exp.Explode) or (
            isinstance(argument, exp.Anonymous) and argument.name == "untuple"
        ):
            continue
        type_name = exp.Anonymous(this="toTypeName", expressions=[argument.copy()])
        guarded = exp.Case(
            ifs=[exp.If(this=condition.copy(), true=argument.copy())],
            default=exp.Anonymous(this="defaultValueOfTypeName", expressions=[type_name]),
        )
        guarded.type = argument.type
        argument.replace(guarded)
    return filtered


def _aggregate_arguments(node: exp.Expr) -> Iterator[exp.Expr]:
    """
    Yields the expressions an aggregate reads from each row, looking through DISTINCT, ORDER BY,
    LIMIT and the like, and leaving out its parameters.
    """
    wrappers = (exp.Distinct, exp.IgnoreNulls, exp.Limit, exp.Order, exp.Ordered, exp.RespectNulls)
    for child in node.iter_expressions():
        if isinstance(child, wrappers):
            yield from _aggregate_arguments(child)
        elif not _is_parameter(child):
            yield child


def _is_parameter(argument: exp.Expr) -> bool:
    """Whether the argument is a parameter, e.g. the 0.9 of quantile(0.9)(x)."""
    if isinstance(argument.parent, (exp.ParameterizedAgg, exp.CombinedParameterizedAgg)):
        return argument.arg_key == "expressions"
    if isinstance(argument.parent, exp.Limit):
        return argument.arg_key == "expression"
    return argument.arg_key in ("quantile", "separator")


# Only rewrites that can't go into sqlglot; see the module's docstring.
rewrite_for_dialect = NodeRules(
    NodeRule(nodes=(exp.NullSafeEQ,), apply=_expand_null_safe_join, dialects=(BigQuery,)),
    NodeRule(
        nodes=(exp.Select, exp.Union, exp.Intersect, exp.Except),
        apply=_use_standard_nulls,
        dialects=(ClickHouse,),
    ),
    NodeRule(nodes=(exp.Filter,), apply=_guard_filtered_arguments, dialects=(ClickHouse,)),
)
