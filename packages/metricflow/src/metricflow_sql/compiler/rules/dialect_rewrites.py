"""
Rewrites a plan as its output dialect's warehouse needs, e.g. so it runs faster there.

This is a last resort. A rewrite belongs here only when it can't go into sqlglot: SQL that is
valid in the dialect but performs badly in its warehouse, e.g. BigQuery's IS NOT DISTINCT FROM in
a join, which it doesn't hash, or a setting the whole query needs, e.g. ClickHouse's
`join_use_nulls`. If the dialect needs different SQL to mean the same thing, or rejects the SQL
sqlglot generates, that's a transpilation bug: fix it in sqlglot's generator for the dialect
instead.

Only the output dialect's rewrites run. The plan is typed by then, so a rewrite can read its
operands' types.
"""

from __future__ import annotations

from sqlglot import exp
from sqlglot.dialects.bigquery import BigQuery
from sqlglot.dialects.clickhouse import ClickHouse
from sqlglot.dialects.dialect import Dialect, DialectType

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


# Only rewrites that can't go into sqlglot; see the module's docstring.
rewrite_for_dialect = NodeRules(
    NodeRule(nodes=(exp.NullSafeEQ,), apply=_expand_null_safe_join, dialects=(BigQuery,)),
)


def use_standard_nulls(expression: exp.Expr, output_dialect: DialectType = None) -> exp.Expr:
    """
    Sets `join_use_nulls` and `group_by_use_nulls` on a ClickHouse statement, so ClickHouse reads
    an outer join's unmatched values and a grouping set's rolled-up keys as NULL, as standard SQL
    does.

    By default, ClickHouse reads them as their types' defaults, e.g. `1970-01-01`, `0` or `''`.
    The plan relies on NULL, e.g. a full join's keys merged with COALESCE, so unmatched rows would
    merge into one `1970-01-01` row.

    This isn't for sqlglot: a setting applies to the whole query, which can mix joins MetricFlow
    builds itself with those of a dataset's SQL in ClickHouse's dialect; MetricFlow reads the whole
    plan as standard SQL.
    """
    if not isinstance(Dialect.get_or_raise(output_dialect), ClickHouse):
        return expression
    # A statement in parentheses, e.g. `(SELECT ...)`, takes them inside them.
    statement = expression.unnest() if isinstance(expression, exp.Subquery) else expression
    if isinstance(statement, exp.Query):
        statement.set(
            "settings",
            [
                exp.EQ(this=exp.var(name), expression=exp.Literal.number(1))
                for name in ("join_use_nulls", "group_by_use_nulls")
            ],
        )
    return expression
