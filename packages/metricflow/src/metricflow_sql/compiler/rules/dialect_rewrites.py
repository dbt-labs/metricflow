"""
Rewrites a plan as its output dialect's warehouse needs, e.g. so it runs faster there, in one step.

This is a last resort. A rewrite belongs here only when it can't go into sqlglot: SQL that is
valid in the dialect but performs badly in its warehouse, e.g. BigQuery's IS NOT DISTINCT FROM in
a join, which it doesn't hash. If the dialect needs different SQL to mean the same thing, or
rejects the SQL sqlglot generates, that's a transpilation bug: fix it in sqlglot's generator for
the dialect instead.

Each rewrite names the node types it reads and the dialects it applies to. The step walks the plan
once, for the rewrites of the output dialect only, and doesn't walk it at all when there are none.
A rewrite gets a node of one of its types, exactly, and returns its replacement, or the node itself
to leave it. A replacement isn't walked again. The plan is typed by then, so a rewrite can read its
operands' types.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from sqlglot import exp
from sqlglot.dialects.bigquery import BigQuery
from sqlglot.dialects.dialect import Dialect, DialectType


@dataclass(frozen=True)
class DialectRewrite:
    nodes: tuple[type[exp.Expr], ...]
    dialects: tuple[type[Dialect], ...]
    rewrite: Callable[[exp.Expr], exp.Expr]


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
REWRITES: tuple[DialectRewrite, ...] = (
    DialectRewrite(nodes=(exp.NullSafeEQ,), dialects=(BigQuery,), rewrite=_expand_null_safe_join),
)


def rewrite_for_dialect(expression: exp.Expr, output_dialect: DialectType = None) -> exp.Expr:
    dialect = Dialect.get_or_raise(output_dialect)
    by_node: dict[type[exp.Expr], list[Callable[[exp.Expr], exp.Expr]]] = {}
    for rewrite in REWRITES:
        if isinstance(dialect, rewrite.dialects):
            for node in rewrite.nodes:
                by_node.setdefault(node, []).append(rewrite.rewrite)
    if not by_node:
        return expression

    def visit(node: exp.Expr) -> exp.Expr:
        for rewrite in by_node.get(type(node), ()):
            replacement = rewrite(node)
            if replacement is not node:
                return replacement
        return node

    return expression.transform(visit, copy=False)
