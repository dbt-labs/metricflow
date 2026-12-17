from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect, DialectType
from sqlglot.dialects.duckdb import DuckDB

from metricflow_sql.compiler.compiler import Compiler


def _compiler(**options: Any) -> Compiler:
    return Compiler(input_dialect="duckdb", output_dialect="duckdb", **options)


@dataclass
class StandIn:
    """Rewrites `SHOW <name>` to `SELECT '<name>' AS "<answer>"`, recording every statement."""

    answer: str = "Answer"
    answers: bool = True
    calls: list[tuple[str, DialectType, str | None, str | None]] = field(default_factory=list)

    def __call__(
        self, expression: exp.Expr, dialect: DialectType, catalog: str | None, db: str | None
    ) -> exp.Expr:
        self.calls.append((expression.sql(dialect="duckdb"), dialect, catalog, db))
        if not self.answers or not isinstance(expression, exp.Show):
            return expression
        return exp.select(exp.Literal.string(str(expression.this)).as_(self.answer))


def test_the_rules_query_is_compiled_in_the_statements_place() -> None:
    plan = _compiler(rewrite_rules=[StandIn()]).compile("SHOW TABLES", read_only=True)

    # The rule's query compiles as any other; its aliases name the result columns.
    assert "'TABLES' AS \"answer\"" in plan.out_sql
    assert plan.projection_names is None
    assert plan.explain is False


def test_positional_columns_rename_the_rules_query() -> None:
    plan = _compiler(rewrite_rules=[StandIn()]).compile(
        "SHOW TABLES", read_only=True, positional_columns=True
    )

    assert 'AS "_0"' in plan.out_sql
    assert plan.projection_names == ("answer",)


def test_the_rule_is_passed_the_statement_its_dialect_and_the_defaults() -> None:
    rule = StandIn()

    _compiler(rewrite_rules=[rule]).compile(
        "SHOW TABLES", read_only=True, catalog="metrics", db="public"
    )

    ((sql, dialect, catalog, db),) = rule.calls
    assert sql == "SHOW TABLES"
    assert isinstance(Dialect.get_or_raise(dialect), DuckDB)
    assert catalog == "metrics"
    assert db == "public"


def test_the_rule_is_passed_the_compilers_defaults_without_arguments() -> None:
    rule = StandIn()

    _compiler(catalog="metrics", db="public", rewrite_rules=[rule]).compile(
        "SHOW TABLES", read_only=True
    )

    ((_, _, catalog, db),) = rule.calls
    assert catalog == "metrics"
    assert db == "public"


def test_a_rule_takes_only_the_arguments_it_names() -> None:
    def rule(expression: exp.Expr) -> exp.Expr:
        return exp.select("1 AS x") if isinstance(expression, exp.Show) else expression

    assert '1 AS "x"' in _compiler(rewrite_rules=[rule]).compile("SHOW TABLES").out_sql


def test_explain_supports_only_a_query() -> None:
    with pytest.raises(ValueError, match="EXPLAIN supports only one query statement"):
        _compiler(rewrite_rules=[StandIn()]).compile("EXPLAIN SHOW TABLES")


def test_read_only_still_takes_one_statement() -> None:
    with pytest.raises(ValueError, match="Only one query statement is supported"):
        _compiler(rewrite_rules=[StandIn()]).compile("SHOW TABLES; SELECT 1", read_only=True)


def test_rules_apply_in_order() -> None:
    first = StandIn(answers=False)
    second = StandIn(answer="Second")
    third = StandIn(answer="Third")

    plan = _compiler(rewrite_rules=[first, second, third]).compile("SHOW TABLES", read_only=True)

    # Each rule sees the statement as the rules before it left it.
    assert first.calls[0][0] == "SHOW TABLES"
    assert second.calls[0][0] == "SHOW TABLES"
    assert third.calls[0][0].startswith("SELECT")
    assert 'AS "second"' in plan.out_sql


def test_an_unchanged_statement_compiles_as_without_rules() -> None:
    sql = "SELECT 1 AS x"

    assert (
        _compiler(rewrite_rules=[StandIn()]).compile(sql, read_only=True).out_sql
        == _compiler().compile(sql, read_only=True).out_sql
    )


def test_an_unchanged_statement_fails_as_without_rules() -> None:
    with pytest.raises(ValueError, match="Only one query statement is supported"):
        _compiler(rewrite_rules=[StandIn(answers=False)]).compile("SHOW TABLES", read_only=True)


def test_without_rules_a_show_statement_is_not_answered() -> None:
    with pytest.raises(ValueError, match="Only one query statement is supported"):
        _compiler().compile("SHOW TABLES", read_only=True)
