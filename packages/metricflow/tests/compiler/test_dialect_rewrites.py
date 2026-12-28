from __future__ import annotations

import pytest

from metricflow_sql.compiler.compiler import Compiler
from metricflow_sql.testing.compiler_fixtures import compile_sql
from metricflow_sql.testing.registries.catalogs import REGISTRIES

_A = "(SELECT 1 AS x) AS a"
_B = "(SELECT 1 AS x, 2 AS y) AS b"
_SETTINGS = "\nSETTINGS join_use_nulls = 1, group_by_use_nulls = 1"


def _compile(sql: str, output_dialect: str = "clickhouse") -> str:
    return Compiler(input_dialect="trino", output_dialect=output_dialect).compile(sql).out_sql


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1 AS x",
        f"SELECT a.x, b.y FROM {_A} FULL OUTER JOIN {_B} ON a.x = b.x",
        "SELECT x, COUNT(*) AS n FROM (SELECT 1 AS x) AS t GROUP BY ROLLUP (x)",
        f"SELECT a.x FROM {_A} UNION ALL SELECT b.x FROM {_A} LEFT JOIN {_B} ON a.x = b.x",
        "SELECT 1 AS x INTERSECT SELECT 1 AS x",
    ],
)
def test_a_clickhouse_statement_reads_nulls(sql: str) -> None:
    out = _compile(sql)

    # Once, for the whole statement.
    assert out.endswith(_SETTINGS)
    assert out.count("SETTINGS") == 1


@pytest.mark.parametrize("sql", ["(SELECT 1 AS x)", "((SELECT 1 AS x))"])
def test_a_statement_in_parentheses_reads_nulls(sql: str) -> None:
    out = _compile(sql)

    # Inside them, once.
    assert out.count(_SETTINGS.strip()) == 1
    assert out.count("SETTINGS") == 1


@pytest.mark.parametrize("sql", ["VALUES (1)", "(VALUES (1))"])
def test_values_sets_nothing(sql: str) -> None:
    assert "SETTINGS" not in _compile(sql)


@pytest.mark.parametrize("dialect", ["duckdb", "trino"])
def test_other_dialects_set_nothing(dialect: str) -> None:
    assert "SETTINGS" not in _compile(
        f"SELECT a.x, b.y FROM {_A} FULL OUTER JOIN {_B} ON a.x = b.x", output_dialect=dialect
    )


def test_a_join_the_compiler_builds_reads_nulls() -> None:
    # The query has no join of its own: the compiler joins orders to customers.
    out = compile_sql(
        "SELECT name, AGG(purchases.revenue) AS revenue FROM customers GROUP BY name",
        REGISTRIES,
        catalog="jaffle",
        db="public",
        output_dialect="clickhouse",
    )

    assert "LEFT JOIN" in out
    assert out.endswith(_SETTINGS)
