from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import date
from typing import Any, cast

import duckdb
import pytest
from sqlglot import exp, parse
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import ParseError, SqlglotError

from metricflow_sql.compiler import compiler as compiler_module
from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.passthrough import WarehouseDefaults
from metricflow_sql.compiler.catalog.protocols import CatalogLike
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.compiler.compiler import ANALYZER_RULES, Compiler
from metricflow_sql.compiler.rules import expand_per as expand_per_module
from metricflow_sql.compiler.session import SessionUpdate
from metricflow_sql.objects.dataset import Calculation, Column, Table, View
from metricflow_sql.registry.memory import InMemoryRegistry
from metricflow_sql.schemas.load import Loader
from metricflow_sql.testing import names
from metricflow_sql.testing.compiler_fixtures import (
    CASES,
    compile_options,
    compile_sql,
    compiler_options,
    warehouse,
)
from metricflow_sql.testing.registries.catalogs import REGISTRIES
from metricflow_sql.testing.sql import parse_sql_with_source, result_rows
from metricflow_sql.testing.yaml_cases import block
from metricflow_sql.utils.normalize import strategy_of

logger = logging.getLogger(__name__)


def test_read_only_compilation_parses_once(monkeypatch: pytest.MonkeyPatch) -> None:
    parse_calls: list[str] = []
    original_parse = parse

    def tracking_parse(sql: str, read: str) -> list[exp.Expr | None]:
        parse_calls.append(sql)
        return original_parse(sql, read=read)

    monkeypatch.setattr(compiler_module, "parse", tracking_parse)

    plan = Compiler(input_dialect="trino").compile("SELECT 1", read_only=True)

    assert parse_calls == ["SELECT 1"]
    assert "SELECT" in plan.out_sql


def test_expand_per_skips_queries_without_per(monkeypatch: pytest.MonkeyPatch) -> None:
    """Listing a CUBE's 2^n grouping sets is only worth it for a PER."""

    def unexpected(group: exp.Group) -> list[tuple[exp.Expr, ...]]:
        raise AssertionError("normalize_group called without a PER")

    monkeypatch.setattr(expand_per_module, "normalize_group", unexpected)

    compile_sql(
        "SELECT id, customer_id, SUM(amount) FROM shop.sales.orders GROUP BY CUBE (id, customer_id)",
        REGISTRIES,
        catalog="jaffle",
        db="public",
    )


@pytest.mark.parametrize(
    "sql", ["CREATE TABLE t (x INT)", "SELECT 1; DROP TABLE t", "SELECT 1 AS x INTO made_table"]
)
def test_read_only_compilation_rejects_non_queries(sql: str) -> None:
    with pytest.raises(ValueError, match="Only one query statement is supported"):
        Compiler(input_dialect="trino").compile(sql, read_only=True)


def test_read_only_compilation_accepts_values() -> None:
    plan = Compiler(input_dialect="trino", output_dialect="duckdb").compile(
        "VALUES (1)", read_only=True
    )

    assert "VALUES" in plan.out_sql


def test_execute_immediate_binds_values_in_sql_order(
    warehouse_db: duckdb.DuckDBPyConnection,
) -> None:
    sql = """EXECUTE IMMEDIATE
        'WITH t AS (SELECT ? AS x) SELECT x, ?, ''?'', 2 * ? FROM t /* ? */'
        USING 'O''Brien', DATE '2024-05-12', 1 + 2;"""
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")
    row = warehouse_db.execute(compiler.compile(sql, read_only=True).out_sql).fetchone()
    assert row == ("O'Brien", date(2024, 5, 12), "?", 6)


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("EXECUTE IMMEDIATE 'SELECT ?'", "Expected 1 parameter values, got 0"),
        ("EXECUTE IMMEDIATE 'SELECT 1' USING 1", "Expected 0 parameter values, got 1"),
        ("EXECUTE IMMEDIATE 'SELECT ?' USING COUNT(*)", "USING requires constant expressions"),
        ("EXECUTE IMMEDIATE 'SELECT ?' USING x", "USING requires constant expressions"),
        ("EXECUTE IMMEDIATE 'SELECT ?' USING (SELECT 1)", "USING requires constant expressions"),
        ("EXECUTE IMMEDIATE 'SELECT 1; SELECT 2'", "expects one statement"),
        ("EXECUTE IMMEDIATE 'SELECT 1'; SELECT 2", "Only one query statement is supported"),
        ("EXECUTE IMMEDIATE 'CREATE TABLE t (x INT)'", "Only one query statement is supported"),
    ],
)
def test_execute_immediate_rejects_invalid_statements(sql: str, message: str) -> None:
    with pytest.raises((ParseError, ValueError), match=message):
        Compiler(input_dialect="trino").compile(sql, read_only=True)


_PREPARED = {"paged": "WITH t AS (SELECT ? AS x) SELECT x, ?, 'it''s', 2 * ? FROM t"}


def test_named_execute_binds_a_prepared_statements_values(
    warehouse_db: duckdb.DuckDBPyConnection,
) -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")
    sql = "EXECUTE paged USING 'O''Brien', DATE '2024-05-12', 1 + 2;"

    plan = compiler.compile(sql, read_only=True, prepared_statements=_PREPARED)

    assert warehouse_db.execute(plan.out_sql).fetchone() == (
        "O'Brien",
        date(2024, 5, 12),
        "it's",
        6,
    )


def test_named_execute_compiles_like_execute_immediate() -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")

    named = compiler.compile(
        "EXECUTE paged USING 1, 2",
        read_only=True,
        prepared_statements={"paged": "SELECT ?, ?, 'a,b'"},
    )
    immediate = compiler.compile(
        "EXECUTE IMMEDIATE 'SELECT ?, ?, ''a,b''' USING 1, 2", read_only=True
    )

    assert named.out_sql == immediate.out_sql


def test_named_execute_reads_a_quoted_statement_name() -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")

    plan = compiler.compile(
        'EXECUTE "my stmt" USING 1',
        read_only=True,
        prepared_statements={"my stmt": "SELECT ? AS x"},
    )

    assert plan.out_sql == compiler.compile("SELECT 1 AS x", read_only=True).out_sql


def test_named_execute_accepts_a_quoted_keyword_as_a_name() -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")

    plan = compiler.compile(
        'EXECUTE "IMMEDIATE" USING 1',
        read_only=True,
        prepared_statements={"IMMEDIATE": "SELECT ? AS x"},
    )

    assert plan.out_sql == compiler.compile("SELECT 1 AS x", read_only=True).out_sql


def test_named_execute_binds_an_unquoted_immediate_as_a_name() -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")

    plan = compiler.compile(
        "EXECUTE immediate USING 1",
        read_only=True,
        prepared_statements={"immediate": "SELECT ? AS x"},
    )

    assert plan.out_sql == compiler.compile("SELECT 1 AS x", read_only=True).out_sql


def test_named_execute_without_using_binds_a_statement_without_parameters(
    warehouse_db: duckdb.DuckDBPyConnection,
) -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")

    plan = compiler.compile(
        "EXECUTE greeting", read_only=True, prepared_statements={"greeting": "SELECT 'hello'"}
    )

    assert warehouse_db.execute(plan.out_sql).fetchone() == ("hello",)


@pytest.mark.parametrize(
    ("sql", "immediate"),
    [
        ("EXECUTE paged USING 1", "EXECUTE IMMEDIATE 'SELECT ? AS x' USING 1"),
        ("EXECUTE paged USING 1 -- paging", "EXECUTE IMMEDIATE 'SELECT ? AS x' USING 1 -- paging"),
        ("execute paged USING 1", "EXECUTE IMMEDIATE 'SELECT ? AS x' USING 1"),
    ],
)
def test_named_execute_is_case_insensitive_and_keeps_a_comment(sql: str, immediate: str) -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")

    plan = compiler.compile(sql, read_only=True, prepared_statements={"paged": "SELECT ? AS x"})

    assert plan.out_sql == compiler.compile(immediate, read_only=True).out_sql


def test_execute_immediate_ignores_prepared_statements() -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")
    sql = "EXECUTE IMMEDIATE 'SELECT ? AS x' USING 1"

    with_prepared = compiler.compile(sql, read_only=True, prepared_statements={"paged": "SELECT 2"})

    assert with_prepared.out_sql == compiler.compile(sql, read_only=True).out_sql


@pytest.mark.parametrize(
    ("sql", "prepared", "message"),
    [
        ("EXECUTE missing USING 1", _PREPARED, "Prepared statement not found: missing"),
        ("EXECUTE paged USING 1, 2", _PREPARED, "Expected 3 parameter values, got 2"),
        ("EXECUTE paged USING COUNT(*), 1, 2", _PREPARED, "USING requires constant expressions"),
        ("EXECUTE paged USING x, 1, 2", _PREPARED, "USING requires constant expressions"),
    ],
)
def test_named_execute_rejects_invalid_statements(
    sql: str, prepared: Mapping[str, str], message: str
) -> None:
    with pytest.raises((ParseError, ValueError), match=message):
        Compiler(input_dialect="trino").compile(sql, read_only=True, prepared_statements=prepared)


def test_named_execute_without_prepared_statements_is_rejected() -> None:
    # A bound EXECUTE would be the prepared statement's query; unbound, it is not a query.
    with pytest.raises(ValueError, match="Only one query statement is supported"):
        Compiler(input_dialect="trino").compile("EXECUTE foo", read_only=True)


@pytest.mark.parametrize("prepared", [None, {}, {"proc": "SELECT 1 AS x"}])
@pytest.mark.parametrize(
    ("dialect", "sql"),
    [
        ("snowflake", "EXECUTE TASK mytask"),
        ("postgres", "EXECUTE foo(1)"),
        # Procedure calls that sqlglot reads as `exp.Execute`, like Trino's named EXECUTE.
        ("tsql", "EXECUTE proc"),
        ("tsql", "EXEC proc"),
        ("fabric", "EXECUTE proc"),
        ("fabric", "EXEC proc"),
        ("teradata", "EXECUTE proc"),
        ("teradata", "EXEC proc"),
    ],
)
def test_other_dialects_execute_is_unchanged(
    dialect: str, sql: str, prepared: Mapping[str, str] | None
) -> None:
    with pytest.raises(ValueError, match="Only one query statement is supported"):
        Compiler(input_dialect=dialect).compile(sql, read_only=True, prepared_statements=prepared)


@pytest.mark.parametrize(
    "sql",
    [
        "EXECUTE p FOO BAR",
        "EXECUTE p USING",
        "EXECUTE p USING 1, ",
        "EXECUTE p USING 1 FROM t",
        "EXECUTE p USING 1 LIMIT 1",
        "EXECUTE p USING 1 AS x",
        "EXECUTE p USING 1 x",
    ],
)
def test_named_execute_rejects_a_tail_that_is_not_a_using_list(sql: str) -> None:
    with pytest.raises(ParseError):
        Compiler(input_dialect="trino").compile(
            sql, read_only=True, prepared_statements={"p": "SELECT ?"}
        )


def test_explain_compiles_the_query() -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")

    plan = compiler.compile("/* why */ explain SELECT 1 AS x", read_only=True)

    assert plan.explain
    assert plan.out_sql == compiler.compile("SELECT 1 AS x", read_only=True).out_sql


@pytest.mark.parametrize(
    "sql",
    ["EXPLAIN CREATE TABLE t (x INT)", "EXPLAIN EXPLAIN SELECT 1"],
)
def test_explain_rejects_non_queries(sql: str) -> None:
    with pytest.raises(ValueError, match="supports only one query statement"):
        Compiler(input_dialect="trino").compile(sql)


_VERSION: Mapping[type[exp.Func], exp.Expr] = {exp.CurrentVersion: exp.Literal.string("482")}


def _system_functions_compiler(**options: Any) -> Compiler:
    # Trino reads `version()` as `exp.CurrentVersion`.
    return Compiler(input_dialect="trino", output_dialect="bigquery", **options)


def test_system_functions_replace_a_mapped_node() -> None:
    plan = _system_functions_compiler().compile("SELECT version() AS v", system_functions=_VERSION)

    assert plan.out_sql == "SELECT\n  '482' AS `v`"


def test_system_functions_replace_each_occurrence_with_its_own_copy() -> None:
    value = exp.Literal.string("482")
    seen: list[exp.Expr] = []

    def collect(expression: exp.Expr) -> exp.Expr:
        seen.extend(expression.find_all(exp.Literal))
        return expression

    compiler = _system_functions_compiler(analyzer_rules=(collect, *ANALYZER_RULES))

    plan = compiler.compile(
        "SELECT version() AS v, current_version() AS w",
        system_functions={exp.CurrentVersion: value},
    )

    assert plan.out_sql == "SELECT\n  '482' AS `v`,\n  '482' AS `w`"
    assert len(seen) == 2
    assert all(literal is not value for literal in seen)
    assert seen[0] is not seen[1]
    assert value.parent is None


_ABS: Mapping[type[exp.Func], exp.Expr] = {exp.Abs: exp.Literal.number(42)}


def test_system_functions_replace_a_key_with_arguments() -> None:
    plan = _system_functions_compiler().compile("SELECT abs(-1 + 2) AS v", system_functions=_ABS)

    assert plan.out_sql == "SELECT\n  42 AS `v`"


def test_system_functions_replace_the_outer_of_nested_matches() -> None:
    plan = _system_functions_compiler().compile("SELECT abs(abs(-1)) AS v", system_functions=_ABS)

    assert plan.out_sql == "SELECT\n  42 AS `v`"


def test_system_functions_keep_the_replaced_nodes_comments() -> None:
    plan = _system_functions_compiler().compile(
        "SELECT version() /* from sigma */ AS v", system_functions=_VERSION
    )

    assert plan.out_sql == "SELECT\n  '482' AS `v` /* from sigma */"


def test_system_functions_replace_in_an_explained_query() -> None:
    plan = _system_functions_compiler().compile(
        "EXPLAIN SELECT version() AS v", system_functions=_VERSION
    )

    assert plan.explain
    assert plan.out_sql == "SELECT\n  '482' AS `v`"


def test_system_functions_replace_in_every_statement() -> None:
    plan = _system_functions_compiler().compile(
        "SELECT version() AS v; SELECT 1 AS x, version() AS w", system_functions=_VERSION
    )

    assert plan.out_sql == "SELECT\n  '482' AS `v`;\nSELECT\n  1 AS `x`,\n  '482' AS `w`"


@pytest.mark.parametrize("functions", [None, {}])
def test_without_system_functions_the_query_is_unchanged(
    functions: dict[type[exp.Func], exp.Expr] | None,
) -> None:
    plan = _system_functions_compiler().compile("SELECT version() AS v", system_functions=functions)

    assert plan.out_sql == "SELECT\n  CURRENT_VERSION() AS `v`"


def test_system_functions_leave_a_query_without_matches_as_it_is() -> None:
    registry = names.registry()
    registry.insert(Table(name=names.table("orders"), location=exp.to_table("shop.orders")))
    for name in ("id", "total"):
        registry.insert(
            Column(
                dataset=names.table("orders"),
                name=names.name(name),
                datatype=exp.DataType.build("INT"),
            )
        )
    compiler = _system_functions_compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}), catalog="metrics", db="public"
    )
    sql = "SELECT id, total FROM orders WHERE total > 0"

    plan = compiler.compile(sql, system_functions=_VERSION)

    assert plan.out_sql == compiler.compile(sql).out_sql
    assert "shop" in plan.out_sql


def test_system_functions_match_the_exact_type() -> None:
    # `TRY_CAST` is a `Cast`'s subclass.
    plan = _system_functions_compiler().compile(
        "SELECT CAST(1 AS INT) AS a, TRY_CAST(2 AS INT) AS b",
        system_functions={exp.Cast: exp.Literal.number(0)},
    )

    assert plan.out_sql == "SELECT\n  0 AS `a`,\n  SAFE_CAST(2 AS INT64) AS `b`"


@pytest.fixture(scope="module")
def warehouse_db() -> duckdb.DuckDBPyConnection:
    return warehouse()


@pytest.mark.parametrize(("case", "params"), CASES)
def test_compile(
    case: dict[str, object],
    overwrite: bool,
    params: dict[str, Any],
    warehouse_db: duckdb.DuckDBPyConnection,
    caplog: pytest.LogCaptureFixture,
) -> None:
    input_sql = str(case["input"])
    options = compiler_options(case, params)
    compile_kwargs = compile_options(case, options.get("input_dialect") or "duckdb")

    if "error" in case:
        with pytest.raises((ValueError, SqlglotError)) as error:
            compile_sql(
                input_sql,
                REGISTRIES,
                compile_options=compile_kwargs,
                **options,
            )
        if overwrite:
            case["error"] = str(error.value)
        else:
            assert str(error.value) == case["error"]
        return
    actual = compile_sql(input_sql, REGISTRIES, compile_options=compile_kwargs, **options)
    actual_warnings = [
        record.getMessage() for record in caplog.records if record.levelno == logging.WARNING
    ]

    if overwrite:
        case["output"] = block(actual)
        if actual_warnings:
            case["warnings"] = actual_warnings
        else:
            case.pop("warnings", None)
        return

    assert "output" in case, (
        "no expected output; run `task mfsql:overwrite-fixtures` to capture one"
    )
    assert actual == case["output"]
    assert actual_warnings == case.get("warnings", [])

    if params.get("check_rows"):
        assert "rows" in case, "these cases must define the rows they return"
    if "rows" in case:
        header, rows = result_rows(warehouse_db.execute(actual))
        expected_header, *expected_rows = cast(str, case["rows"]).split("\n")
        assert header == expected_header
        assert sorted(rows) == sorted(expected_rows)


def test_compile_reads_dialect_given_per_call() -> None:
    # Backtick identifiers are BigQuery's, and a Trino parse rejects them.
    compiler = Compiler(input_dialect="trino", output_dialect="bigquery")
    assert compiler.compile("SELECT 1 AS `my col`", input_dialect="bigquery").out_sql == (
        "SELECT\n  1 AS `my col`"
    )


def test_positional_columns_rename_only_the_output() -> None:
    # Looker names columns `view.field`, which BigQuery rejects, here beside a real `x__y` and a
    # duplicate name, which Trino allows.
    sql = (
        'SELECT t.x__y, t."x.y", t."x.y" FROM (VALUES (1, 2), (3, 4)) AS t(x__y, "x.y") '
        'ORDER BY "x.y" DESC'
    )
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")
    plan = compiler.compile(sql, read_only=True, positional_columns=True)

    assert plan.projection_names == ("x__y", "x.y", "x.y")
    result = duckdb.sql(plan.out_sql)
    assert result.columns == ["_0", "_1", "_2"]
    assert result.fetchall() == [(3, 4, 4), (1, 2, 2)]


def test_bigquery_renames_columns_starting_with_dollar() -> None:
    # BigQuery can't read a column named `$x`. `_x` is taken, so `$x` becomes `_x_2`, and `$X` is
    # the same column, as BigQuery compares column names ignoring case.
    sql = 'SELECT "$x", _x FROM (SELECT 1 AS "$x", 2 AS _x) AS t ORDER BY "$X"'
    compiler = Compiler(input_dialect="trino", output_dialect="bigquery")
    plan = compiler.compile(sql, read_only=True, positional_columns=True)

    assert plan.projection_names == ("$x", "_x")
    assert plan.out_sql == (
        "SELECT\n"
        "  `q`.`_x_2` AS `_0`,\n"
        "  `q`.`_x` AS `_1`\n"
        "FROM (\n"
        "  SELECT\n"
        "    `t`.`_x_2` AS `_x_2`,\n"
        "    `t`.`_x` AS `_x`\n"
        "  FROM (\n"
        "    SELECT\n"
        "      `t`.`_x_2` AS `_x_2`,\n"
        "      `t`.`_x` AS `_x`\n"
        "    FROM (\n"
        "      SELECT\n"
        "        1 AS `_x_2`,\n"
        "        2 AS `_x`\n"
        "    ) AS `t`\n"
        "  ) AS `t`\n"
        "  ORDER BY\n"
        "    `_x_2` NULLS LAST\n"
        ") AS `q`"
    )


def test_bigquery_keeps_table_and_struct_field_names_starting_with_dollar() -> None:
    # BigQuery reads these names; only column names starting with `$` are anonymous.
    sql = 'SELECT "$t".s."$f" AS v FROM (SELECT CAST(ROW(1) AS ROW("$f" INTEGER)) AS s) AS "$t"'
    compiler = Compiler(input_dialect="trino", output_dialect="bigquery")

    assert compiler.compile(sql, read_only=True).out_sql == (
        "SELECT\n"
        "  `$t`.`s`.`$f` AS `v`\n"
        "FROM (\n"
        "  SELECT\n"
        "    CAST(STRUCT(1) AS STRUCT<`$f` INT64>) AS `s`\n"
        ") AS `$t`"
    )


def test_bigquery_keeps_the_names_of_unnested_struct_fields_starting_with_dollar() -> None:
    # `$f` reads the unnested struct's field, whose name comes from its type; its own result
    # column is renamed.
    sql = 'SELECT u."$f" FROM UNNEST(ARRAY[CAST(ROW(1) AS ROW("$f" INTEGER))]) AS u'
    compiler = Compiler(input_dialect="trino", output_dialect="bigquery")

    assert compiler.compile(sql, read_only=True).out_sql == (
        "SELECT\n  `$f` AS `_f`\nFROM UNNEST([CAST(STRUCT(1) AS STRUCT<`$f` INT64>)])"
    )


@pytest.mark.parametrize(
    ("definition", "usage", "expected"),
    [
        pytest.param("a + b", "c * 2", 10, id="addition-under-multiplication"),
        pytest.param("a - b", "10 - c", 11, id="right-subtraction"),
        pytest.param("a + b", "-c", -5, id="unary-minus"),
        pytest.param("a = 2 OR b = 0", "c AND b = 0", False, id="or-under-and"),
        pytest.param("a BETWEEN 1 AND 3", "c = FALSE", False, id="between-under-equality"),
        pytest.param("NOT a = 2", "c = FALSE", True, id="not-under-equality"),
        pytest.param("a + b", "ABS(c)", 5, id="function-argument"),
        pytest.param("a + b", "LAG(c, 0) OVER (ORDER BY a)", 5, id="window-argument"),
        pytest.param("a + b", "c", 5, id="standalone-projection"),
    ],
)
def test_calculation_expansion_preserves_precedence(
    definition: str, usage: str, expected: int | bool
) -> None:
    registry = names.registry()

    registry.insert(Table(name=names.table("foo"), location=exp.to_table("physical_foo")))
    for name in ("a", "b"):
        registry.insert(
            Column(
                dataset=names.table("foo"),
                name=names.name(name),
                datatype=exp.DataType.build("INT"),
            )
        )

    field = Calculation(
        dataset=names.table("foo"),
        name=names.name("c"),
        expr=parse_sql_with_source(definition),
    )
    registry.insert(field)

    # Exercise the same substitution both directly and inside another calculation.
    registry.insert(
        Calculation(
            dataset=names.table("foo"),
            name=names.name("d"),
            expr=parse_sql_with_source(usage),
        )
    )

    original = field.expr.dump()
    compiler = Compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}, dialect="duckdb"),
        catalog="metrics",
        db="public",
        input_dialect="duckdb",
        output_dialect="duckdb",
    )
    plan = compiler.compile(f"SELECT {usage} AS direct, d AS chained FROM public.foo")

    with duckdb.connect() as connection:
        connection.execute("CREATE TABLE physical_foo AS SELECT 2 AS a, 3 AS b")
        assert connection.execute(plan.out_sql).fetchall() == [(expected, expected)]

    assert field.expr.dump() == original


@pytest.mark.parametrize(
    ("dialect", "column", "calculation", "query", "output_dialect", "expected"),
    [
        # The query keeps Trino's meaning: an integer divided by an integer is an integer.
        pytest.param(
            "bigquery",
            ("amount", "INT64"),
            None,
            "SELECT amount / 2 AS half FROM orders",
            "bigquery",
            "CAST(TRUNC(`orders`.`amount` / 2) AS INT64) AS `half`",
            id="query-division-bigquery",
        ),
        pytest.param(
            "bigquery",
            ("amount", "INT64"),
            None,
            "SELECT 7 / 2 AS half FROM orders",
            "bigquery",
            "DIV(7, 2) AS `half`",
            id="query-division-literals-bigquery",
        ),
        pytest.param(
            "duckdb",
            ("amount", "INT"),
            None,
            "SELECT amount / 2 AS half FROM orders",
            "duckdb",
            'CAST(TRUNC("orders"."amount" / 2) AS BIGINT) AS "half"',
            id="query-division-duckdb",
        ),
        # A DATE_ADD amount the query computes is written as it is: DuckDB adds
        # `INTERVAL (3.5) DAY` as 3 days, where rounding the amount would add 4.
        pytest.param(
            "duckdb",
            ("qty", "INT"),
            None,
            "SELECT date_add('day', qty * 0.5, DATE '2024-01-01') AS due FROM orders",
            "duckdb",
            'INTERVAL ("orders"."qty" * 0.5) DAY',
            id="date-add-computed-amount",
        ),
        # A declared type survives typing the query: DuckDB's BOOL_AND casts an operand it can't
        # tell is a boolean.
        pytest.param(
            "duckdb",
            ("flag", "BOOLEAN"),
            None,
            "SELECT BOOL_AND(flag) AS all_set FROM orders",
            "duckdb",
            'BOOL_AND("orders"."flag")',
            id="declared-column-type",
        ),
        # The query is typed in its input dialect: Trino's FLOOR of a DOUBLE is a DOUBLE, and
        # Databricks' a BIGINT, which would truncate the division.
        pytest.param(
            "databricks",
            ("price", "DOUBLE"),
            None,
            "SELECT FLOOR(price) / 2 AS half FROM orders",
            "databricks",
            "FLOOR(`orders`.`price`) / 2 AS `half`",
            id="query-in-input-dialect",
        ),
        # A calculation is typed in its own dialect: BigQuery's FLOOR is a FLOAT64.
        pytest.param(
            "bigquery",
            ("qty", "INT64"),
            {"expr": "FLOOR(qty)"},
            "SELECT calc / 2 AS half FROM orders",
            "bigquery",
            "FLOOR(`orders`.`qty`) / 2 AS `half`",
            id="calculation-in-its-dialect",
        ),
        # So are a calculation's own nodes: Trino's `qty / 2` is an integer division.
        pytest.param(
            "trino",
            ("qty", "INT"),
            {"expr": "qty / 2"},
            "SELECT SUM(calc) AS total FROM orders",
            "duckdb",
            'SUM((\n    CAST(TRUNC("orders"."qty" / 2) AS BIGINT)\n  )) AS "total"',
            id="calculation-nodes-trino",
        ),
        pytest.param(
            "duckdb",
            ("qty", "INT"),
            {"expr": "qty / 2"},
            "SELECT SUM(calc) AS total FROM orders",
            "duckdb",
            'SUM((\n    "orders"."qty" / 2\n  )) AS "total"',
            id="calculation-nodes-duckdb",
        ),
        # A calculation's declared type is the one its SQL is written by.
        pytest.param(
            "trino",
            ("qty", "INT"),
            {"expr": "qty", "datatype": "DOUBLE"},
            "SELECT calc / 2 AS half FROM orders",
            "duckdb",
            '"orders"."qty" / 2 AS "half"',
            id="declared-calculation-type",
        ),
        # sqlglot writes SQL by the operands' types: Postgres has no ROUND of a double precision to
        # a number of places, so it casts one.
        pytest.param(
            "trino",
            ("price", "DOUBLE"),
            None,
            "SELECT ROUND(price, 2) AS rounded FROM orders",
            "postgres",
            'ROUND(CAST("orders"."price" AS DECIMAL), 2) AS "rounded"',
            id="operand-types",
        ),
    ],
)
def test_compile_types_the_query(
    dialect: str,
    column: tuple[str, str],
    calculation: dict[str, str] | None,
    query: str,
    output_dialect: str,
    expected: str,
) -> None:
    strategy = strategy_of(dialect)
    dataset: dict[str, Any] = {
        "name": "orders",
        "source": {
            "location": "shop.orders",
            "columns": [{"name": column[0], "datatype": column[1]}],
        },
    }
    if calculation is not None:
        dataset["calculations"] = [{"name": "calc", **calculation}]
    fragment = {"schema_version": "v1", "bundle": "shop", "dialect": dialect, "datasets": [dataset]}
    registry = InMemoryRegistry(dialect=dialect, normalization_strategy=strategy)
    for definition in Loader(normalization_strategy=strategy).load_dict(fragment):
        registry.insert(definition)
    compiler = Compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}, normalization_strategy=strategy),
        catalog="metrics",
        db="public",
        input_dialect="trino",
        output_dialect=output_dialect,
        normalization_strategy=strategy,
    )

    assert expected in compiler.compile(query).out_sql


@pytest.mark.parametrize(
    ("constellation", "expected"),
    [
        pytest.param("base", 'ROUND("base"."leaf", 2)', id="defining"),
        # An override makes the imported `total` a DOUBLE, which Postgres can only ROUND to a
        # number of places as a DECIMAL.
        pytest.param(
            "overridden", 'ROUND(CAST("overridden"."leaf" AS DECIMAL), 2)', id="overridden"
        ),
    ],
)
def test_compile_types_an_imported_metric_in_the_queried_constellation(
    constellation: str, expected: str
) -> None:
    strategy = strategy_of("trino")
    fragment = {
        "schema_version": "v1",
        "bundle": "shop",
        "dialect": "trino",
        "datasets": [
            {
                "name": "orders",
                "source": {
                    "location": "shop.orders",
                    "columns": [{"name": "qty", "datatype": "INT"}],
                },
            }
        ],
        "constellations": [
            {
                "name": "base",
                "metrics": [
                    {"name": "leaf", "expr": "SUM(orders.qty)", "datatype": "INT"},
                    {"name": "total", "expr": "AGG(leaf)"},
                ],
                "facts": [{"dataset": "orders"}],
            },
            {
                "name": "overridden",
                "imports": [{"constellation": "base", "fields": "total"}],
                "metrics": [{"name": "leaf", "expr": "SUM(orders.qty)", "datatype": "DOUBLE"}],
                "facts": [{"dataset": "orders"}],
            },
        ],
    }
    registry = InMemoryRegistry(dialect="trino", normalization_strategy=strategy)
    for definition in Loader(normalization_strategy=strategy).load_dict(fragment):
        registry.insert(definition)
    compiler = Compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}, normalization_strategy=strategy),
        catalog="metrics",
        db="public",
        input_dialect="trino",
        output_dialect="postgres",
        normalization_strategy=strategy,
    )
    plan = compiler.compile(f"SELECT ROUND(AGG(total), 2) AS rounded FROM {constellation}")

    assert f'{expected} AS "rounded"' in plan.out_sql


@pytest.mark.parametrize(
    ("facts", "query", "output_dialect", "expected"),
    [
        # A constellation is the UNION ALL of its facts, so the role is the common type of their
        # fields, DOUBLE, and the INT branch is cast to it, as a view's UNION ALL would be.
        pytest.param(
            ("orders", "refunds"),
            "SELECT amount / 2 AS half FROM sales",
            "trino",
            ['CAST("orders"."amount" AS DOUBLE) / 2', '"refunds"."amount" / 2'],
            id="rows-trino",
        ),
        pytest.param(
            ("orders", "refunds"),
            "SELECT amount / 2 AS half FROM sales",
            "duckdb",
            ['CAST("orders"."amount" AS DOUBLE) / 2', '"refunds"."amount" / 2'],
            id="rows-duckdb",
        ),
        pytest.param(
            ("orders", "refunds"),
            "SELECT amount / 2 AS half FROM sales GROUP BY amount / 2",
            "trino",
            ['CAST("orders"."amount" AS DOUBLE) / 2', '"refunds"."amount" / 2'],
            id="group-by-trino",
        ),
        pytest.param(
            ("orders", "refunds"),
            "SELECT amount / 2 AS half FROM sales GROUP BY amount / 2",
            "duckdb",
            ['CAST("orders"."amount" AS DOUBLE) / 2', '"refunds"."amount" / 2'],
            id="group-by-duckdb",
        ),
        # With one fact the role is its field's type, so the branch reads it as it is.
        pytest.param(
            ("orders",),
            "SELECT amount / 2 AS half FROM sales",
            "trino",
            ['"orders"."amount" / 2'],
            id="one-fact",
        ),
    ],
)
def test_compile_casts_a_fact_to_its_roles_type(
    facts: tuple[str, ...], query: str, output_dialect: str, expected: list[str]
) -> None:
    strategy = strategy_of("trino")
    types = {"orders": "INT", "refunds": "DOUBLE"}
    fragment = {
        "schema_version": "v1",
        "bundle": "shop",
        "dialect": "trino",
        "datasets": [
            {
                "name": name,
                "source": {
                    "location": f"shop.{name}",
                    "columns": [
                        {"name": "id", "datatype": "INT"},
                        {"name": "amount", "datatype": datatype},
                    ],
                },
            }
            for name, datatype in types.items()
        ],
        "constellations": [
            {
                "name": "sales",
                "roles": [{"name": "amount"}],
                "facts": [
                    {"dataset": name, "roles": [{"name": "amount", "expr": "amount"}]}
                    for name in facts
                ],
            }
        ],
    }
    registry = InMemoryRegistry(dialect="trino", normalization_strategy=strategy)
    for definition in Loader(normalization_strategy=strategy).load_dict(fragment):
        registry.insert(definition)
    compiler = Compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}, normalization_strategy=strategy),
        catalog="metrics",
        db="public",
        input_dialect="trino",
        output_dialect=output_dialect,
        normalization_strategy=strategy,
    )
    out_sql = compiler.compile(query).out_sql

    for branch in expected:
        assert branch in out_sql
    assert "TRUNC" not in out_sql
    if len(facts) == 1:
        assert "CAST" not in out_sql


def test_a_datasets_tables_are_qualified_with_the_warehouses_defaults() -> None:
    registry = names.registry()
    registry.insert(Table(name=names.table("orders"), location=exp.to_table("shop.orders")))
    registry.insert(Table(name=names.table("items"), location=exp.to_table("items")))
    compiler = Compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}), catalog="metrics", db="public"
    )
    sql = "SELECT * FROM orders, items"

    plan = compiler.compile(
        sql, with_tables=True, warehouse=WarehouseDefaults(exp.to_identifier("analytics"))
    )

    # `items` names neither part, and a warehouse with no default schema can't read it.
    assert plan.tables == (("analytics", "shop", "orders"), ("items",))
    # Without the defaults, the warehouse fills in the missing parts itself.
    assert compiler.compile(sql, with_tables=True).tables == (("shop", "orders"), ("items",))


def test_only_a_views_warehouse_tables_are_qualified() -> None:
    registry = names.registry()
    sql = "WITH Recent AS (SELECT * FROM orders) SELECT * FROM recent, range(3) AS r(n)"
    registry.insert(View(name=names.table("recent_orders"), sql=sql, dialect="duckdb"))
    compiler = Compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}), catalog="metrics", db="public"
    )

    plan = compiler.compile(
        "SELECT * FROM recent_orders",
        warehouse=WarehouseDefaults(exp.to_identifier("analytics"), exp.to_identifier("shop")),
    )

    # Neither the CTE, though its reference differs in case, nor the table function.
    assert 'FROM "analytics"."shop"."orders"' in plan.out_sql
    assert 'FROM "recent", GENERATE_SERIES(0, 3)' in plan.out_sql


def _session_catalog_compiler() -> Compiler:
    catalogs: dict[str, CatalogLike] = {}
    for catalog, physical in (("default", "default_orders"), ("other-catalog", "other_orders")):
        registry = names.registry()
        registry.insert(Table(name=names.table("orders"), location=exp.to_table(physical)))
        registry.insert(
            Column(
                dataset=names.table("orders"),
                name=names.name("id"),
                datatype=exp.DataType.build("INT"),
            )
        )
        catalogs[catalog] = SemanticCatalog(registry)
    return Compiler(
        cluster=Cluster(catalogs),
        catalog="default",
        db="public",
        input_dialect="trino",
        output_dialect="duckdb",
    )


@pytest.mark.parametrize(
    ("catalog", "physical"), [(None, "default_orders"), ("other-catalog", "other_orders")]
)
def test_session_catalog_qualifies_tables_and_dataset_functions(
    catalog: str | None, physical: str
) -> None:
    compiler = _session_catalog_compiler()
    assert physical in compiler.compile("SELECT id FROM orders", catalog=catalog).out_sql
    # Binding only occurs when the unqualified table function is recognized as a dataset.
    assert physical in compiler.compile("SELECT id FROM orders()", catalog=catalog).out_sql


def test_session_time_zone_is_available_to_rules() -> None:
    seen: list[str | None] = []

    def capture(expression: exp.Expr, time_zone: str | None) -> exp.Expr:
        seen.append(time_zone)
        return expression

    compiler = Compiler(analyzer_rules=(capture,), planner_rules=(), input_dialect="trino")
    compiler.compile("SELECT 1", time_zone="America/New_York")
    compiler.compile("SELECT 1")
    assert seen == ["America/New_York", None]


def test_session_user_does_not_replace_model_calculation() -> None:
    registry = names.registry()
    registry.insert(Table(name=names.table("orders"), location=exp.to_table("physical_orders")))
    registry.insert(
        Calculation(
            dataset=names.table("orders"),
            name=names.name("owner"),
            expr=parse_sql_with_source("CURRENT_USER()"),
        )
    )
    compiler = _system_functions_compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}), catalog="metrics", db="public"
    )
    plan = compiler.compile(
        "SELECT current_user AS client, owner FROM orders",
        system_functions={exp.CurrentUser: exp.Literal.string("alice")},
    )
    assert "'alice'" in plan.out_sql
    assert "CURRENT_USER()" in plan.out_sql


def test_session_function_mapping_leaves_quoted_and_qualified_columns() -> None:
    compiler = Compiler(
        analyzer_rules=(), planner_rules=(), input_dialect="trino", output_dialect="trino"
    )
    plan = compiler.compile(
        'SELECT "current_user", t.current_user, t.current_schema FROM t',
        system_functions={
            exp.CurrentUser: exp.Literal.string("alice"),
            exp.CurrentSchema: exp.Literal.string("public"),
        },
    )
    assert "'alice'" not in plan.out_sql
    assert "'public'" not in plan.out_sql
    expression = parse(plan.out_sql, read="trino")[0]
    assert expression is not None
    assert len(list(expression.find_all(exp.Column))) == 3


def test_session_catalog_selects_dataset_binding_over_nonsemantic_default() -> None:
    compiler = _session_catalog_compiler()
    compiler.catalog = "missing"
    assert (
        "other_orders"
        in compiler.compile("SELECT id FROM orders()", catalog="other-catalog").out_sql
    )


_SESSION_UPDATE = SessionUpdate((("query_max_stage_count", "200"),), "SET SESSION")


def test_a_session_statement_hook_answers_without_sql() -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")

    plan = compiler.compile(
        "SET SESSION query_max_stage_count = 200",
        read_only=True,
        session_statement=_answer_session,
    )

    assert plan.out_sql == ""
    assert plan.session_properties == (("query_max_stage_count", "200"),)
    assert plan.update_type == "SET SESSION"
    assert plan.projection_names is None
    assert plan.tables is None


def test_without_a_session_statement_hook_a_set_statement_is_rejected() -> None:
    with pytest.raises(ValueError, match="Only one query statement is supported"):
        Compiler(input_dialect="trino").compile("SET SESSION a = 1", read_only=True)


def test_a_session_statement_hook_that_declines_leaves_the_query_as_it_is() -> None:
    compiler = Compiler(input_dialect="trino", output_dialect="duckdb")
    queried = compiler.compile("SELECT 1 AS x")

    plan = compiler.compile("SELECT 1 AS x", session_statement=_decline_session)

    assert plan.out_sql == queried.out_sql
    assert plan.session_properties is None
    assert plan.update_type is None


def test_explain_of_a_session_statement_is_rejected_with_a_hook() -> None:
    with pytest.raises(ValueError, match="EXPLAIN supports only one query statement"):
        Compiler(input_dialect="trino").compile(
            "EXPLAIN SET SESSION a = 1", session_statement=_answer_session
        )


def _answer_session(statement: exp.Expr, dialect: Dialect) -> SessionUpdate | None:
    return _SESSION_UPDATE


def _decline_session(statement: exp.Expr, dialect: Dialect) -> SessionUpdate | None:
    return None


@pytest.mark.parametrize("group_by", ["ALL", "region, name"])
def test_having_preserves_partition_by_excluding(group_by: str) -> None:
    sql = compile_sql(
        f"""
        SELECT region, name, SUM(AGG(purchases.revenue)) OVER (PARTITION BY EXCLUDING name) AS total
        FROM customers
        GROUP BY {group_by}
        HAVING AGG(purchases.revenue) > 0
        """,
        REGISTRIES,
        catalog="jaffle",
        db="public",
    )
    with duckdb.connect() as conn:
        assert sorted(conn.execute(sql).fetchall()) == [
            ("north", "Ada", 78),
            ("north", "Edsger", 78),
            ("south", "Grace", 8),
        ]
