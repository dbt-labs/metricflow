"""Casts the TPC-DS fixtures can't parse, as their registry is DuckDB."""

from __future__ import annotations

import pytest
from sqlglot import exp, parse_one

from metricflow_sql.compiler.rules.expand_datasets import fill_operand, sums_to_zero


@pytest.mark.parametrize(
    ("sql", "dialect", "filled"),
    [
        ("-CAST(SUM(x) AS DECIMAL(18, 2))", "duckdb", True),
        ("CAST(SUM(x) AS DATE)", "duckdb", False),
        ("TRY_CAST(SUM(x) AS TINYINT)", "duckdb", False),
        ("SAFE_CAST(SUM(x) AS INT64)", "bigquery", False),
        ("CAST(SUM(x) AS NUMBER(3, 0) DEFAULT NULL ON CONVERSION ERROR)", "oracle", False),
        ("CAST(SUM(x) AS MONEY)", "postgres", False),
        ("CAST(SUM(x) AS BIT)", "duckdb", False),
    ],
)
def test_a_cast_reads_the_sum_only_if_it_keeps_0(sql: str, dialect: str, filled: bool) -> None:
    assert isinstance(fill_operand(parse_one(sql, read=dialect)), exp.Sum) == filled


@pytest.mark.parametrize(
    ("datatype", "filled"),
    [("DECIMAL(7, 2)", True), ("BIGINT", True), (None, True), ("INTERVAL", False)],
)
def test_a_sum_is_filled_unless_its_type_can_t_be_0(datatype: str | None, filled: bool) -> None:
    total = parse_one("SUM(x)")
    if datatype is not None:
        total.type = exp.DataType.build(datatype)

    assert sums_to_zero(total) == filled
