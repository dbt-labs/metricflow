"""The check that the SQL an agent answers with is one query that writes nothing, as dbt v2's."""

from __future__ import annotations

import pytest

from dbt_metricflow_sql.evals.readonly import NotReadOnly, read_only


@pytest.mark.parametrize(
    ("dialect", "sql"),
    [
        ("snowflake", "select 1"),
        ("snowflake", "with q as (select * from orders) select count(*) from q"),
        ("snowflake", "select a from t union all select b from u"),
        ("snowflake", "select * from t qualify row_number() over (partition by a order by b) = 1"),
        ("duckdb", "select * exclude (id) from orders"),
        ("bigquery", "select * from `project.dataset.orders`"),
        # Reading isn't writing, as in dbt v2: Wizard can read the same files with its own tools.
        ("duckdb", "select * from read_csv('seeds/orders.csv')"),
    ],
)
def test_queries_pass(dialect: str, sql: str) -> None:
    read_only(sql, dialect)


def test_what_runs_is_the_query_as_checked() -> None:
    """
    The query that runs is the checked statement printed back, without its comments, so text a
    warehouse reads differently from the parser never runs. DuckDB nests block comments, so it
    reads `drop table orders` here as a second statement, as the parser does.
    """
    assert read_only("select 1 limit 5;\n", "postgres") == "SELECT 1 LIMIT 5"
    assert read_only("select 1 /* ; drop table orders */", "duckdb") == "SELECT 1"
    with pytest.raises(NotReadOnly, match="has 2 statements"):
        read_only("select 1 /* /* */ -- */ ; drop table orders", "duckdb")


@pytest.mark.parametrize(
    ("dialect", "sql", "reason"),
    [
        ("snowflake", "delete from orders", "isn't a query"),
        ("snowflake", "create table t as select 1", "isn't a query"),
        ("snowflake", "select 1; drop table orders", "has 2 statements"),
        ("postgres", "select * into copy from orders", "writes data"),
        ("postgres", "select * from orders for update", "locks rows"),
        ("duckdb", "copy orders to 'out.csv'", "isn't a query"),
        ("postgres", "with gone as (delete from orders returning *) select * from gone", "writes"),
        ("duckdb", "insert into orders select * from orders", "isn't a query"),
        ("bigquery", "selec 1", "doesn't parse"),
        ("duckdb", "", "has 0 statements"),
    ],
)
def test_writes_are_refused(dialect: str, sql: str, reason: str) -> None:
    with pytest.raises(
        NotReadOnly, match=f"^the agent's SQL (must be one read-only query, and it )?{reason}"
    ):
        read_only(sql, dialect)


def test_dialects_are_dbts_adapter_types() -> None:
    """SQL Server's adapter is sqlglot's T-SQL."""
    assert read_only("select top 1 id from orders", "sqlserver") == "SELECT TOP 1 id FROM orders"
    # Any other adapter's SQL is checked as generic SQL, as dbt v2 checks it.
    assert read_only("select 1 as one", "nosuch") == "SELECT 1 AS one"
    with pytest.raises(NotReadOnly, match="isn't a query"):
        read_only("delete from orders", "nosuch")
