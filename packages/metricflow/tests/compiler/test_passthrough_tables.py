"""Passthrough lookups the YAML fixtures can't cover. Query cases are in fixtures/passthrough.yaml."""

from __future__ import annotations

from collections.abc import Sequence
from typing import override

import duckdb
import pytest
from sqlglot import exp
from sqlglot.dialects.dialect import NormalizationStrategy
from sqlglot.errors import SchemaError

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.passthrough import (
    PassthroughCatalog,
    PhysicalTable,
    TableLoader,
    choose_table,
    find_in_information_schema,
)

ORDERS = exp.table_("ORDERS", db="SALES", catalog="ANALYTICS")


def _physical(table: str) -> PhysicalTable:
    return PhysicalTable(exp.to_table(table, dialect="snowflake"), {})


def test_a_table_under_another_name_is_set_aside() -> None:
    # `_` is a wildcard in lookup patterns, so `sales_x` also finds `salesAx`.
    found = [_physical('"a"."salesAx"."orders"'), _physical('"a"."sales_x"."orders"')]

    assert choose_table(exp.table_("orders", db="sales_x", catalog="a"), found) == found[1]


def test_a_table_in_another_case_is_set_aside_unless_the_dialect_ignores_case() -> None:
    found = [_physical('"analytics"."sales"."orders"')]

    assert choose_table(ORDERS, found) is None
    orders = exp.table_("orders", db="sales", catalog="analytics")
    assert choose_table(orders, found, dialect="duckdb") == found[0]


def test_a_name_two_tables_have_is_ambiguous() -> None:
    found = [_physical('"ANALYTICS"."SALES"."ORDERS"'), _physical('"ANALYTICS"."SALES"."ORDERS"')]

    with pytest.raises(SchemaError, match="Ambiguous table"):
        choose_table(ORDERS, found)


def test_a_cluster_falls_back_once_for_each_catalog_it_lacks_by_its_name_as_read() -> None:
    names: list[str] = []

    def fallback(name: str) -> PassthroughCatalog:
        names.append(name)
        return PassthroughCatalog(Warehouse(), None, name)

    own = PassthroughCatalog(Warehouse(), None, "own")
    cluster = Cluster({"own": own}, fallback=fallback)

    assert cluster.get_catalog("own") is own
    assert cluster.get_catalog("ANALYTICS") is cluster.get_catalog("ANALYTICS")
    assert names == ["ANALYTICS"]


def test_a_clusters_own_catalogs_match_as_its_normalization_strategy_normalizes_them() -> None:
    own = PassthroughCatalog(Warehouse(), None, "own")
    cluster = Cluster(
        {"own": own}, fallback=Fallback(), normalization_strategy=NormalizationStrategy.UPPERCASE
    )

    assert cluster.get_catalog("OWN") is own
    # Only a quoted `"own"` normalizes to this, and goes to the fallback.
    assert cluster.get_catalog("own") is not own


class Fallback:
    def __call__(self, name: str) -> PassthroughCatalog:
        return PassthroughCatalog(Warehouse(), None, name)


class Warehouse(TableLoader):
    @override
    def find_tables(self, tables: Sequence[exp.Table]) -> Sequence[PhysicalTable | None]:
        return [None] * len(tables)

    @override
    def list_catalogs(self) -> Sequence[str]:
        return ()


def test_information_schema_finds_a_table_in_its_catalog_with_its_columns_in_order() -> None:
    connection = duckdb.connect()
    connection.execute(
        'CREATE SCHEMA "SALES";'
        'CREATE TABLE "SALES"."ORDERS" ("ID" BIGINT, "AMOUNT" DECIMAL(10, 2), "TAGS" VARCHAR[]);'
        "ATTACH ':memory:' AS archive;"
        'CREATE SCHEMA archive."SALES";'
        'CREATE TABLE archive."SALES"."ORDERS" ("ID" BIGINT);'
    )

    def find(catalog: str, name: str) -> PhysicalTable | None:
        table = exp.table_(name, db="sales", catalog=catalog)
        return find_in_information_schema(
            table, lambda sql: connection.execute(sql).fetchall(), dialect="duckdb"
        )

    found = find("memory", "orders")
    assert found is not None
    assert found.table.sql() == '"memory"."SALES"."ORDERS"'
    assert {name: column.datatype.sql("duckdb") for name, column in found.columns.items()} == {
        "ID": "BIGINT",
        "AMOUNT": "DECIMAL(10, 2)",
        "TAGS": "TEXT[]",
    }
    assert find("memory", "missing") is None
    archived = find("archive", "orders")
    assert archived is not None
    assert list(archived.columns) == ["ID"]
