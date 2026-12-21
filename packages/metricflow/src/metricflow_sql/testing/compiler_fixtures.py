"""Shared setup for the compiler test modules: the fixture cases and compilation helpers."""

from __future__ import annotations

import functools
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, cast, override

import duckdb
from sqlglot import exp, parse_one
from sqlglot.dialects.dialect import DialectType, NormalizationStrategy
from sqlglot.optimizer.optimizer import OptimizerFn

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.metadata import MetadataColumn
from metricflow_sql.compiler.catalog.passthrough import (
    PassthroughCatalog,
    PhysicalTable,
    TableLoader,
    WarehouseDefaults,
    find_in_information_schema,
)
from metricflow_sql.compiler.catalog.protocols import CatalogLike, ColumnLike, TableLike
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.compiler.compiler import ANALYZER_RULES, Compiler
from metricflow_sql.compiler.guard import Guard
from metricflow_sql.registry.registry import Registry
from metricflow_sql.testing import find
from metricflow_sql.testing.registries.catalogs import MODULES
from metricflow_sql.utils.normalize import normalizing_dialect

logger = logging.getLogger(__name__)

# Makes the guard a compilation runs behind, from the queried catalog's registry and the warehouse's defaults.
GuardFactory = Callable[[Registry, WarehouseDefaults | None], Guard]

SCHEMA = {
    "x": ("a", "b", "c", "s"),
    "y": ("a", "b", "c"),
    "z": ("a", "b"),
    "customer": ("c_customer_sk", "c_first_name", "c_birth_year"),
    "item": ("i_category",),
}


class SchemaTable(TableLike[ColumnLike]):
    """A warehouse table the semantic layer doesn't model, with untyped columns."""

    def __init__(self, name: str, columns: Sequence[str]) -> None:
        self._name = name
        self._columns = columns

    @property
    def name(self) -> str:
        return self._name

    def column_names(self) -> Sequence[exp.Identifier]:
        return [exp.to_identifier(column) for column in self._columns]

    def get_column(self, name: exp.Identifier) -> ColumnLike | None:
        if name.name not in self._columns:
            return None
        return MetadataColumn(exp.DType.UNKNOWN.into_expr())

    @override
    def get_column_type(self, name: exp.Identifier) -> exp.DataType:
        return exp.DType.UNKNOWN.into_expr()


@dataclass(frozen=True)
class SchemaCatalog(CatalogLike):
    """Warehouse tables by name, e.g. `SCHEMA`'s; any db holds them all."""

    tables: Mapping[str, Sequence[str]] = field(default_factory=lambda: SCHEMA)

    def get_table(self, table: exp.Table) -> TableLike[ColumnLike] | None:
        columns = self.tables.get(table.name)
        return SchemaTable(table.name, columns) if columns is not None else None


# Warehouse tables beside `memory`. Lowercase, as the registry normalizes names, except `"Name"`, which
# DuckDB matches ignoring case.
WAREHOUSE_TABLES = """
ATTACH ':memory:' AS shop;
CREATE SCHEMA shop.sales;
CREATE TABLE shop.sales.orders (id INT, amount DECIMAL(10, 2), customer_id INT);
INSERT INTO shop.sales.orders VALUES (1, 5.00, 565), (2, 0.50, 565), (3, 7.25, 1134);
CREATE TABLE shop.sales.customers (id INT, "Name" VARCHAR);
INSERT INTO shop.sales.customers VALUES (565, 'Ann'), (1134, 'Bob'), (3, 'Cy');
-- Sales by day, with gaps, and every day, for WITH FILL
CREATE TABLE shop.sales.daily (day INT, store VARCHAR, amount INT);
INSERT INTO shop.sales.daily VALUES (1, 'a', 3), (2, 'a', 1), (5, 'a', 4), (6, 'b', 2), (13, 'b', 5);
CREATE TABLE shop.sales.days (day INT, week INT);
INSERT INTO shop.sales.days SELECT day, (day - 1) // 7 + 1 FROM range(1, 15) AS t(day);
CREATE TABLE shop.sales.stores (store VARCHAR);
INSERT INTO shop.sales.stores VALUES ('a'), ('b'), ('c');
ATTACH ':memory:' AS archive;
CREATE SCHEMA archive.sales;
CREATE TABLE archive.sales.refunds (id INT, order_id INT);
INSERT INTO archive.sales.refunds VALUES (1, 3);
"""


@functools.cache
def warehouse() -> duckdb.DuckDBPyConnection:
    """One DuckDB database with the registries' data and `WAREHOUSE_TABLES`, shared by all tests."""
    connection = duckdb.connect(":memory:")
    for module in MODULES:
        if hasattr(module, "load_data"):
            module.load_data(connection)
    connection.execute(WAREHOUSE_TABLES)
    return connection


class WarehouseTables(TableLoader):
    """Looks up `warehouse()`'s tables."""

    @override
    def find_tables(self, tables: Sequence[exp.Table]) -> Sequence[PhysicalTable | None]:
        def run(sql: str) -> list[tuple[Any, ...]]:
            return warehouse().execute(sql).fetchall()

        return [find_in_information_schema(table, run, dialect="duckdb") for table in tables]

    @override
    def list_catalogs(self) -> Sequence[str]:
        # Not DuckDB's own `system` and `temp`.
        rows = (
            warehouse()
            .execute("SELECT database_name FROM duckdb_databases() WHERE NOT internal ORDER BY 1")
            .fetchall()
        )
        return [cast(str, name) for (name,) in rows]


# Each `compiler_cases` module's `CASES`.
CASES = [case for module in find("**/compiler_cases.py") for case in module.CASES]


def cluster(
    registries: Mapping[str, Registry],
    dialect: DialectType = None,
    normalization_strategy: NormalizationStrategy | None = None,
) -> Cluster:
    """
    Serves each registry as the catalog it's keyed by, `SCHEMA`'s tables in `memory`, and any
    other catalog from `warehouse()`, as a host with an engine does.
    """
    return Cluster(
        catalogs={
            "memory": SchemaCatalog(),
            **{name: SemanticCatalog(registry) for name, registry in registries.items()},
        },
        fallback=functools.partial(PassthroughCatalog, WarehouseTables(), dialect),
        normalization_strategy=normalization_strategy,
    )


def compiler_options(case: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
    """
    Returns the compiler options for a case: its file's, overridden by its own, e.g. a case can
    compile in another dialect with `compiler: {input_dialect: postgres, output_dialect: postgres}`.
    """
    return {**params.get("compiler", {}), **case.get("compiler", {})}


def compile_options(case: dict[str, Any], dialect: DialectType) -> dict[str, Any]:
    """
    Returns the case's `compile` mapping as `Compiler.compile` options: `time_zone`, or
    `system_functions`, which names sqlglot's node types, e.g. `CurrentUser: "'alice'"`, and parses
    each value in `dialect`.
    """
    options = dict(case.get("compile") or {})
    functions = options.get("system_functions")
    if functions is not None:
        options["system_functions"] = {
            _function_type(name): parse_one(source, read=dialect)
            for name, source in functions.items()
        }
    return options


def _function_type(name: str) -> type[exp.Func]:
    node = getattr(exp, name, None)
    if not (isinstance(node, type) and issubclass(node, exp.Func)):
        raise ValueError(f"Not a sqlglot function type: {name}")
    return node


def _assert_ast_integrity(expression: exp.Expr) -> exp.Expr:
    """Check node ownership before later rules can hide sharing by copying."""
    nodes = list(expression.walk())
    assert len({id(node) for node in nodes}) == len(nodes), "AST contains shared nodes"
    for node in nodes:
        for child in node.iter_expressions():
            assert child.parent is node, "AST child has an incorrect parent"
    return expression


def compile_sql(
    input_sql: str,
    registries: Mapping[str, Registry],
    analyzer_rules: Sequence[OptimizerFn] | None = None,
    *,
    guard: GuardFactory | None = None,
    compile_options: Mapping[str, Any] | None = None,
    **options: Any,
) -> str:
    """
    With `guard`, compiles behind the guard it makes for the queried catalog's registry. The
    warehouse's defaults are `warehouse`'s catalog and schema, e.g. `[memory]` for a catalog alone,
    or `[]` for none. `compile_options` go to `Compiler.compile`, the rest to the compiler.
    """
    warehouse_names = options.pop("warehouse", ("memory", "main"))
    options = {"input_dialect": "duckdb", "output_dialect": "duckdb", **options}
    # Names are read as the registry of the queried catalog normalizes them.
    registry = registries.get(options.get("catalog") or "")
    if registry is not None:
        options.setdefault("normalization_strategy", registry.normalization_strategy)
    # Normalize warehouse names as queries are normalized.
    strategy = options.get("normalization_strategy")
    dialect = options["input_dialect"]
    if strategy is not None:
        dialect = normalizing_dialect(dialect, strategy)
    compiler = Compiler(
        cluster=cluster(registries, dialect, strategy),
        analyzer_rules=analyzer_rules if analyzer_rules is not None else ANALYZER_RULES,
        **options,
    )
    compiler.planner_rules = tuple(
        step for rule in compiler.planner_rules for step in (rule, _assert_ast_integrity)
    )
    compiler.optimizer_rules = tuple(
        step for rule in compiler.optimizer_rules for step in (rule, _assert_ast_integrity)
    )
    if guard is None:
        return compiler.compile(input_sql, **(compile_options or {})).out_sql
    assert registry is not None
    defaults = (
        WarehouseDefaults(*(exp.to_identifier(name, quoted=True) for name in warehouse_names))
        if warehouse_names
        else None
    )
    return compiler.compile(
        input_sql, guard=guard(registry, defaults), warehouse=defaults, **(compile_options or {})
    ).out_sql
