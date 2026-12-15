from __future__ import annotations

import logging
from collections.abc import Callable

import pytest
from sqlglot import exp, parse_one
from sqlglot.dialects.dialect import NormalizationStrategy
from sqlglot.errors import OptimizeError, SchemaError

from metricflow_sql.compiler.catalog import information_schema
from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.information_schema import (
    column_metadata,
    schema_metadata,
    table_metadata,
)
from metricflow_sql.compiler.catalog.metadata import MetadataColumn, MetadataTable
from metricflow_sql.compiler.catalog.protocols import ColumnLike
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.compiler.compiler import Compiler
from metricflow_sql.objects.dataset import Column, Table
from metricflow_sql.testing import names
from metricflow_sql.testing.compiler_fixtures import SchemaCatalog

logger = logging.getLogger(__name__)

# Keep independent of the implementation to verify Trino's public result schema.
INFORMATION_SCHEMA_TABLE_COLUMNS = (
    "table_catalog",
    "table_schema",
    "table_name",
    "table_type",
)
INFORMATION_SCHEMA_SCHEMATA_COLUMNS = ("catalog_name", "schema_name")

# What `information_schema.columns` must declare: Trino 482's eight visible columns in its order,
# then its three hidden ones. The hidden-column stand-in below keeps its own list so the two move
# independently.
INFORMATION_SCHEMA_COLUMN_COLUMNS = (
    "table_catalog",
    "table_schema",
    "table_name",
    "column_name",
    "ordinal_position",
    "column_default",
    "is_nullable",
    "data_type",
    "comment",
    "extra_info",
    "column_comment",
)
INFORMATION_SCHEMA_COLUMN_TYPES = {"ordinal_position": exp.DType.BIGINT}
INFORMATION_SCHEMA_HIDDEN_COLUMN_COLUMNS = frozenset({"comment", "extra_info", "column_comment"})
INFORMATION_SCHEMA_VISIBLE_COLUMN_COLUMNS = tuple(
    column
    for column in INFORMATION_SCHEMA_COLUMN_COLUMNS
    if column not in INFORMATION_SCHEMA_HIDDEN_COLUMN_COLUMNS
)

# A stand-in for a metadata table with columns a client can name but `*` leaves out.
VISIBLE_COLUMNS = ("table_catalog", "table_schema", "table_name", "column_name", "data_type")
HIDDEN_COLUMNS = ("comment", "extra_info")


def _inventory(table: str = "metadata.inventory", engine: str = "metadata") -> MetadataTable:
    """information_schema.tables over a stand-in for the registry's storage."""
    return table_metadata(exp.select("*").from_(table), engine=engine)


def _schemas(table: str = "metadata.schemas", engine: str = "metadata") -> MetadataTable:
    """information_schema.schemata over a stand-in for the registry's storage."""
    return schema_metadata(exp.select("*").from_(table), engine=engine)


def _hidden_columns(
    table: str = "metadata.hidden_columns", engine: str = "metadata"
) -> MetadataTable:
    """A metadata table over a stand-in source, with a hidden column after the visible ones."""
    return MetadataTable(
        name="columns",
        columns={
            **{column: MetadataColumn(exp.DType.VARCHAR.into_expr()) for column in VISIBLE_COLUMNS},
            **{
                column: MetadataColumn(exp.DType.VARCHAR.into_expr(), hidden=True)
                for column in HIDDEN_COLUMNS
            },
        },
        source=exp.select("*").from_(table),
        engine=engine,
    )


def _projections(plan_out_sql: str) -> list[str]:
    """The names a planned query projects, e.g. what `*` expanded to."""
    query = parse_one(plan_out_sql)
    assert isinstance(query, exp.Query)
    return [select.alias_or_name for select in query.selects]


@pytest.fixture
def compiler() -> Compiler:
    registry = names.registry()
    registry.insert(Table(name=names.table("sales"), location=exp.to_table("memory.main.sales")))
    registry.insert(
        Column(
            dataset=names.table("sales"),
            name=names.name("country"),
            datatype=exp.DType.VARCHAR.into_expr(),
        )
    )

    return Compiler(
        cluster=Cluster(
            {
                "metrics": SemanticCatalog(registry, metadata_tables=[_inventory()]),
                "warehouse": SchemaCatalog({"sales": ("country",)}),
            },
        ),
        catalog="metrics",
        db="public",
        input_dialect="trino",
        output_dialect="bigquery",
        engine_dialects={"metadata": "postgres"},
    )


@pytest.fixture
def hidden_compiler() -> Compiler:
    """A compiler whose catalog serves a metadata table with hidden columns."""
    return Compiler(
        cluster=Cluster(
            {"metrics": SemanticCatalog(names.registry(), metadata_tables=[_hidden_columns()])}
        ),
        catalog="metrics",
        db="public",
        input_dialect="trino",
        output_dialect="bigquery",
        engine_dialects={"metadata": "postgres"},
    )


@pytest.fixture
def schemata_compiler() -> Compiler:
    """A compiler whose catalog serves information_schema.schemata."""
    return Compiler(
        cluster=Cluster(
            {"metrics": SemanticCatalog(names.registry(), metadata_tables=[_schemas()])}
        ),
        catalog="metrics",
        db="public",
        input_dialect="trino",
        output_dialect="bigquery",
        engine_dialects={"metadata": "postgres"},
    )


@pytest.fixture
def columns_compiler() -> Compiler:
    """A compiler whose catalog serves information_schema.columns with Trino's columns."""
    return Compiler(
        cluster=Cluster(
            {
                "metrics": SemanticCatalog(
                    names.registry(),
                    metadata_tables=[
                        column_metadata(
                            exp.select("*").from_("metadata.columns"), engine="metadata"
                        )
                    ],
                )
            }
        ),
        catalog="metrics",
        db="public",
        input_dialect="trino",
        output_dialect="bigquery",
        engine_dialects={"metadata": "postgres"},
    )


def test_metadata_schema(compiler: Compiler) -> None:
    table = compiler.cluster.get_table("metrics.information_schema.tables")
    assert tuple(name.name for name in table.column_names()) == INFORMATION_SCHEMA_TABLE_COLUMNS
    assert all(
        table.get_column_type(name) == exp.DType.VARCHAR.into_expr()
        for name in table.column_names()
    )


@pytest.mark.parametrize(
    ("build", "name", "columns", "types", "hidden"),
    [
        (table_metadata, "tables", INFORMATION_SCHEMA_TABLE_COLUMNS, {}, frozenset()),
        (
            column_metadata,
            "columns",
            INFORMATION_SCHEMA_COLUMN_COLUMNS,
            INFORMATION_SCHEMA_COLUMN_TYPES,
            INFORMATION_SCHEMA_HIDDEN_COLUMN_COLUMNS,
        ),
        (schema_metadata, "schemata", INFORMATION_SCHEMA_SCHEMATA_COLUMNS, {}, frozenset()),
    ],
)
def test_each_metadata_table_declares_trinos_columns(
    build: Callable[..., MetadataTable],
    name: str,
    columns: tuple[str, ...],
    types: dict[str, exp.DType],
    hidden: frozenset[str],
) -> None:
    table = build(exp.select("*").from_(f"metadata.{name}"), engine="metadata")

    assert table.name == name
    # The mapping keeps the declared order, which `*` expands in and clients read positionally.
    assert tuple(table.columns) == columns
    assert {column: table.get_column_type(exp.to_identifier(column)) for column in columns} == {
        column: types.get(column, exp.DType.VARCHAR).into_expr() for column in columns
    }
    # Exactly these columns are hidden; `*` leaves them out and a query may still name them.
    assert {column for column in columns if table.columns[column].hidden} == hidden


def test_star_over_schemata_returns_both_columns(schemata_compiler: Compiler) -> None:
    plan = schemata_compiler.compile(
        "SELECT * FROM metrics.information_schema.schemata", read_only=True
    )

    assert plan.engine == "metadata"
    assert _projections(plan.out_sql) == list(INFORMATION_SCHEMA_SCHEMATA_COLUMNS)


def test_star_over_columns_returns_trinos_visible_columns(columns_compiler: Compiler) -> None:
    plan = columns_compiler.compile(
        "SELECT * FROM metrics.information_schema.columns", read_only=True
    )

    assert plan.engine == "metadata"
    assert _projections(plan.out_sql) == list(INFORMATION_SCHEMA_VISIBLE_COLUMN_COLUMNS)


@pytest.mark.parametrize("column", sorted(INFORMATION_SCHEMA_HIDDEN_COLUMN_COLUMNS))
@pytest.mark.parametrize("qualify", [False, True])
def test_columns_hidden_column_can_be_selected_by_name(
    columns_compiler: Compiler, column: str, qualify: bool
) -> None:
    source = (
        "metrics.information_schema.columns AS c"
        if qualify
        else "metrics.information_schema.columns"
    )
    selected = f"c.{column}" if qualify else column

    plan = columns_compiler.compile(f"SELECT {selected} FROM {source}", read_only=True)

    assert plan.engine == "metadata"
    assert _projections(plan.out_sql) == [column]


def test_columns_definitions_apply_to_columns_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`columns`' own definitions, not the other tables', set a name's type and visibility."""
    # `table_name` is a column of both `tables` and `columns`, `schema_name` one of `schemata`.
    monkeypatch.setattr(
        information_schema,
        "COLUMN_TYPES",
        {"table_name": exp.DType.BIGINT, "schema_name": exp.DType.BIGINT},
    )
    monkeypatch.setattr(
        information_schema, "HIDDEN_COLUMN_COLUMNS", frozenset({"table_name", "schema_name"})
    )

    columns = column_metadata(exp.select("*").from_("metadata.columns"), engine="metadata")
    tables = table_metadata(exp.select("*").from_("metadata.tables"), engine="metadata")
    schemata = schema_metadata(exp.select("*").from_("metadata.schemata"), engine="metadata")
    bigint = exp.DataType.build("BIGINT")
    varchar = exp.DataType.build("VARCHAR")

    assert columns.get_column_type(exp.to_identifier("table_name")) == bigint
    assert columns.columns["table_name"].hidden
    # The other columns of `columns` keep the defaults.
    assert columns.get_column_type(exp.to_identifier("column_name")) == varchar
    assert not columns.columns["column_name"].hidden
    # `tables` and `schemata` take no definitions, so a shared name keeps the defaults.
    assert tables.get_column_type(exp.to_identifier("table_name")) == varchar
    assert not tables.columns["table_name"].hidden
    assert schemata.get_column_type(exp.to_identifier("schema_name")) == varchar
    assert not schemata.columns["schema_name"].hidden


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM metrics.information_schema.columns",
        "SELECT c.* FROM metrics.information_schema.columns AS c",
        "WITH c AS (SELECT * FROM metrics.information_schema.columns) SELECT * FROM c",
    ],
)
def test_hidden_metadata_columns_are_left_out_of_star(hidden_compiler: Compiler, sql: str) -> None:
    plan = hidden_compiler.compile(sql, read_only=True)

    assert plan.engine == "metadata"
    # The visible columns, in the table's order, with no hidden one among them.
    assert _projections(plan.out_sql) == list(VISIBLE_COLUMNS)


@pytest.mark.parametrize("column", HIDDEN_COLUMNS)
@pytest.mark.parametrize("qualify", [False, True])
def test_a_hidden_metadata_column_can_be_selected_by_name(
    hidden_compiler: Compiler, column: str, qualify: bool
) -> None:
    source = (
        "metrics.information_schema.columns AS c"
        if qualify
        else "metrics.information_schema.columns"
    )
    selected = f"c.{column}" if qualify else column

    plan = hidden_compiler.compile(f"SELECT {selected} FROM {source}", read_only=True)

    assert plan.engine == "metadata"
    assert _projections(plan.out_sql) == [column]


def test_a_metadata_table_without_hidden_columns_still_expands_to_all_of_them(
    compiler: Compiler,
) -> None:
    plan = compiler.compile("SELECT * FROM metrics.information_schema.tables", read_only=True)

    assert _projections(plan.out_sql) == list(INFORMATION_SCHEMA_TABLE_COLUMNS)


def test_hidden_columns_are_left_out_before_the_callers_filter() -> None:
    registry = names.registry()
    registry.insert(Table(name=names.table("sales"), location=exp.to_table("memory.main.sales")))
    for column in ("country", "region"):
        registry.insert(
            Column(
                dataset=names.table("sales"),
                name=names.name(column),
                datatype=exp.DType.VARCHAR.into_expr(),
            )
        )
    cluster = Cluster({"metrics": SemanticCatalog(registry, metadata_tables=[_hidden_columns()])})

    asked: list[str] = []

    def allows(table: exp.Table, name: exp.Identifier, field: ColumnLike) -> bool:
        asked.append(name.name)
        return name.name != "region"

    cluster = cluster.with_allows(allows)

    # The hidden columns are gone before the caller's filter can see them.
    assert list(cluster.column_names("metrics.information_schema.columns", only_visible=True)) == (
        list(VISIBLE_COLUMNS)
    )
    assert not set(asked) & set(HIDDEN_COLUMNS)
    # The filter still applies to a semantic table's `*`.
    asked.clear()
    assert list(cluster.column_names("metrics.public.sales", only_visible=True)) == ["country"]
    assert sorted(asked) == ["country", "region"]
    # Name resolution still sees every column.
    assert list(cluster.column_names("metrics.information_schema.columns")) == [
        *VISIBLE_COLUMNS,
        *HIDDEN_COLUMNS,
    ]
    assert list(cluster.column_names("metrics.public.sales")) == ["country", "region"]


def test_metadata_belongs_to_its_catalog(compiler: Compiler) -> None:
    compiler.cluster.catalogs["inventory"] = SemanticCatalog(
        names.registry(), metadata_tables=[_inventory("tenant_inventory")]
    )
    plan = compiler.compile("SELECT table_name FROM inventory.information_schema.tables")
    assert plan.engine == "metadata"
    assert [table.name for table in parse_one(plan.out_sql).find_all(exp.Table)] == [
        "tenant_inventory"
    ]

    # Each catalog resolves its own tables; metadata does not become globally available.
    with pytest.raises(SchemaError, match="Unknown catalog"):
        compiler.compile("SELECT table_name FROM system.information_schema.tables")
    with pytest.raises(SchemaError, match="Unknown table"):
        compiler.compile("SELECT table_name FROM inventory.jdbc.tables")

    # Two-part names follow the compiler's default catalog, even when it changes.
    assert compiler.compile("SELECT table_name FROM information_schema.tables") == compiler.compile(
        "SELECT table_name FROM metrics.information_schema.tables"
    )
    compiler.catalog = "inventory"
    assert compiler.compile("SELECT table_name FROM information_schema.tables") == plan


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "SELECT 'metrics.information_schema.tables' AS name",
        "SELECT country FROM metrics.public.sales",
        "SELECT country FROM warehouse.main.sales",
        "WITH t AS (SELECT country FROM metrics.public.sales) SELECT country FROM t",
    ],
)
def test_non_metadata_queries_run_on_the_warehouse(compiler: Compiler, sql: str) -> None:
    assert compiler.compile(sql).engine is None


def test_system_function_can_add_a_metadata_table(compiler: Compiler) -> None:
    compiler.normalization_strategy = NormalizationStrategy.UPPERCASE
    metadata = exp.select("table_name").from_("metrics.information_schema.tables")
    plan = compiler.compile(
        "SELECT version()", system_functions={exp.CurrentVersion: metadata.subquery()}
    )
    assert plan.engine == "metadata"


@pytest.mark.parametrize("dialect", ["postgres", "snowflake"])
def test_metadata_query_names_are_case_insensitive(compiler: Compiler, dialect: str) -> None:
    plan = compiler.compile(
        'SELECT "TaBlE_NaMe" AS "MyName" FROM "MeTrIcS"."InFoRmAtIoN_sChEmA"."Tables"',
        input_dialect=dialect,
        positional_columns=True,
    )
    assert plan.engine == "metadata"
    assert plan.projection_names == ("myname",)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT s.country FROM metrics.information_schema.tables t JOIN metrics.public.sales s ON t.table_name = 'sales'",
        "SELECT s.country FROM metrics.public.sales s JOIN metrics.information_schema.tables t ON t.table_name = 'sales'",
        "SELECT t.table_name FROM metrics.information_schema.tables t WHERE EXISTS (SELECT 1 FROM warehouse.main.sales)",
        "SELECT table_name FROM metrics.information_schema.tables UNION ALL SELECT country FROM metrics.public.sales",
    ],
)
def test_mixed_metadata_and_data_queries_are_rejected(compiler: Compiler, sql: str) -> None:
    with pytest.raises(ValueError, match="mixing metadata and data"):
        compiler.compile(sql)


def test_table_functions_cannot_reach_the_metadata_engine(compiler: Compiler) -> None:
    # On the metadata engine, a table function could reach past the metadata tables.
    with pytest.raises(ValueError, match="mixing metadata and data"):
        compiler.compile(
            "SELECT t.table_name FROM metrics.information_schema.tables t "
            "CROSS JOIN warehouse.main.table_function('x') AS q"
        )


@pytest.mark.parametrize(
    "source",
    [
        ", LATERAL table_function()",
        "CROSS JOIN LATERAL table_function()",
        "JOIN LATERAL table_function('x') ON TRUE",
        ", LATERAL table_function(1, 10) AS r(x)",
    ],
)
def test_lateral_table_functions_cannot_reach_the_metadata_engine(
    compiler: Compiler, source: str
) -> None:
    # Only metadata tables, subqueries, UNNEST and VALUES may supply rows to a metadata query.
    with pytest.raises(ValueError, match="Unsupported metadata source"):
        compiler.compile(f"SELECT * FROM metrics.information_schema.tables AS t {source}")


def test_metadata_and_warehouse_statements_are_rejected(compiler: Compiler) -> None:
    with pytest.raises(ValueError, match="different engines"):
        compiler.compile("SELECT * FROM metrics.information_schema.tables; SELECT 1")


def test_invalid_metadata_column_is_rejected(compiler: Compiler) -> None:
    with pytest.raises(OptimizeError, match="missing"):
        compiler.compile("SELECT missing FROM metrics.information_schema.tables")


@pytest.mark.parametrize("table_name", ["missing", "columns"])
def test_unknown_information_schema_table_is_rejected(compiler: Compiler, table_name: str) -> None:
    with pytest.raises(SchemaError, match="Unknown table"):
        compiler.compile(f"SELECT * FROM metrics.information_schema.{table_name}")


def test_metadata_engine_requires_a_dialect(compiler: Compiler) -> None:
    compiler.engine_dialects = {}
    with pytest.raises(ValueError, match="No dialect for engine metadata"):
        compiler.compile("SELECT * FROM metrics.information_schema.tables")


def test_join_across_engines_is_rejected(compiler: Compiler) -> None:
    # Each catalog's metadata runs on its own engine, so one query can't read two of them.
    compiler.cluster.catalogs["other"] = SemanticCatalog(
        names.registry(), metadata_tables=[_inventory(engine="other")]
    )
    with pytest.raises(ValueError, match="one engine"):
        compiler.compile(
            "SELECT a.table_name FROM metrics.information_schema.tables a JOIN other.information_schema.tables b ON a.table_name = b.table_name"
        )
