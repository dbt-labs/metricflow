from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol, override

from sqlglot import exp, parse_one
from sqlglot.dialects.dialect import DialectType
from sqlglot.errors import SchemaError, SqlglotError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from metricflow_sql.compiler.catalog.metadata import MetadataColumn
from metricflow_sql.compiler.catalog.protocols import CatalogLike, TableLike

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PhysicalTable:
    """A warehouse table, named as the warehouse names it."""

    # Quoted, e.g. `"ANALYTICS"."SALES"."ORDERS"`
    table: exp.Table
    # In the table's order
    columns: Mapping[str, MetadataColumn]


@dataclass(frozen=True)
class WarehouseDefaults:
    """The catalog and schema a warehouse connection reads a table name's missing parts from."""

    catalog: exp.Identifier
    db: exp.Identifier | None = None

    def qualify(self, table: exp.Table) -> None:
        """
        `shop.orders` -> `analytics.shop.orders`. A part with no default stays missing, as the
        warehouse can't read the table either.
        """
        if not table.args.get("db"):
            if self.db is None:
                return
            table.set("db", self.db.copy())
        if not table.args.get("catalog"):
            table.set("catalog", self.catalog.copy())


class TableLoader(Protocol):
    """Looks up warehouse tables for a `PassthroughCatalog`."""

    def find_tables(self, tables: Sequence[exp.Table]) -> Sequence[PhysicalTable | None]:
        """
        The warehouse tables named `tables`, in order, with None for each not found. Names are
        normalized, so they match the warehouse's, e.g. `ANALYTICS.SALES.ORDERS` on Snowflake.

        Raises `SchemaError` if more than one table matches a name.
        """
        ...

    def list_catalogs(self) -> Sequence[str]:
        """The warehouse's catalog names."""
        ...


def choose_table(
    table: exp.Table, found: Iterable[PhysicalTable], dialect: DialectType = None
) -> PhysicalTable | None:
    """
    The table in `found` named `table`, or None. Names match exactly, or ignoring case if
    `dialect` ignores case. Raises `SchemaError` if more than one matches.
    """
    candidates = [
        physical
        for physical in found
        if all(
            _normalized(getattr(physical.table, part), dialect) == getattr(table, part)
            for part in ("catalog", "db", "name")
        )
    ]
    if len(candidates) > 1:
        names = ", ".join(sorted(physical.table.sql() for physical in candidates))
        raise SchemaError(f"Ambiguous table: {table.sql()} could be any of {names}")
    return candidates[0] if candidates else None


def find_in_information_schema(
    table: exp.Table, run: Callable[[str], Iterable[Sequence[Any]]], dialect: DialectType
) -> PhysicalTable | None:
    """
    Look up `table` in the warehouse's `information_schema.columns`, as `TableLoader.find_tables`
    does. `run` runs a query in `dialect` and returns its rows.
    """
    query = (
        exp.select("table_catalog", "table_schema", "table_name", "column_name", "data_type")
        .from_(exp.to_table("information_schema.columns"))
        .where(
            # Match ignoring case; `choose_table` picks the right one.
            exp.Lower(this=exp.column("table_catalog")).eq(
                exp.Literal.string(table.catalog.lower())
            ),
            exp.Lower(this=exp.column("table_schema")).eq(exp.Literal.string(table.db.lower())),
            exp.Lower(this=exp.column("table_name")).eq(exp.Literal.string(table.name.lower())),
        )
        .order_by("table_catalog", "table_schema", "table_name", "ordinal_position")
    )
    tables: dict[tuple[str, str, str], dict[str, MetadataColumn]] = {}
    for catalog_name, schema, name, column, datatype in run(query.sql(dialect=dialect)):
        tables.setdefault((catalog_name, schema, name), {})[column] = MetadataColumn(
            parse_warehouse_type(datatype, dialect)
        )
    return choose_table(
        table,
        (
            PhysicalTable(
                exp.table_(
                    exp.to_identifier(name, quoted=True),
                    db=exp.to_identifier(schema, quoted=True),
                    catalog=exp.to_identifier(catalog_name, quoted=True),
                ),
                columns,
            )
            for (catalog_name, schema, name), columns in tables.items()
        ),
        dialect,
    )


def parse_warehouse_type(datatype: str, dialect: DialectType) -> exp.DataType:
    """A column's type, or `UNKNOWN` if sqlglot can't parse it."""
    try:
        parsed = parse_one(datatype, read=dialect, into=exp.DataType)
        if isinstance(parsed, exp.DataType):
            return parsed
    except SqlglotError:
        pass
    return exp.DType.UNKNOWN.into_expr()


class PassthroughTable(TableLike[MetadataColumn]):
    """A warehouse table, with its column names normalized as a query's are."""

    def __init__(self, physical: PhysicalTable, dialect: DialectType) -> None:
        self.physical = physical
        self._columns = {
            _normalized(name, dialect): column for name, column in physical.columns.items()
        }

    def column_names(self) -> Collection[exp.Identifier]:
        return [exp.to_identifier(name, quoted=True) for name in self._columns]

    def get_column(self, name: exp.Identifier) -> MetadataColumn | None:
        return self._columns.get(name.name)

    def get_column_type(self, name: exp.Identifier) -> exp.DataType:
        column = self.get_column(name)
        if column is None:
            raise SchemaError(f"Unknown column: {self.physical.table.sql()}.{name.name}")
        return column.datatype


class PassthroughCatalog(CatalogLike):
    """
    A warehouse catalog the semantic layer doesn't model, e.g. `analytics` in
    `analytics.sales.orders`. `loader` looks up its tables, in a batch with `load`, or one by
    one as queries read them.

    It caches tables, so build one per compile.
    """

    def __init__(self, loader: TableLoader, dialect: DialectType, catalog: str) -> None:
        """`dialect` normalizes column names as the compiler does: give it the registry's
        normalization strategy."""
        self.loader = loader
        self.dialect = dialect
        self.catalog = catalog
        self._tables: dict[tuple[str, str], PassthroughTable | None] = {}

    @override
    def get_table(self, table: exp.Table) -> PassthroughTable | None:
        # More than three parts, which sqlglot reads as a `Dot`
        if not isinstance(table.this, exp.Identifier):
            return None
        self.load([table])
        return self._tables[(table.db, table.name)]

    def load(self, tables: Iterable[exp.Table]) -> None:
        """Look up those of `tables` not looked up yet, in one batch."""
        missing = {
            (table.db, table.name): exp.table_(
                table.this, db=table.args["db"], catalog=exp.to_identifier(self.catalog)
            )
            for table in tables
            if isinstance(table.this, exp.Identifier) and (table.db, table.name) not in self._tables
        }
        if not missing:
            return
        found = self.loader.find_tables(list(missing.values()))
        for key, physical in zip(missing, found, strict=True):
            self._tables[key] = (
                PassthroughTable(physical, self.dialect) if physical is not None else None
            )


def _normalized(name: str, dialect: DialectType) -> str:
    """`name` as the compiler normalizes it, quoted."""
    return normalize_identifiers(exp.to_identifier(name, quoted=True), dialect=dialect).name
