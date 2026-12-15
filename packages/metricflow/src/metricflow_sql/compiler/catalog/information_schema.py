from __future__ import annotations

import logging
from collections.abc import Mapping

from sqlglot import exp

from metricflow_sql.compiler.catalog.metadata import MetadataColumn, MetadataTable

logger = logging.getLogger(__name__)

# Trino's information_schema.schemata columns, both VARCHAR.
SCHEMA_COLUMNS = ("catalog_name", "schema_name")

# Trino's public information_schema.tables columns, all with SQL type VARCHAR.
TABLE_COLUMNS = (
    "table_catalog",
    "table_schema",
    "table_name",
    "table_type",
)

# Trino's information_schema.columns columns: its eight visible ones, in its order, then its three
# hidden ones.
COLUMN_COLUMNS = (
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

# Trino's hidden columns of information_schema.columns: a client can select them by name, but `*`
# leaves them out, as Trino does. No column of `tables` or `schemata` is hidden.
HIDDEN_COLUMN_COLUMNS: frozenset[str] = frozenset({"comment", "extra_info", "column_comment"})

# The information_schema.columns columns that aren't text, by name; every other column of the three
# tables is VARCHAR.
COLUMN_TYPES: Mapping[str, exp.DType] = {"ordinal_position": exp.DType.BIGINT}


def schema_metadata(source: exp.Query, *, engine: str) -> MetadataTable:
    """information_schema.schemata, whose rows `source` produces on `engine`."""
    return _metadata_table("schemata", SCHEMA_COLUMNS, source, engine)


def table_metadata(source: exp.Query, *, engine: str) -> MetadataTable:
    """information_schema.tables, whose rows `source` produces on `engine`."""
    return _metadata_table("tables", TABLE_COLUMNS, source, engine)


def column_metadata(source: exp.Query, *, engine: str) -> MetadataTable:
    """information_schema.columns, whose rows `source` produces on `engine`."""
    return _metadata_table(
        "columns",
        COLUMN_COLUMNS,
        source,
        engine,
        types=COLUMN_TYPES,
        hidden=HIDDEN_COLUMN_COLUMNS,
    )


def _metadata_table(
    name: str,
    columns: tuple[str, ...],
    source: exp.Query,
    engine: str,
    *,
    types: Mapping[str, exp.DType] | None = None,
    hidden: frozenset[str] | None = None,
) -> MetadataTable:
    """A table of `columns`, VARCHAR and visible except where `types` and `hidden` say otherwise."""
    types = types or dict[str, exp.DType]()
    hidden = hidden or frozenset()
    return MetadataTable(
        name=name,
        columns={
            column: MetadataColumn(
                types.get(column, exp.DType.VARCHAR).into_expr(),
                hidden=column in hidden,
            )
            for column in columns
        },
        source=source,
        engine=engine,
    )
