from __future__ import annotations

import csv
import io
import logging
from typing import overload

import duckdb
from sqlglot import exp

from metricflow_sql.testing import names
from metricflow_sql.utils.sql import parse_sql_with_source as _parse_sql_with_source

logger = logging.getLogger(__name__)


@overload
def parse_sql_with_source[T: exp.Expr](
    text: str, *, dialect: str = names.DIALECT, into: type[T]
) -> T: ...


@overload
def parse_sql_with_source(text: str, *, dialect: str = names.DIALECT) -> exp.Expr: ...


def parse_sql_with_source(
    text: str, *, dialect: str = names.DIALECT, into: type[exp.Expr] = exp.Expr
) -> exp.Expr:
    """Test expressions, read as the loader reads a fragment's in `dialect`."""
    return _parse_sql_with_source(
        text, dialect=dialect, into=into, normalization_strategy=names.STRATEGY
    )


def result_rows(result: duckdb.DuckDBPyConnection) -> tuple[str, list[str]]:
    """The header and rows of an executed query, as a fixture's `rows` writes them."""
    header = ",".join(_csv_cell(column[0]) for column in result.description)
    return header, [",".join(_csv_cell(value) for value in row) for row in result.fetchall()]


def _csv_cell(value: object) -> str:
    """Render null as unquoted empty and empty text as quoted empty."""
    if value is None:
        return ""
    if type(value) is bool:
        value = str(value).lower()
    buffer = io.StringIO()
    csv.writer(buffer, lineterminator="").writerow([value])
    return buffer.getvalue()
