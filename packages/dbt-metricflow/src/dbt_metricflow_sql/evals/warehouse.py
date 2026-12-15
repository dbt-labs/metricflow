"""The target's warehouse, through dbt's adapter, from any thread."""

from __future__ import annotations

from contextlib import AbstractContextManager
from typing import Any, cast

import agate
from dbt.adapters.base.relation import BaseRelation
from dbt.adapters.factory import get_adapter_by_type
from dbt.contracts.graph.manifest import Manifest

from dbt_metricflow_sql.client import QueryResult

# The name of the connections queries run on: dbt keeps one per thread.
_CONNECTION = "dbtsl"


class Warehouse:
    """The warehouse of the target a parsed `manifest` was parsed for."""

    def __init__(self, manifest: Manifest) -> None:
        self.adapter: Any = get_adapter_by_type(manifest.metadata.adapter_type)
        # E.g. `duckdb`, as dbt names it.
        self.adapter_type: str = self.adapter.type()

    def connection(self) -> AbstractContextManager[Any]:
        """This thread's connection, open while it's held, e.g. for Jinja that queries."""
        return self.adapter.connection_named(_CONNECTION)

    def query(self, sql: str, limit: int | None = None) -> QueryResult:
        """
        Runs `sql`, returning its rows, or only its first `limit`. Raises dbt's `DbtRuntimeError`
        for SQL that fails.
        """
        with self.connection():
            _, table = self.adapter.execute(sql, fetch=True, limit=limit)
        return _result(table)

    def execute(self, sql: str) -> None:
        """Runs a statement that changes the warehouse, e.g. `create table`, and commits it."""
        with self.connection():
            self.adapter.execute(sql, auto_begin=True)
            self.adapter.commit_if_has_connection()

    @property
    def threads(self) -> int:
        """How many nodes dbt runs at once: the profile's `threads`."""
        return int(self.adapter.config.threads)

    def relation(self, identifier: str) -> BaseRelation:
        """The relation `identifier` names in the target's database and schema."""
        credentials = self.adapter.config.credentials
        return cast(
            "BaseRelation",
            self.adapter.Relation.create(
                database=credentials.database, schema=credentials.schema, identifier=identifier
            ),
        )


def _result(table: Any) -> QueryResult:
    return QueryResult(
        columns=tuple(str(name) for name in table.column_names),
        rows=tuple(tuple(row) for row in table.rows),
        # A subclass check: dbt's adapters type columns with subclasses of agate's, e.g. integers'.
        numeric=tuple(isinstance(column, agate.Number) for column in table.column_types),
    )
