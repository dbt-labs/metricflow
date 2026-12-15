from __future__ import annotations

import logging

from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.metadata import MetadataTable
from metricflow_sql.utils.sql import FINAL

logger = logging.getLogger(__name__)

# The key in a planned query's `meta` naming the engine that runs it, when it reads metadata.
ENGINE = "engine"

# A table's name and alias; anything else, e.g. TABLESAMPLE, can't carry over to its source.
_NAME_ARGS = ("this", "db", "catalog", "alias")


class ExpandMetadataRule:
    """Replace each metadata table, e.g. `information_schema.tables`, with the query defining it.

    A query that reads metadata reads only metadata, all from one engine: any other table,
    including a table function, would run on that engine and reach past what the metadata
    tables expose.
    """

    def __call__(self, expression: exp.Expr, cluster: Cluster) -> exp.Expr:
        metadata: list[tuple[exp.Table, MetadataTable]] = []
        reads_other_tables = False
        for scope in traverse_scope(expression):
            for source in scope.sources.values():
                match source:
                    # A warehouse table
                    case exp.Table() if source.meta.get(FINAL):
                        reads_other_tables = True
                    case exp.Table():
                        table = _metadata_table(cluster, source)
                        if table is None:
                            reads_other_tables = True
                        else:
                            metadata.append((source, table))

        if not metadata:
            return expression
        if reads_other_tables:
            raise ValueError("Queries mixing metadata and data tables are not supported")
        _check(expression)

        engines = {table.engine for _, table in metadata}
        if len(engines) > 1:
            raise ValueError("A query can only read metadata from one engine")

        for source, table in metadata:
            if any(value for key, value in source.args.items() if key not in _NAME_ARGS):
                raise ValueError("Unsupported metadata table modifier")
            source.replace(table.query().subquery(source.alias_or_name))

        expression.meta[ENGINE] = engines.pop()
        return expression


def _check(expression: exp.Expr) -> None:
    """Only tables (each a metadata table, as checked above), subqueries, UNNEST and VALUES may
    supply rows, e.g. not a `LATERAL` table function, which could read the engine itself.

    Only functions sqlglot knows may be called: it passes any other through as is, e.g.
    `query_to_xml('SELECT * FROM objects', ...)`, which runs a query of its own on the engine."""
    for node in expression.find_all(exp.From, exp.Join, exp.Lateral, exp.Anonymous):
        match node, node.this:
            case exp.Anonymous(), _:
                raise ValueError(f"Unsupported function in a metadata query: {node.name}")
            case _, exp.Subquery():
                pass
            # A LATERAL may only wrap a subquery.
            case exp.From() | exp.Join(), exp.Table() | exp.Unnest() | exp.Values() | exp.Lateral():
                pass
            case _:
                raise ValueError(f"Unsupported metadata source: {node.this.sql()}")


def _metadata_table(cluster: Cluster, table: exp.Table) -> MetadataTable | None:
    match cluster.find_table(table) if cluster.get_catalog(table.catalog) else None:
        case MetadataTable() as metadata:
            return metadata
        case _:
            return None
