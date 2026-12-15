"""The check that the SQL an agent answers with is one query that writes nothing, as dbt v2's.

A query can still call a function that writes: run evals with a role that can only read the
project's data.
"""

from __future__ import annotations

import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import SqlglotError

# Statements that aren't queries, wherever they are: `WITH gone AS (DELETE ...) SELECT ...` writes.
_STATEMENTS = (exp.DML, exp.DDL, exp.Command, exp.Copy, exp.Alter, exp.Set, exp.Use, exp.Pragma)
# dbt's adapter types that aren't sqlglot's dialect names.
_DIALECTS = {"sqlserver": "tsql", "synapse": "tsql"}


class NotReadOnly(ValueError):
    """SQL that isn't one read-only query, saying why."""


def dialect(adapter_type: str) -> str:
    """
    sqlglot's dialect for dbt's adapter type, e.g. `tsql` for `sqlserver`, and its generic one for
    an adapter it has none for, as dbt v2 does. dbt v2 checks only its own adapters' SQL in their
    dialects, but sqlparser's generic dialect, which it uses for others, reads far more than
    sqlglot's: `SELECT TOP 1` for SQL Server, say.
    """
    name = _DIALECTS.get(adapter_type, adapter_type)
    try:
        Dialect.get_or_raise(name)
    except ValueError:
        return ""
    return name


def read_only(sql: str, adapter_type: str) -> str:
    """
    `sql`, if it parses in the dialect of dbt's `adapter_type` as exactly one query that writes
    nothing: no nested statement, no `SELECT ... INTO` and no row locks. Returns the query as it
    was checked, printed back without comments, which is what must run: a warehouse can read
    comments the parser reads differently, and the text they hide mustn't run.
    """
    read = dialect(adapter_type)
    try:
        statements = [statement for statement in sqlglot.parse(sql, read=read) if statement]
    except SqlglotError as error:
        raise NotReadOnly(f"the agent's SQL doesn't parse: {error}") from error
    if len(statements) != 1:
        raise _refused(f"has {len(statements)} statements, not one query")
    (statement,) = statements
    if not isinstance(statement, exp.Query):
        raise _refused("isn't a query")
    for node in statement.walk():
        if isinstance(node, _STATEMENTS):
            raise _refused("writes data")
        if isinstance(node, exp.Select):
            if node.args.get("into"):
                raise _refused("writes data")
            if node.args.get("locks"):
                raise _refused("locks rows")
    return statement.sql(dialect=read, comments=False)


def _refused(why: str) -> NotReadOnly:
    return NotReadOnly(f"the agent's SQL must be one read-only query, and it {why}")
