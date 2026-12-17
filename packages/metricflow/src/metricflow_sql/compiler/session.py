"""A protocol's statement that changes the client's session and runs nothing.

`Compiler.compile` offers its `session_statement` hook a lone statement. When the hook answers,
the plan carries no SQL: the properties the statement set, and the kind of statement it was,
which some protocols' clients need to apply the change to their own session.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from sqlglot import exp
from sqlglot.dialects.dialect import Dialect


@dataclass(frozen=True)
class SessionUpdate:
    """The session properties a statement sets, as (name, value) pairs, and the kind of
    statement it was, e.g. for a client protocol to recognize."""

    properties: tuple[tuple[str, str], ...]
    update_type: str


SessionStatement = Callable[[exp.Expr, Dialect], SessionUpdate | None]
