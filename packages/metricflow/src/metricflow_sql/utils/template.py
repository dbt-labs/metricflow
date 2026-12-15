"""Jinja templates in semantic SQL. Values render as SQL literals, e.g. `{{ n }}` -> `90`."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from functools import lru_cache

from jinja2 import StrictUndefined, Template, meta
from jinja2.sandbox import SandboxedEnvironment
from sqlglot import exp

from metricflow_sql.utils.normalize import resolve_name

logger = logging.getLogger(__name__)

# Sandboxed, since templates come from fragments; strict, so a misspelled variable is an
# error rather than an empty string; no autoescaping, since the output is SQL, not HTML.
_ENVIRONMENT = SandboxedEnvironment(undefined=StrictUndefined, autoescape=False)


@dataclass(frozen=True)
class _SqlValue:
    """A bound value as a template sees it: a SQL literal, false only when NULL."""

    expr: exp.Expr
    dialect: str | None

    def __str__(self) -> str:
        return self.expr.sql(dialect=self.dialect)

    def __bool__(self) -> bool:
        return not isinstance(self.expr, exp.Null)


@lru_cache(maxsize=256)
def _template(source: str) -> tuple[Template, frozenset[str]]:
    """The template `source`, and the variables it reads."""
    return _ENVIRONMENT.from_string(source), frozenset(
        meta.find_undeclared_variables(_ENVIRONMENT.parse(source))
    )


def render_sql(source: str, values: dict[str, exp.Expr], *, dialect: str | None) -> str:
    """
    Renders `source` with each value as a SQL literal in `dialect`.

    A variable reads the value it names, as `resolve_name` resolves it, e.g. `min_amount` reads
    snowflake's `MIN_AMOUNT`.
    """
    template, variables = _template(source)
    context: dict[str, _SqlValue] = {}
    for variable in variables:
        name = resolve_name(variable, values)
        if name is not None:
            context[variable] = _SqlValue(values[name], dialect)
    return template.render(context)
