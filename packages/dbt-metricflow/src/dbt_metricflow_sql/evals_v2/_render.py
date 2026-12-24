"""
Rendering the strings of agents and evals, as dbt v2 renders properties.

A string renders with its package's macros first, then the root project's and dbt's, and `ref`,
`source`, `var`, `env_var` and `doc`, which dbt otherwise has only in descriptions. A string that
is one `{{ }}` expression and nothing else renders to that expression's value, as v2's
`into_typed_with_jinja` does: `{{ var('trials', 3) }}` is the number 3.

The context is built here, as `semantics.py` builds its own, so rendering evals can't change
how the semantic layer renders, and no mutable context is shared.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from dbt.artifacts.resources.types import NodeType
from dbt.clients.jinja import get_rendered
from dbt.config.runtime import RuntimeConfig
from dbt.context.docs import generate_runtime_docs_context
from dbt.context.providers import generate_runtime_macro_context
from dbt.contracts.graph.manifest import Manifest
from dbt.contracts.graph.nodes import Macro
from dbt_common.clients.jinja import catch_jinja, get_environment
from jinja2 import TemplateSyntaxError, Undefined, nodes

from dbt_metricflow_sql.evals_v2.spec import EVALS_KEY


class Renderer:
    """
    Renders text as a model's SQL renders. Raises dbt's `DbtRuntimeError` for text that doesn't
    render, e.g. an undefined macro or a missing `env_var`.
    """

    def __init__(self, manifest: Manifest, config: RuntimeConfig) -> None:
        self._manifest = manifest
        self._config = config
        self._contexts: dict[str, dict[str, Any]] = {}

    def context(self, package: str) -> dict[str, Any]:
        """The context `package`'s text renders in, built the first time it's needed."""
        context = self._contexts.get(package)
        if context is None:
            context = self._contexts[package] = self._new_context(package)
        return context

    def _new_context(self, package: str) -> dict[str, Any]:
        # dbt renders with macros in the context of a macro being run, so one stands for evals.
        macro = Macro(
            name=EVALS_KEY,
            resource_type=NodeType.Macro,
            package_name=package,
            path="",
            original_file_path="",
            unique_id=f"macro.{package}.{EVALS_KEY}",
            macro_sql="",
        )
        context = generate_runtime_macro_context(macro, self._config, self._manifest, package)
        # dbt has `doc` only in its context for descriptions, which has no macros.
        docs = generate_runtime_docs_context(self._config, macro, self._manifest, package)
        context["doc"] = docs["doc"]
        return context

    def render(self, text: str, package: str) -> str:
        """`text` rendered as text."""
        return str(get_rendered(text, self.context(package)))

    def render_value(self, text: str, package: str) -> Any:
        """
        `text` rendered as dbt v2 renders a property: one `{{ }}` expression and nothing else is
        that expression's value, e.g. `{{ var('n', 2) }}` is the number 2; else it renders as
        text.
        """
        expression = _lone_expression(text)
        if expression is None:
            return self.render(text, package)
        with catch_jinja():
            value = get_environment().compile_expression(expression)(**self.context(package))
        return as_yaml(value)


class IdentityRenderer(Renderer):
    """Renders nothing: every string is as written. For tests of parsing alone."""

    def __init__(self) -> None:
        pass

    def render(self, text: str, package: str) -> str:  # noqa: PLR6301
        return text

    def render_value(self, text: str, package: str) -> Any:  # noqa: PLR6301
        return text


def as_yaml(value: Any) -> Any:
    """
    Jinja value `value` as YAML, as dbt v2 serializes one: a mapping is a map and anything else
    iterable a sequence, e.g. `(1, 2)` or `range(2)`; what isn't a number is its text, e.g. a
    `Markup` or a date.
    """
    if value is None or isinstance(value, Undefined):
        return None
    for scalar in (bool, int, float, str):
        if isinstance(value, scalar):
            return scalar(value)
    if isinstance(value, Mapping):
        return {as_yaml(key): as_yaml(item) for key, item in value.items()}
    if isinstance(value, Iterable):
        return [as_yaml(item) for item in value]
    return str(value)


def _lone_expression(text: str) -> str | None:
    """
    The expression `text` is, if it's one `{{ }}` and nothing else. One that trims whitespace,
    `{{-` or `-}}`, renders as text, as in dbt v2.
    """
    if not text.startswith("{{") or not text.endswith("}}"):
        return None
    if text.startswith("{{-") or text.endswith("-}}"):
        return None
    try:
        body = get_environment().parse(text).body
    # It renders as text, which reports it.
    except TemplateSyntaxError:
        return None
    if len(body) != 1 or not isinstance(body[0], nodes.Output) or len(body[0].nodes) != 1:
        return None
    return text[2:-2]
