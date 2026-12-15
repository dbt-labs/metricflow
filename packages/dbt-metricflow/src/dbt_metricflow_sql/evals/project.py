"""What the plugin reads of a parsed dbt project: its schema files, and dbt's Jinja to render with."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, cast

from dbt.artifacts.resources.types import NodeType
from dbt.clients.jinja import get_rendered
from dbt.config.runtime import RuntimeConfig
from dbt.context.docs import generate_runtime_docs_context
from dbt.context.providers import generate_runtime_macro_context
from dbt.contracts.files import ParseFileType, SchemaSourceFile
from dbt.contracts.graph.manifest import Manifest
from dbt.contracts.graph.nodes import Macro
from dbt_common.clients.jinja import catch_jinja, get_environment
from jinja2 import TemplateSyntaxError, Undefined, nodes

# The top-level keys of schema files that hold evals, which `dbt_metricflow_sql.evals` reads.
AGENTS_KEY = "agents"
EVALS_KEY = "evals"


def root_project(manifest: Manifest) -> str:
    """The name of the project dbt runs in, which a parsed manifest has."""
    name = manifest.metadata.project_name
    if name is None:
        raise ValueError("The manifest isn't a parsed project's: it has no project name")
    return name


def schema_files(manifest: Manifest) -> list[SchemaSourceFile]:
    """The manifest's schema files, in a fixed order."""
    files = [
        cast(SchemaSourceFile, source_file)
        for source_file in manifest.files.values()
        if source_file.parse_file_type == ParseFileType.Schema
    ]
    return sorted(files, key=lambda source_file: source_file.file_id)


def platform_evals(manifest: Manifest) -> dict[str, list[Any]]:
    """
    The root project's `agents:` and `evals:`, from every properties file that declares them, as one
    eval file in dbt v2's layout: what dbt platform runs.
    """
    project = root_project(manifest)
    merged: dict[str, list[Any]] = {AGENTS_KEY: [], EVALS_KEY: []}
    for source_file in schema_files(manifest):
        if source_file.project_name != project:
            continue
        for key, items in merged.items():
            value = source_file.dfy.get(key) or []
            if not isinstance(value, list):
                raise ValueError(f"{source_file.path.original_file_path}: `{key}` must be a list")
            items.extend(value)
    return merged


class Renderer:
    """
    Renders text as a model's SQL renders: with a dbt package's macros first, then the project's
    and dbt's, `ref`, `source`, `var`, `env_var`, and `doc`, which dbt otherwise has only in
    descriptions. Raises dbt's `DbtRuntimeError` for text that doesn't render.
    """

    def __init__(self, manifest: Manifest, config: RuntimeConfig) -> None:
        self._manifest = manifest
        self._config = config
        self._contexts: dict[str, dict[str, Any]] = {}

    def context(self, package: str) -> dict[str, Any]:
        """The context `render` renders in, built once per package."""
        context = self._contexts.get(package)
        if context is None:
            context = self._contexts[package] = self.new_context(package)
        return context

    def new_context(self, package: str) -> dict[str, Any]:
        """
        A context of its own: its macros see what's set in it, e.g. a `config` that records what
        a test's macro configures, as they're bound to the context they're built in.
        """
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
        docs = generate_runtime_docs_context(self._config, macro, self._manifest, package)
        context["doc"] = docs["doc"]
        return context

    def render(self, text: str, package: str) -> str:
        return str(get_rendered(text, self.context(package)))

    def render_value(self, text: str, package: str) -> Any:
        """
        `text` rendered as dbt v2 renders a property: one `{{ }}` expression and nothing else is
        that expression's value, e.g. `{{ var('n', 2) }}` is the number 2, else it renders as text.
        """
        expression = _lone_expression(text)
        if expression is None:
            return self.render(text, package)
        with catch_jinja():
            value = get_environment().compile_expression(expression)(**self.context(package))
        return _as_yaml(value)


def _as_yaml(value: Any) -> Any:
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
        return {_as_yaml(key): _as_yaml(item) for key, item in value.items()}
    if isinstance(value, Iterable):
        return [_as_yaml(item) for item in value]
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
