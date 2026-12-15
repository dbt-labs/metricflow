"""What an eval references, as dbt v2 makes its eval node depend on it.

The `ref()`, `source()` and `metric()` calls whose positional arguments are all string literals,
in an eval's data tests' SQL, its judges' rubrics and its agents' instructions, are found without
rendering them, in every branch of an `{% if %}`, as dbt v2 finds them. Each must name something
of the project before any agent runs: its keyword arguments, e.g. a ref's `v`, are evaluated to
resolve it. A call with other positional arguments, e.g. `ref(var('table'))`, resolves only as the
eval runs.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Callable, Literal, Union

from dbt.contracts.graph.manifest import Disabled, Manifest
from dbt_common.clients.jinja import catch_jinja, get_environment
from dbt_common.exceptions import CompilationError, DbtRuntimeError
from jinja2 import TemplateSyntaxError, nodes

from dbt_metricflow_sql.evals.project import root_project

Call = Literal["ref", "source", "metric"]
# The calls each field's references are found in, as dbt v2 finds them.
SQL_CALLS: tuple[Call, ...] = ("ref", "source")
RUBRIC_CALLS: tuple[Call, ...] = ("ref", "source", "metric")
INSTRUCTION_CALLS = RUBRIC_CALLS


class JinjaError(ValueError):
    """Text that isn't valid Jinja."""


class Unresolved(LookupError):
    """A reference that names nothing enabled in the project, or doesn't evaluate, as dbt says."""


@dataclass(frozen=True)
class Ref:
    name: str
    package: str | None = None
    version: str | None = None


@dataclass(frozen=True)
class Source:
    source: str
    table: str


@dataclass(frozen=True)
class Metric:
    name: str
    package: str | None = None


Reference = Union[Ref, Source, Metric]


def find(text: str, calls: tuple[Call, ...]) -> list[nodes.Call]:
    """
    The calls of `calls` in `text` whose positional arguments are all string literals, in the
    order dbt v2 finds them: a call's arguments before it. Raises `JinjaError`.
    """
    try:
        template = get_environment().parse(text)
    except TemplateSyntaxError as error:
        raise JinjaError(error.message or str(error)) from error
    # dbt's own tags, e.g. `{% materialization %}`, raise its errors.
    except CompilationError as error:
        raise JinjaError(error.msg) from error
    found: list[nodes.Call] = []
    _find(template, calls, found)
    return found


def _find(node: nodes.Node, calls: tuple[Call, ...], found: list[nodes.Call]) -> None:
    for child in node.iter_child_nodes():
        _find(child, calls, found)
    if (
        isinstance(node, nodes.Call)
        and isinstance(node.node, nodes.Name)
        and node.node.name in calls
        and node.args
        and node.dyn_args is None
        and all(isinstance(arg, nodes.Const) and type(arg.value) is str for arg in node.args)
    ):
        found.append(node)


def resolve(
    manifest: Manifest, context: Mapping[str, Any], call: nodes.Call, eval_id: str, package: str
) -> str | None:
    """
    The unique id of what `call`, of eval `eval_id` of `package`, names, its arguments evaluated
    in `context`; None for a call that doesn't take its arguments, which fails as the eval runs.
    Raises `Unresolved` if it names nothing enabled, or its arguments don't evaluate.
    """
    try:
        reference = _evaluated(call, context)
    except DbtRuntimeError as error:
        raise Unresolved(f"Eval '{eval_id}': {error.msg}") from error
    if reference is None:
        return None
    project = root_project(manifest)
    found: object
    try:
        if isinstance(reference, Ref):
            found = manifest.resolve_ref(
                # The node referencing it, which only access errors name: dbt's lookup takes
                # None, though `resolve_ref` isn't typed to.
                None,  # ty: ignore[invalid-argument-type]
                reference.name,
                reference.package,
                reference.version,
                project,
                package,
            )
        elif isinstance(reference, Source):
            found = manifest.resolve_source(reference.source, reference.table, project, package)
        else:
            found = manifest.resolve_metric(reference.name, reference.package, project, package)
    # A name more than one other package has.
    except CompilationError as error:
        raise Unresolved(f"Eval '{eval_id}': {error.msg}") from error
    if found is not None and not isinstance(found, Disabled):
        return str(found.unique_id)
    reason = "is disabled" if isinstance(found, Disabled) else "was not found"
    raise Unresolved(f"Eval '{eval_id}' depends on a {_named(reference)}which {reason}")


def _evaluated(call: nodes.Call, context: Mapping[str, Any]) -> Reference | None:
    """What `call` names, with its arguments evaluated; None if it doesn't take them."""
    recorded: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    def recorder(name: str) -> Callable[..., str]:
        def record(*args: Any, **kwargs: Any) -> str:
            recorded.append((name, args, kwargs))
            return ""

        return record

    environment = get_environment()
    template = nodes.Template([nodes.Output([call], lineno=call.lineno)], lineno=call.lineno)
    template.set_environment(environment)
    with catch_jinja():
        environment.from_string(template).render(
            {**context, **{name: recorder(name) for name in RUBRIC_CALLS}}
        )
    # A call runs after its arguments, which may make calls of their own.
    name, args, kwargs = recorded[-1]
    if name == "source":
        return Source(*args) if len(args) == 2 else None
    if len(args) not in (1, 2):
        return None
    package = args[0] if len(args) == 2 else None
    if name == "metric":
        return Metric(args[-1], package)
    # As dbt reads it: `version`, unless it's empty, else `v`.
    version = kwargs.get("version") or kwargs.get("v")
    return Ref(args[-1], package, None if version is None else str(version))


def _named(reference: Reference) -> str:
    """What `reference` names, as dbt's error for a missing one says it."""
    if isinstance(reference, Source):
        return f"source named '{reference.source}.{reference.table}' "
    kind = "node" if isinstance(reference, Ref) else "metric"
    version = (
        f"with version '{reference.version}' "
        if isinstance(reference, Ref) and reference.version is not None
        else ""
    )
    in_package = (
        "" if reference.package is None else f"in package or project '{reference.package}' "
    )
    return f"{kind} named '{reference.name}' {version}{in_package}"
