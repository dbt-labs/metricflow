"""
What a piece of Jinja references, found without rendering it.

Follows dbt v2's `Reader::references`: the `ref()`, `source()`
and `metric()` calls whose positional arguments are all string literals are found in every branch
of an `{% if %}`, keyword arguments included, so `ref('orders', v=2)` depends on version 2. A call
with any other positional argument, e.g. `ref(var('table'))`, can't be found this way, and fails
when the field renders. A call written in plain text, a comment or a `raw` block isn't Jinja, so
it isn't found.

Where dbt v1 differs from v2:
- The template is parsed by dbt's own Jinja environment, jinja2's, rather than minijinja, so dbt's
  tags (`{% call statement %}`, `{% do %}`, `{% test %}`) parse.
- Each call is returned as its jinja2 node, not as its text. v2 keeps the text as written, from
  minijinja's span of the call, to render it again; jinja2 keeps no spans, and a node can be
  rendered as it is, its keyword arguments evaluated.
"""

from __future__ import annotations

from collections.abc import Iterable

from dbt_common.clients.jinja import get_environment
from dbt_common.exceptions import CompilationError
from jinja2 import TemplateSyntaxError, nodes

# The calls in a data test's SQL, or a generic test's arguments, that name project relations.
SQL_CALLS = ("ref", "source")
# The calls in a judge's `rubric` that name project resources.
RUBRIC_CALLS = ("ref", "source", "metric")
# The calls in an agent's `instructions` that name project resources.
INSTRUCTION_CALLS = RUBRIC_CALLS


class JinjaError(ValueError):
    """Text that isn't valid Jinja."""


def references(template: str, calls: Iterable[str]) -> list[nodes.Call]:
    """
    The `calls` that `template` makes with only string literals as positional arguments. Raises `JinjaError`
    for a template that doesn't parse.
    """
    names = tuple(calls)
    try:
        tree = get_environment().parse(template)
    except TemplateSyntaxError as error:
        raise JinjaError(error.message or str(error)) from error
    # dbt's own tags, e.g. `{% materialization %}`, raise its errors.
    except CompilationError as error:
        raise JinjaError(error.msg) from error
    found: list[nodes.Call] = []
    _find(tree, names, found)
    return found


def _find(node: nodes.Node, names: tuple[str, ...], found: list[nodes.Call]) -> None:
    for child in node.iter_child_nodes():
        _find(child, names, found)
    if (
        isinstance(node, nodes.Call)
        and isinstance(node.node, nodes.Name)
        and node.node.name in names
        and node.args
        and node.dyn_args is None
        and all(isinstance(arg, nodes.Const) and type(arg.value) is str for arg in node.args)
    ):
        found.append(node)
