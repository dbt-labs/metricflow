"""Rendering strings as dbt v2 renders properties, on dbt-duckdb with a real dbt context."""

from __future__ import annotations

from typing import Any

import pytest

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
from dbt_common.exceptions import DbtRuntimeError

from dbt_metricflow_sql.evals_v2._render import Renderer

ROOT = "eval_render"


@pytest.fixture
def renderer(render_project: Any) -> Renderer:
    return Renderer(*render_project)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("{{ var('n', 2) }}", 2),
        ("{{ var('flag', true) }}", True),
        ("{{ var('mapping_var') }}", {"a": 1}),
        ("{{ var('list_var') }}", ["x", "y"]),
        ("{{ none }}", None),
        ("{{ 1.5 }}", 1.5),
        ("{{ (1, 2) }}", [1, 2]),
        ("{{ range(2) }}", [0, 1]),
        ("{{ 'a' | safe }}", "a"),
        ("{{ modules.datetime.date(2026, 1, 2) }}", "2026-01-02"),
        # Not one expression and nothing else: text.
        ("{{- var('n', 2) -}}", "2"),
        ("{{ var('n', 2) -}}", "2"),
        ("n = {{ var('n', 2) }}", "n = 2"),
        ("{{ var('n', 2) }} ", "2 "),
        ("{{ 'a' }}{{ 'b' }}", "ab"),
        ("plain", "plain"),
    ],
)
def test_typed_rendering(renderer: Renderer, text: str, expected: Any) -> None:
    value = renderer.render_value(text, ROOT)
    assert value == expected
    assert type(value) is type(expected)


def test_a_markup_is_a_str(renderer: Renderer) -> None:
    assert type(renderer.render_value("{{ 'a' | safe }}", ROOT)) is str


def test_macros_docs_and_env_var_render(renderer: Renderer) -> None:
    assert renderer.render_value("{{ shout('a') }}", ROOT) == "A"
    assert (
        renderer.render_value("{{ doc('revenue_basis') }}", ROOT) == "Net revenue, after refunds."
    )
    assert renderer.render_value("{{ env_var('EVAL_RENDER_SET') }}", ROOT) == "from env"
    assert renderer.render("a {{ shout('b') }}", ROOT) == "a B"


def test_a_package_s_macro_wins_over_the_roots(renderer: Renderer) -> None:
    assert renderer.render_value("{{ who() }}", ROOT) == "root"
    assert renderer.render_value("{{ who() }}", "helper") == "helper"
    # The root's macros are still there for a package that has no macro of the name.
    assert renderer.render_value("{{ shout('x') }}", "helper") == "X"


def test_the_context_is_built_once_per_package(renderer: Renderer) -> None:
    assert renderer.context(ROOT) is renderer.context(ROOT)
    assert renderer.context(ROOT) is not renderer.context("helper")


def test_what_does_not_render_raises_dbts_error(renderer: Renderer) -> None:
    with pytest.raises(DbtRuntimeError):
        renderer.render_value("{{ no_such_macro() }}", ROOT)
    with pytest.raises(DbtRuntimeError):
        renderer.render("{{ env_var('NOT_SET_ANYWHERE') }}", ROOT)
    # A template that doesn't parse renders as text, which reports it.
    with pytest.raises(DbtRuntimeError):
        renderer.render_value("{{ 1 +* }}", ROOT)
