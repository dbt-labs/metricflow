"""Rendering strings as dbt v2 renders properties, on dbt-duckdb with a real dbt context."""

from __future__ import annotations

from typing import Any

import pytest

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
import yaml
from dbt_common.exceptions import DbtRuntimeError

from dbt_metricflow_sql.evals_v2._render import Renderer
from dbt_metricflow_sql.evals_v2.parse import Entry, PackageEntries, parse_package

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


def _entries(text: str) -> PackageEntries:
    document = yaml.safe_load(text)
    agents = tuple(
        Entry(item["name"], "models/a.yml", item, None, ("agents", i))
        for i, item in enumerate(document.get("agents", []))
    )
    evals = tuple(
        Entry(item["name"], "models/a.yml", item, None, ("evals", i))
        for i, item in enumerate(document.get("evals", []))
    )
    return PackageEntries(ROOT, agents, evals)


def _eval(config: str) -> str:
    return f"""
agents:
  - {{name: a, type: base, ai_model: openai/gpt-5-mini}}
evals:
  - name: e
    config:
      {config}
    cases:
      - name: c
        question: q
        assertions:
          - {{name: one_row, type: data_test, sql: "select 1"}}
"""


def test_a_typed_value_is_read_as_its_type(renderer: Renderer) -> None:
    evals, diagnostics = parse_package(
        _entries(_eval("trials: \"{{ var('trials', 3) }}\"")), renderer
    )
    assert diagnostics == []
    assert evals[0].eval.cases[0].trials == 3


def test_a_rendered_null_in_an_optional_field_is_absent(renderer: Renderer) -> None:
    """`{{ var('trials', none) }}` with the var unset leaves `trials` out, as v2's `Option` does."""
    evals, diagnostics = parse_package(
        _entries(_eval("trials: \"{{ var('no_such_var', none) }}\"")), renderer
    )
    assert diagnostics == []
    assert evals[0].eval.cases[0].trials == 1


def test_a_var_holding_a_quoted_number_is_the_same_type_error_as_a_literal(
    renderer: Renderer,
) -> None:
    evals, diagnostics = parse_package(
        _entries(_eval("trials: \"{{ var('quoted_number') }}\"")), renderer
    )
    assert evals == []
    assert [d.message for d in diagnostics] == [
        "config.trials: expected a whole number of at least 1, got '3'"
    ]
    _, literal = parse_package(_entries(_eval('trials: "3"')), renderer)
    assert [d.message for d in literal] == [d.message for d in diagnostics]


def test_a_render_error_is_a_diagnostic_and_drops_the_entry(renderer: Renderer) -> None:
    evals, diagnostics = parse_package(_entries(_eval('tags: "{{ no_such_macro() }}"')), renderer)
    assert evals == []
    assert len(diagnostics) == 1
    assert diagnostics[0].level == "error"
    assert "no_such_macro" in diagnostics[0].message
