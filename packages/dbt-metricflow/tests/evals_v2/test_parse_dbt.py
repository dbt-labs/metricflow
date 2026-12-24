"""Parsing a real dbt project, on dbt-duckdb in process."""

from __future__ import annotations

from typing import Any

import pytest

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")

from jinja2 import nodes

from dbt_metricflow_sql.evals_v2.parse import parse_manifest
from dbt_metricflow_sql.evals_v2.spec import DataTest, LlmJudge


def test_eval_spec_errors_gives_the_errors_v2_reports(spec_errors_project: Any) -> None:
    """
    fs's golden `eval_spec_errors_are_reported.stderr`, message and file:line:column, but for
    `DependencyNotFound` (`ref('no_such_model')`): the plan resolves `depends_on` in PR 3.
    """
    parsed = parse_manifest(*spec_errors_project)
    unexpected = 'Ignored unexpected key `"{}"`. YAML path: `{}`.'
    assert sorted(
        (
            (d.level, d.location.path, d.location.line, d.location.column, d.message)
            for d in parsed.diagnostics
        ),
        key=repr,
    ) == sorted(
        [
            (
                "error",
                "models/evals.yml",
                None,
                None,
                "There is more than one entry named 'fine' under `evals:` in package "
                "'eval_spec_errors': models/evals.yml, models/more_evals.yml",
            ),
            ("error", "models/evals.yml", 20, 5, unexpected.format("agents", "agents")),
            (
                "error",
                "models/evals.yml",
                63,
                9,
                unexpected.format("asertions", "cases[0].asertions"),
            ),
            (
                "error",
                "models/agents.yml",
                10,
                5,
                "Agent 'modeled' has model 'claude-sonnet-5'; name models as provider/model, "
                "e.g. openai/gpt-5-mini",
            ),
            (
                "error",
                "models/agents.yml",
                8,
                11,
                "Agent 'prod_agent' has `type: http`; the only agent type is base",
            ),
            (
                "error",
                "models/evals.yml",
                46,
                13,
                "Eval 'bad_assertions': case 'count': assertion 'regex' needs a `type`: one of "
                "data_test, classifier, llm_judge",
            ),
            (
                "error",
                "models/evals.yml",
                49,
                13,
                "Eval 'bad_assertions': case 'count': assertion 'classes' expects 'four', which "
                "isn't one of its `classes`: three",
            ),
            (
                "error",
                "models/evals.yml",
                61,
                15,
                "Eval 'typo': case 'count' has no assertions; give it at least one",
            ),
            (
                "error",
                "models/evals.yml",
                32,
                25,
                "Eval 'unknown_agent' runs on agent 'nobody', which isn't an agent of its "
                "package; its agents are: analyst",
            ),
        ],
        key=repr,
    )
    # The eval that names its agents in the wrong place still reads, on `analyst`, the only agent
    # without a problem. `fine` is named twice, so neither is.
    assert sorted(e.eval.name for e in parsed.evals) == ["missing_model", "names_agents"]
    missing = next(e for e in parsed.evals if e.eval.name == "missing_model")
    # `ref('no_such_model')` is found, to be resolved in PR 3, which reports it where v2 does.
    (reference,) = missing.depends_on
    assert call_text(reference.call) == "ref('no_such_model')"
    assert (reference.location.line, reference.location.column) == (13, 13)


def test_rendering(render_project: Any) -> None:
    parsed = parse_manifest(*render_project)
    assert [d.message for d in parsed.diagnostics] == []
    node = next(e for e in parsed.evals if e.eval.name == "rendered")
    eval_ = node.eval
    assert eval_.description == "Net revenue, after refunds."
    # A typed value: a number, and a list from a var.
    assert eval_.cases[0].trials == 3
    assert node.tags == ("x", "y")
    assert [c.question for c in eval_.cases] == [
        "Which of the orders is largest? PLEASE",
        "from env",
        "root",
    ]
    # The agent's fields render, but its `instructions` stay as written, undefined macro and all.
    (agent,) = eval_.agents
    assert agent.ai_model == "openai/gpt-5-mini"
    assert agent.max_tokens == 1000
    assert agent.instructions is not None
    assert "{{ no_such_macro() }}" in agent.instructions
    # `sql`, `arguments` and `rubric` stay as written.
    one_row, judged, generic = eval_.cases[0].assertions
    assert isinstance(one_row.kind, DataTest)
    assert "{{ env_var('NOT_SET_ANYWHERE') }}" in one_row.kind.sql
    assert isinstance(judged.kind, LlmJudge)
    assert judged.kind.rubric == "{{ no_such_macro() }} is kept"
    assert isinstance(generic.kind, DataTest)
    assert generic.kind.sql == (
        "{{ test_accepted_values(model=this, values=[var('question'),\"b\"]) }}"
    )
    assert [call_text(r.call) for r in node.depends_on] == ["ref('orders')"]


def test_an_installed_package_s_eval_runs_on_its_own_agents(render_project: Any) -> None:
    parsed = parse_manifest(*render_project)
    helper = next(e for e in parsed.evals if e.package == "helper")
    assert helper.eval.name == "helper_eval"
    assert [a.name for a in helper.eval.agents] == ["helper_agent"]
    # Rendered with the package's own macro.
    assert helper.eval.cases[0].question == "helper"
    assert helper.path == "models/evals.yml"


def call_text(call: nodes.Call) -> str:
    """A found call as source, its string arguments and constant keyword arguments in order."""
    assert isinstance(call.node, nodes.Name)
    parts = [repr(arg.value) for arg in call.args if isinstance(arg, nodes.Const)]
    parts += [
        f"{kw.key}={kw.value.value!r}" for kw in call.kwargs if isinstance(kw.value, nodes.Const)
    ]
    return f"{call.node.name}({', '.join(parts)})"
