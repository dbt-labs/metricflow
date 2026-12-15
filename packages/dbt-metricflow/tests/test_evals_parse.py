"""Reading a project's `agents:` and `evals:`, as dbt v2 (Fusion) reads them, and their problems."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from tests.utils import copy_project, invoke

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
from dbt.adapters.factory import get_adapter_by_type

from dbt_metricflow_sql.evals import duration, parse, spec


def _parsed(
    name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, files: dict[str, str] | None = None
) -> Any:
    """The agents and evals of project `name`, with `files`, by path, added to it."""
    project = copy_project(name, tmp_path, monkeypatch)
    for path, text in (files or {}).items():
        (project / path).write_text(text)
    result = invoke(project, "parse")
    assert result.success, result.exception
    manifest = result.result
    config = get_adapter_by_type(manifest.metadata.adapter_type).config
    return parse.parse_evals(manifest, config)


def test_evals_are_read_as_written(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Every eval of the project, with its agents, its config passed down to its cases, its cases'
    assertions then its columns', and a generic test as the call to its macro. Data tests' `sql`,
    instructions and rubrics stay as written, to render when the eval runs; anything else
    renders as it's read.
    """
    parsed = _parsed(
        "eval_nodes",
        tmp_path,
        monkeypatch,
        {
            "models/retired.yml": """
version: 2
evals:
  - name: retired
    config:
      enabled: false
    cases:
      - name: anything
        question: "Which of the {{ var('expected_orders') }} orders is largest?"
        assertions:
          - name: judged
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: Answers.
""",
            "models/classified.yml": """
version: 2
evals:
  - name: classified
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: answers
            type: classifier
            given:
              instructions: "Does it count all {{ var('expected_orders') }} orders?"
              classes:
                "true": It counts them all.
                "false": It doesn't.
            expect: "true"
            model: jev-latest
          - name: basis
            type: classifier
            given:
              instructions: Which basis does it count on?
              classes:
                net: Net of returns.
                gross: Before returns.
                unclear: It doesn't say.
            expect: [net, gross]
            succeed_if: "< 0.2"
            model: jev-latest
""",
        },
    )
    assert parsed.problems == []
    evals = {parsed_eval.eval.name: parsed_eval for parsed_eval in parsed.evals}
    assert sorted(evals) == [
        "analyst_only",
        "classified",
        "order_counts",
        "retired",
        "revenue",
        "rubric_context",
    ]

    analyst, modeled = evals["revenue"].eval.agents
    assert analyst == spec.Agent(
        name="analyst", ai_model="openai/gpt-5-mini", timeout=spec.DEFAULT_AGENT_TIMEOUT
    )
    assert modeled.ai_model == "anthropic/claude-sonnet-5"
    assert modeled.max_tokens == 100000
    assert modeled.reasoning_effort == "high"
    assert "{{ ref('orders') }}" in (modeled.instructions or "")
    assert [agent.name for agent in evals["analyst_only"].eval.agents] == ["analyst"]

    revenue = evals["revenue"]
    assert (revenue.package, revenue.path, revenue.tags) == (
        "eval_nodes",
        "models/finance/revenue.yml",
        ["finance"],
    )
    (total,) = revenue.eval.cases
    assert (total.trials, total.min_pass_count, total.tags) == (3, 2, ["finance"])
    assert total.columns == [spec.Column(name="revenue", description="Total revenue.")]
    assert [assertion.name for assertion in total.assertions] == [
        "one_row",
        "sums_every_order",
        "not_null_revenue",
    ]
    judge = total.assertions[1]
    assert judge == spec.Assertion(
        name="sums_every_order",
        kind=spec.LlmJudge(
            model="openai/gpt-5-mini",
            rubric="Sums the amount of every order in {{ ref('orders') }}.",
        ),
    )
    assert total.assertions[2].kind == spec.DataTest(
        sql="{{ test_not_null(model=this, column_name='revenue') }}",
        test="not_null",
        column="revenue",
    )

    count_orders = evals["order_counts"].eval.cases[0]
    assert [
        (assertion.name, assertion.kind.sql)
        for assertion in count_orders.assertions
        if isinstance(assertion.kind, spec.DataTest) and assertion.kind.test is not None
    ] == [
        ("has_rows", "{{ test_has_rows(model=this) }}"),
        ("not_null_n", "{{ test_not_null(model=this, column_name='n') }}"),
        ("eval_nodes_positive_n", "{{ eval_nodes.test_positive(model=this, column_name='n') }}"),
        ("at_least_n", "{{ test_at_least(model=this, column_name='n', min=1) }}"),
    ]
    assert "{{ var('expected_orders') }}" in count_orders.assertions[2].kind.sql

    # A classifier's strings render as they're read; it needs >= 0.8 of its classes if it doesn't
    # say.
    answers, basis = (assertion.kind for assertion in evals["classified"].eval.cases[0].assertions)
    assert answers == spec.Classifier(
        instructions="Does it count all 3 orders?",
        classes={"true": "It counts them all.", "false": "It doesn't."},
        expect=["true"],
        succeed_if=spec.SucceedIf(">=", 0.8),
        model="jev-latest",
    )
    assert isinstance(basis, spec.Classifier)
    assert list(basis.classes) == ["net", "gross", "unclear"]
    assert (basis.expect, basis.succeed_if) == (["net", "gross"], spec.SucceedIf("<", 0.2))

    # What an eval's SQL, rubrics and agents' instructions reference, as dbt v2's eval node
    # depends on it.
    assert evals["revenue"].depends_on == ["model.eval_nodes.orders"]
    # Its agents' too: `modeled`'s instructions reference `orders`.
    assert evals["classified"].depends_on == ["model.eval_nodes.orders"]
    assert evals["analyst_only"].depends_on == []

    retired = evals["retired"]
    assert not retired.enabled
    assert retired.eval.cases[0].question == "Which of the 3 orders is largest?"


def test_problems_are_reported_where_they_are(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Every problem in an agent or eval, each with its file, including what dbt v2 runs but dbt v1
    doesn't yet. An eval that names only agents with problems of their own isn't reported again.
    A judge's provider is checked as the command starts, as dbt v2 checks it.
    """
    parsed = _parsed("eval_spec_errors", tmp_path, monkeypatch)
    assert [(problem.path, problem.message) for problem in parsed.problems] == [
        (
            "models/evals.yml",
            "There is more than one entry named 'fine' under `evals:` in package"
            " 'eval_spec_errors': models/evals.yml, models/more_evals.yml",
        ),
        (
            "models/agents.yml",
            "Agent 'modeled' has model 'claude-sonnet-5'; name models as provider/model,"
            " e.g. openai/gpt-5-mini",
        ),
        (
            "models/agents.yml",
            "Agent 'prod_agent' has `type: http`; the agent types are base, claude_code",
        ),
        (
            "models/agents.yml",
            "Agent 'redirected' has `api_base`, but its model 'dbt/gpt-5.5' runs on your dbt"
            " platform account's AI gateway; remove `api_base`",
        ),
        (
            "models/agents.yml",
            "Agent 'unnamed' has model 'dbt'; name models as provider/model, e.g. openai/gpt-5-mini",
        ),
        (
            "models/evals.yml",
            "Eval 'bad_assertions': case 'count': assertion 'regex' needs a `type`: one of"
            " data_test, classifier, llm_judge",
        ),
        (
            "models/evals.yml",
            "Eval 'bad_assertions': case 'count': assertion 'classes' expects 'four', which"
            " isn't one of its `classes`: three",
        ),
        ("models/evals.yml", "Eval 'typo': case 'count' has no assertions; give it at least one"),
        (
            "models/evals.yml",
            "Eval 'unknown_agent' runs on agent 'nobody', which isn't an agent of its package;"
            " its agents are: analyst, gateway_agent, gemini_agent",
        ),
        # What evals reference is resolved once its package's agents and evals are read.
        (
            "models/evals.yml",
            "Eval 'eval.eval_spec_errors.missing_model' depends on a node named 'no_such_model'"
            " which was not found",
        ),
    ]
    assert [(problem.path, problem.message) for problem in parsed.warnings] == [
        ("models/evals.yml", 'Ignored unexpected key `"agents"`. YAML path: `agents`.'),
        (
            "models/evals.yml",
            'Ignored unexpected key `"asertions"`. YAML path: `cases[0].asertions`.',
        ),
    ]
    # `v1_unsupported` is valid, as its missing `ref()` is only found as its rubric renders.
    assert [parsed_eval.eval.name for parsed_eval in parsed.evals] == [
        "names_agents",
        "v1_unsupported",
    ]


_CLASSES = "{instructions: Which count?, classes: {three: Three., four: Four.}}"
# What dbt v2's own checks start with; what it deserializes is reported as serde reports it.
_IN = "Eval 'bad': case 'count': "


@pytest.mark.parametrize(
    ("assertion", "message"),
    [
        (
            "{name: both, type: data_test, sql: select 1, test: unique}",
            _IN + "assertion 'both' has both `sql` and `test`; give it one or the other",
        ),
        (
            "{name: neither, type: data_test}",
            _IN + "assertion 'neither' needs `sql`, a query whose rows are failures, or `test`, a"
            " generic data test such as unique",
        ),
        (
            "{type: data_test, sql: select 1}",
            _IN + "an assertion needs a `name`; only a generic test's defaults to its own",
        ),
        (
            "{name: args, type: data_test, sql: select 1, arguments: {min: 1}}",
            _IN + "assertion 'args' has `arguments`, which only a generic `test` takes",
        ),
        (
            "{type: data_test, test: 'not a name'}",
            _IN + "test 'not a name' has `test: not a name`; name a generic data test as name or"
            " package.name, such as unique or dbt_utils.at_least_one",
        ),
        (
            "{type: data_test, test: .unique}",
            _IN + "test '.unique' has `test: .unique`; name a generic data test as name or"
            " package.name, such as unique or dbt_utils.at_least_one",
        ),
        (
            "{type: data_test, test: at_least, arguments: {model: orders}}",
            _IN
            + "test 'at_least' has argument `model`; dbt passes `model`, the agent's rows, itself",
        ),
        (
            f"{{name: c, type: classifier, given: {_CLASSES}, expect: five, model: jev-latest}}",
            _IN + "assertion 'c' expects 'five', which isn't one of its `classes`: three, four",
        ),
        (
            f"{{name: c, type: classifier, given: {_CLASSES}, expect: [], model: jev-latest}}",
            _IN + "assertion 'c' expects no class; name one of its `classes`",
        ),
        (
            f"{{name: c, type: classifier, given: {_CLASSES}, expect: three, succeed_if: 0.8,"
            " model: jev-latest}",
            _IN
            + "assertion 'c' has `succeed_if: 0.8`; compare the expected classes' probability to a"
            ' number between 0 and 1 with >, >=, < or <=, such as ">0.8"',
        ),
        (
            f"{{name: c, type: classifier, given: {_CLASSES}, expect: three, succeed_if: '>1.5',"
            " model: jev-latest}",
            _IN
            + "assertion 'c' has `succeed_if: \">1.5\"`; compare the expected classes' probability"
            ' to a number between 0 and 1 with >, >=, < or <=, such as ">0.8"',
        ),
        (
            f"{{name: c, type: classifier, given: {_CLASSES}, expect: three, model: openai/gpt-5}}",
            _IN
            + "assertion 'c' has model 'openai/gpt-5'; a classifier runs on a TypeSafe Jev model,"
            " such as jev-latest",
        ),
        pytest.param(
            "{name: c, type: classifier, given: {instructions: Which?, classes: {"
            + ", ".join(f"c{n}: C{n}." for n in range(256))
            + "}}, expect: c0, model: jev-latest}",
            _IN + "assertion 'c' has 256 `classes`; a classifier takes at most 255",
            id="too_many_classes",
        ),
        (
            "{name: c, type: classifier, expect: three, model: jev-latest}",
            "YAML error: missing field `given`",
        ),
        (
            "{name: c, type: classifier, given: {instructions: Which?}, expect: three,"
            " model: jev-latest}",
            "YAML error: given: missing field `classes`",
        ),
        (
            "{name: c, type: classifier, given: {instructions: , classes: {three: Three.}},"
            " expect: three, model: jev-latest}",
            "YAML error: given.instructions: invalid type: unit value, expected a string",
        ),
        (
            "{name: c, type: classifier, given: {instructions: Which?, classes: {'true': Yes.,"
            " 'false': No.}}, expect: true, model: jev-latest}",
            "YAML error: expect: data did not match any variant of untagged enum OneOrMany",
        ),
        (
            f"{{name: c, type: classifier, given: {_CLASSES}, expect: three, succeed_if: true,"
            " model: jev-latest}",
            "YAML error: succeed_if: data did not match any variant of untagged enum SucceedIfText",
        ),
        (
            "{name: j, type: llm_judge, model: openai/gpt-5-mini, rubric: [Counts.]}",
            "YAML error: rubric: invalid type: sequence, expected a string",
        ),
        (
            "{name: j, type: llm_judge, model: openai/gpt-5-mini, rubric: '{{ ref(\"orders\" }}'}",
            _IN + "assertion 'j' has `rubric` that isn't valid Jinja: unexpected '}', expected ')'",
        ),
        (
            "{name: t, type: data_test, test: at_least, arguments: [1]}",
            _IN + "assertion 't' has `arguments` that aren't a mapping of names to values",
        ),
        (
            "{name: c, type: llm_judge, model: openai/gpt-5-mini, rubric: Counts.}",
            _IN + "assertion 'c' has `type: llm_judge`; a column's assertions are data tests,"
            " with `type: data_test`",
        ),
        (
            f"{{name: c, type: classifier, given: {_CLASSES}, expect: three,"
            " succeed_if: 2024-01-01, model: jev-latest}",
            _IN + "assertion 'c' has `succeed_if: \"2024-01-01\"`; compare the expected classes'"
            ' probability to a number between 0 and 1 with >, >=, < or <=, such as ">0.8"',
        ),
        (
            "{type: llm_judge, model: openai/gpt-5-mini, rubric: Counts.}",
            "YAML error: missing field `name`",
        ),
        (
            # YAML reads `true:` as a flag, not a class.
            "{name: c, type: classifier, given: {instructions: Which?, classes: {true: Yes.,"
            " false: No.}}, expect: 'true', model: jev-latest}",
            "YAML error: given.classes: invalid type: boolean `true`, expected a string",
        ),
    ],
)
def test_assertion_problems(
    assertion: str, message: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each problem of an assertion, one of the case's own or, for a column's, a column's."""
    if "a column's assertions" in message:
        assertions = f"columns: [{{name: n, assertions: [{assertion}]}}]"
        message = message.replace(_IN, _IN + "column 'n': ")
    else:
        assertions = f"assertions: [{assertion}]"
    parsed = _parsed(
        "eval_nodes",
        tmp_path,
        monkeypatch,
        {
            "models/bad.yml": f"""
version: 2
evals:
  - name: bad
    cases:
      - name: count
        question: How many orders are there?
        {assertions}
"""
        },
    )
    assert [problem.message for problem in parsed.problems] == [message]


def test_references_are_checked_as_dbt_v2_checks_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    What an eval references must exist before any agent runs, and its Jinja must parse. A call
    whose positional arguments aren't all strings is left to run, but its keyword arguments are
    evaluated as dbt v2 evaluates them, and a disabled case never runs.
    """
    parsed = _parsed(
        "eval_nodes",
        tmp_path,
        monkeypatch,
        {
            "models/retired_model.sql": "{{ config(enabled=false) }} select 1 as id",
            "models/referencing.yml": """
version: 2
agents:
  - name: unparsed
    type: base
    ai_model: openai/gpt-5-mini
    instructions: "Use {{ ref('orders' }}."
evals:
  - name: referencing
    config:
      agents: [analyst]
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: sourced
            type: data_test
            sql: select 1 from {{ source('shop', 'orders') }}, {{ ref(var('table')) }}
          - name: measured
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: >
              Uses {{ metric('eval_nodes', 'revenue') }}, not {{ ref('orders', v=2) }} or
              {{ ref('retired_model') }}, nor {{ ref('orders', v=var('nope')) }}.
      - name: retired
        config:
          enabled: false
        question: How many?
        assertions:
          - name: missing
            type: data_test
            sql: select 1 from {{ ref('no_such_model') }}
  - name: unparsed
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: broken
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: "{% if %}"
""",
        },
    )
    problems = [problem.message for problem in parsed.problems]
    assert problems[:-1] == [
        "Agent 'unparsed' has `instructions` that isn't valid Jinja: unexpected '}', expected ')'",
        "Eval 'unparsed': case 'count': assertion 'broken' has `rubric` that isn't valid Jinja:"
        " Expected an expression, got 'end of statement block'",
        "Eval 'eval.eval_nodes.referencing' depends on a source named 'shop.orders' which was"
        " not found",
        "Eval 'eval.eval_nodes.referencing' depends on a metric named 'revenue' in package or"
        " project 'eval_nodes' which was not found",
        "Eval 'eval.eval_nodes.referencing' depends on a node named 'orders' with version '2'"
        " which was not found",
        "Eval 'eval.eval_nodes.referencing' depends on a node named 'retired_model' which is"
        " disabled",
    ]
    assert problems[-1].startswith(
        "Eval 'eval.eval_nodes.referencing': Required var 'nope' not found in config"
    ), problems[-1]


def test_references_resolve_as_dbt_resolves_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A source, a model of a named package and a model's version are what the eval depends on."""
    parsed = _parsed(
        "eval_nodes",
        tmp_path,
        monkeypatch,
        {
            "models/versioned_v1.sql": "select 1 as id",
            "models/versioned_v2.sql": "select 2 as id",
            "models/resolved.yml": """
version: 2
sources:
  - name: shop
    tables: [{name: raw_orders}]
models:
  - name: versioned
    latest_version: 2
    versions: [{v: 1}, {v: 2}]
evals:
  - name: resolved
    config:
      agents: [analyst]
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: counted
            type: data_test
            sql: >
              select 1 from {{ source('shop', 'raw_orders') }}, {{ ref('eval_nodes', 'orders') }},
              {{ ref('versioned', version=1) }}
""",
        },
    )
    assert parsed.problems == []
    (resolved,) = (each for each in parsed.evals if each.eval.name == "resolved")
    assert resolved.depends_on == [
        "source.eval_nodes.shop.raw_orders",
        "model.eval_nodes.orders",
        "model.eval_nodes.versioned.v1",
    ]


def test_case_config_problems(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A case can't need more passing trials than it has; one disabled only warns, as it never runs."""
    parsed = _parsed(
        "eval_nodes",
        tmp_path,
        monkeypatch,
        {
            "models/bad.yml": """
version: 2
evals:
  - name: bad
    config:
      trials: 2
      min_pass_count: 3
    cases:
      - name: count
        question: How many orders are there?
        assertions: [{name: one, type: data_test, sql: select 1}]
      - name: disabled_case
        config:
          enabled: false
        question: ""
        assertions:
          - {name: one, type: data_test, sql: select 1}
          - {name: judged, type: llm_judge, model: openai/gpt-5-mini}
"""
        },
    )
    assert [problem.message for problem in parsed.problems] == [
        "Eval 'bad': case 'count' has `min_pass_count: 3`, more than its 2 trials; it can't be"
        " larger than `trials`"
    ]
    assert [problem.message for problem in parsed.warnings] == [
        "Eval 'bad': case 'disabled_case' has `min_pass_count: 3`, more than its 2 trials; it can't be"
        " larger than `trials`",
        "Eval 'bad': case 'disabled_case' has an empty `question`; give it the question agents answer",
        "YAML error: missing field `rubric`",
    ]


_JUDGED = """
          - name: judged
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: Counts orders."""


def test_entries_render_as_dbt_v2_renders_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    A string that is one `{{ }}` expression is its value, e.g. a number or a flag, and its name
    renders too. A case's config replaces its eval's key by key, except `meta`, which merges. An
    eval runs on the agents its config names, once each, in its order. A blank rubric is a rubric.
    A generic test's arguments are passed as dbt passes them: a call dbt renders, or a `{{ }}`
    expression, as that expression, and anything else as a literal. YAML is read as YAML 1.2, as
    dbt v2 reads it: `yes`, `on`, `010`, `1:30` and timestamps are text, and `1e3` is a number.
    An expression's value is a YAML value, so a tuple or a generator is a sequence.
    """
    parsed = _parsed(
        "eval_nodes",
        tmp_path,
        monkeypatch,
        {
            "models/rendered.yml": f"""
version: 2
evals:
  - name: "{{{{ 'ren' ~ 'dered' }}}}"
    config:
      agents: [modeled, analyst, modeled]
      trials: "{{{{ var('n', 2) }}}}"
      tags: [base]
      meta:
        owner: "{{{{ 'fin' ~ 'ance' }}}}"
        tier: 1
        pair: "{{{{ (1, 2) }}}}"
        counted: "{{{{ range(2) }}}}"
        big: 1e3
        octal: 010
        clock: 1:30
        stamp: 2024-01-01 10:00:00
    cases:
      - name: inherited
        question: "Which of the {{{{ var('expected_orders') }}}} orders is largest?"
        assertions:
          - name: blank
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: ""
      - name: overridden
        question: How many?
        config:
          trials: 5
          tags: [own]
          meta: {{tier: 2}}
        assertions:
          - name: shaped
            type: data_test
            test: shaped
            arguments:
              to: ref('orders')
              values: ["it's", plain]
              min: "{{{{ var('expected_orders') }}}}"
              strict: true
      - name: switched
        question: on
        assertions:
          - name: answers
            type: classifier
            given:
              instructions: Does it count them?
              classes:
                yes: It does.
                no: It doesn't.
            expect: yes
            model: jev-latest
      # Rust's `trim` keeps the information separators that Python's `strip` drops.
      - name: separated
        question: "\\x1c"
        assertions:{_JUDGED}
      - name: marked
        question: "{{{{ 'How many?' | safe }}}}"
        assertions:{_JUDGED}
  - name: prod_only
    config:
      enabled: "{{{{ target.name == 'prod' }}}}"
    cases:
      - name: count
        question: How many orders are there?
        assertions:{_JUDGED}
""",
        },
    )
    assert parsed.problems == []
    evals = {parsed_eval.eval.name: parsed_eval for parsed_eval in parsed.evals}
    rendered = evals["rendered"]
    assert [agent.name for agent in rendered.eval.agents] == ["modeled", "analyst"]
    meta = {
        "owner": "finance",
        "tier": 1,
        "pair": [1, 2],
        "counted": [0, 1],
        "big": 1000.0,
        "octal": "010",
        "clock": "1:30",
        "stamp": "2024-01-01 10:00:00",
    }
    assert (rendered.tags, rendered.meta) == (["base"], meta)
    inherited, overridden, switched, separated, marked = rendered.eval.cases
    assert inherited.question == "Which of the 3 orders is largest?"
    assert (inherited.trials, inherited.min_pass_count, inherited.tags, inherited.meta) == (
        2,
        2,
        ["base"],
        meta,
    )
    assert inherited.assertions[0].kind == spec.LlmJudge(model="openai/gpt-5-mini", rubric="")
    assert (overridden.trials, overridden.min_pass_count, overridden.tags, overridden.meta) == (
        5,
        5,
        ["own"],
        {**meta, "tier": 2},
    )
    assert overridden.assertions[0].kind == spec.DataTest(
        sql='{{ test_shaped(model=this, to=ref(\'orders\'), values=["it\'s","plain"],'
        " min=var('expected_orders'), strict=true) }}",
        test="shaped",
    )
    assert switched.question == "on"
    assert switched.assertions[0].kind == spec.Classifier(
        instructions="Does it count them?",
        classes={"yes": "It does.", "no": "It doesn't."},
        expect=["yes"],
        succeed_if=spec.SucceedIf(">=", 0.8),
        model="jev-latest",
    )
    assert (separated.question, marked.question) == ("\x1c", "How many?")
    assert type(marked.question) is str
    # Its argument's `ref()` too, before what `modeled`'s instructions reference.
    assert rendered.depends_on == ["model.eval_nodes.orders"]
    assert not evals["prod_only"].enabled


def test_bad_agents_are_reported_and_dropped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Each agent's problems, by name, as dbt v2 reports them: what it deserializes as serde does,
    then its own checks. An eval that names only agents with problems isn't reported again. A
    timeout is a duration as humantime reads it.
    """
    parsed = _parsed(
        "eval_nodes",
        tmp_path,
        monkeypatch,
        {
            "models/more_agents.yml": f"""
version: 2
agents:
  - name: no_type
    ai_model: openai/gpt-5-mini
  - name: http_agent
    type: http
    ai_model: openai/gpt-5-mini
  - name: wrong_keys
    type: base
    ai_model: openai/gpt-5-mini
    command: [./answer]
  - name: bad_model
    type: base
    ai_model: gpt-5-mini
  - name: bad_effort
    type: base
    ai_model: openai/gpt-5-mini
    reasoning_effort: extreme
  - name: no_tokens
    type: base
    ai_model: openai/gpt-5-mini
    max_tokens: 0
  - name: defaulted
    type: base
    ai_model: openai/gpt-5-mini
    default: true
  - name: elsewhere
    type: base
    ai_model: dbt/gpt-5.5
    api_base: https://example.com
  - name: unrendered
    type: base
    ai_model: openai/gpt-5-mini
    api_base: "{{{{ var('missing_var') }}}}"
  - {{name: bad_timeout_int, type: base, ai_model: openai/gpt-5-mini, timeout: 90}}
  - {{name: bad_timeout_unitless, type: base, ai_model: openai/gpt-5-mini, timeout: "90"}}
  - {{name: bad_timeout_word, type: base, ai_model: openai/gpt-5-mini, timeout: soon}}
  - {{name: bad_timeout_dot, type: base, ai_model: openai/gpt-5-mini, timeout: 1.h}}
  - {{name: bad_timeout_zero, type: base, ai_model: openai/gpt-5-mini, timeout: 0s}}
  - {{name: t_seconds, type: base, ai_model: openai/gpt-5-mini, timeout: 90s}}
  - {{name: t_spaced, type: base, ai_model: openai/gpt-5-mini, timeout: 1h 30m}}
  - {{name: t_joined, type: base, ai_model: openai/gpt-5-mini, timeout: 1h30m}}
  - {{name: t_minutes, type: base, ai_model: openai/gpt-5-mini, timeout: 10min}}
  - {{name: t_weeks, type: base, ai_model: openai/gpt-5-mini, timeout: 2w}}
  - {{name: t_fraction, type: base, ai_model: openai/gpt-5-mini, timeout: 1.5h}}
evals:
  - name: on_rejected
    config:
      agents: [no_type, unrendered]
    cases:
      - name: count
        question: How many orders are there?
        assertions:{_JUDGED}
  - name: timed
    config:
      agents: [t_seconds, t_spaced, t_joined, t_minutes, t_weeks, t_fraction]
    cases:
      - name: count
        question: How many orders are there?
        assertions:{_JUDGED}
""",
        },
    )
    agent_takes = (
        "an agent takes name, type, ai_model, api_base, max_tokens, reasoning_effort,"
        " instructions, timeout"
    )
    problems = [problem.message.split("\n")[0] for problem in parsed.problems]
    assert problems == [
        "YAML error: reasoning_effort: unknown variant `extreme`, expected one of `none`,"
        " `minimal`, `low`, `medium`, `high`, `xhigh`, `max`",
        "Agent 'bad_model' has model 'gpt-5-mini'; name models as provider/model, e.g."
        " openai/gpt-5-mini",
        "Agent 'bad_timeout_dot' has `timeout: 1.h`; give a duration like 90s, 10m or 1h",
        "YAML error: timeout: invalid type: integer `90`, expected a string",
        "Agent 'bad_timeout_unitless' has `timeout: 90`; give a duration like 90s, 10m or 1h",
        "Agent 'bad_timeout_word' has `timeout: soon`; give a duration like 90s, 10m or 1h",
        "Agent 'bad_timeout_zero' has `timeout: 0s`; give a duration like 90s, 10m or 1h",
        f"Agent 'defaulted' has unknown field `default`; {agent_takes}",
        "Agent 'elsewhere' has `api_base`, but its model 'dbt/gpt-5.5' runs on your dbt platform"
        " account's AI gateway; remove `api_base`",
        "Agent 'http_agent' has `type: http`; the agent types are base, claude_code",
        "YAML error: max_tokens: invalid value: integer `0`, expected a nonzero u64",
        "YAML error: missing field `type`",
        # As dbt says a var is missing.
        "Required var 'missing_var' not found in config:",
        f"Agent 'wrong_keys' has unknown field `command`; {agent_takes}",
    ]
    (timed,) = (each.eval for each in parsed.evals if each.eval.name == "timed")
    assert [agent.timeout for agent in timed.agents] == [90, 5400, 5400, 600, 1_209_600, 5400]
    assert "on_rejected" not in [each.eval.name for each in parsed.evals]


def test_claude_code_agents(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    A `claude_code` agent runs on Claude Code, on its own sign-in: an Anthropic model, at one of
    Claude Code's reasoning efforts, with no endpoint of its own.
    """
    parsed = _parsed(
        "eval_nodes",
        tmp_path,
        monkeypatch,
        {
            "models/claude_agents.yml": f"""
version: 2
agents:
  - name: claude
    type: claude_code
    ai_model: anthropic/claude-haiku-5-5
    reasoning_effort: high
  - name: not_anthropic
    type: claude_code
    ai_model: openai/gpt-5-mini
  - name: redirected
    type: claude_code
    ai_model: anthropic/claude-haiku-5-5
    api_base: https://example.com
  - name: no_thinking
    type: claude_code
    ai_model: anthropic/claude-haiku-5-5
    reasoning_effort: minimal
  - name: no_provider
    type: claude_code
    ai_model: claude-haiku-5-5
  - name: on_dbt
    type: claude_code
    ai_model: dbt/claude-haiku-5-5
    api_base: https://example.com
evals:
  - name: on_claude
    config:
      agents: [claude]
    cases:
      - name: count
        question: How many orders are there?
        assertions:{_JUDGED}
""",
        },
    )
    problems = [problem.message for problem in parsed.problems]
    assert problems == [
        # Once: the model is named wrong, for any agent.
        "Agent 'no_provider' has model 'claude-haiku-5-5'; name models as provider/model, e.g."
        " openai/gpt-5-mini",
        "Agent 'no_thinking' has `reasoning_effort: minimal`; a claude_code agent's is one of"
        " low, medium, high, xhigh, max",
        "Agent 'not_anthropic' has model 'openai/gpt-5-mini'; a claude_code agent runs on an"
        " anthropic/ model, e.g. anthropic/claude-haiku-5-5",
        "Agent 'on_dbt' has model 'dbt/claude-haiku-5-5'; a claude_code agent runs on an"
        " anthropic/ model, e.g. anthropic/claude-haiku-5-5",
        # Once: whatever its model, it runs on Claude Code's sign-in.
        "Agent 'on_dbt' has `api_base`, but a claude_code agent runs on Claude Code's own"
        " sign-in; remove `api_base`",
        "Agent 'redirected' has `api_base`, but a claude_code agent runs on Claude Code's own"
        " sign-in; remove `api_base`",
    ]
    (on_claude,) = (each.eval for each in parsed.evals if each.eval.name == "on_claude")
    assert on_claude.agents == [
        spec.Agent(
            name="claude",
            ai_model="anthropic/claude-haiku-5-5",
            reasoning_effort="high",
            type="claude_code",
        )
    ]


def test_bad_evals_and_cases_are_reported(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Each eval's problems, by name, in the order dbt v2 checks them: what it deserializes stops
    the eval at its first problem, even in a disabled case, whose own checks only warn. Keys
    nothing reads warn, as in any properties file.
    """
    parsed = _parsed(
        "eval_nodes",
        tmp_path,
        monkeypatch,
        {
            "models/bad_evals.yml": f"""
version: 2
evals:
  - name: no_cases
  - name: no_runs
    config:
      trials: 0
    cases: []
  - name: zero
    config:
      min_pass_count: 0
    cases: []
  - name: yes_flag
    config:
      enabled: yes
    cases: []
  - name: no_agents
    config:
      agents: []
    cases:
      - name: count
        question: How many orders are there?
        assertions:{_JUDGED}
  - name: strict_disabled
    cases:
      - name: retired
        config: nope
        question: How many orders are there?
        assertions:{_JUDGED}
  - name: warned
    descripton: A typo.
    'odd"key': 1
    cases:
      - name: count
        question: How many orders are there?
        assertions:{_JUDGED}
            grader_refs: [orders]
  - name: counted
    config:
      trials: 3
      min_pass_count: 2
    cases:
      - name: fewer_trials
        question: How many orders are there?
        config:
          trials: 1
        assertions: &assertions
          - name: one_row
            type: data_test
            sql: select 1 from {{{{ this }}}} having count(*) <> 1
      - name: too_many
        question: How many orders are there?
        config:
          min_pass_count: 4
        assertions: *assertions
      - name: fine
        question: How many orders are there?
        config:
          trials: 5
        assertions: *assertions
  - name: broken
    cases:
      - name: bad_assertions
        question: Anything?
        assertions:
          - name: no_type
            sql: select 1
          - name: old_sql
            type: sql
            sql: select 1
          - name: unknown
            type: regex
          - name: classes
            type: classifier
            given:
              instructions: Which basis?
              classes:
                net: Net.
            expect: [net, gross]
            succeed_if: ">1.5"
            model: jev-latest
      - name: no_assertions
        question: Anything?
      - name: no_question
        question: "  "
        assertions:
          - name: ok
            type: data_test
            sql: select 1 from {{{{ this }}}} where false
      - name: twice
        question: Again?
        assertions:
          - name: ok
            type: data_test
            sql: select 1
          - name: ok
            type: data_test
            sql: select 2
      - name: again
        question: Again?
        assertions: &once
          - name: ok
            type: data_test
            sql: select 1
      - name: again
        question: Again?
        assertions: *once
""",
        },
    )
    in_case = "Eval 'broken': case 'bad_assertions': assertion"
    needs_type = "needs a `type`: one of data_test, classifier, llm_judge"
    compare = (
        "compare the expected classes' probability to a number between 0 and 1 with >, >=, < or"
        ' <=, such as ">0.8"'
    )
    assert [problem.message for problem in parsed.problems] == [
        f"{in_case} 'no_type' {needs_type}",
        f"{in_case} 'old_sql' {needs_type}",
        f"{in_case} 'unknown' {needs_type}",
        f"{in_case} 'classes' expects 'gross', which isn't one of its `classes`: net",
        f"{in_case} 'classes' has `succeed_if: \">1.5\"`; {compare}",
        "Eval 'broken': case 'no_assertions' has no assertions; give it at least one",
        "Eval 'broken': case 'no_question' has an empty `question`; give it the question agents"
        " answer",
        "Eval 'broken': case 'twice' has more than one assertion named 'ok'",
        "Eval 'broken' has more than one case named 'again'",
        "Eval 'counted': case 'fewer_trials' has `min_pass_count: 2`, more than its 1 trial; it"
        " can't be larger than `trials`",
        "Eval 'counted': case 'too_many' has `min_pass_count: 4`, more than its 3 trials; it"
        " can't be larger than `trials`",
        "Eval 'no_agents' has `agents: []`; name the agents it runs on, or leave `agents` out to"
        " run it on every agent",
        "Eval 'no_cases' has no cases; give it at least one",
        "YAML error: config.trials: invalid value: integer `0`, expected a nonzero u32",
        'YAML error: cases[0].config: invalid type: string "nope", expected struct CaseConfig',
        'YAML error: config.enabled: invalid type: string "yes", expected a boolean',
        "YAML error: config.min_pass_count: invalid value: integer `0`, expected a nonzero u32",
    ]
    assert [problem.message for problem in parsed.warnings] == [
        'Ignored unexpected key `"descripton"`. YAML path: `descripton`.',
        'Ignored unexpected key `"odd\\"key"`. YAML path: `odd"key`.',
        'Ignored unexpected key `"grader_refs"`. YAML path: `grader_refs`.',
    ]
    (warned,) = (each for each in parsed.evals if each.path == "models/bad_evals.yml")
    assert warned.eval.name == "warned"


def test_files_are_read_as_dbt_v2_reads_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    A file whose `agents:` or `evals:` isn't a list of mappings isn't read at all. An entry's
    name can't have a space, and the first entry of a file that can't be named stops the rest of
    that file, its agents included, as dbt v2 indexes it.
    """
    valid = f"""
    cases:
      - name: count
        question: How many orders are there?
        assertions:{_JUDGED}"""
    parsed = _parsed(
        "eval_nodes",
        tmp_path,
        monkeypatch,
        {
            "models/first_fails.yml": f"version: 2\nevals:\n  - name: kept_out{valid}\nagents: {{x: 1}}\n",
            "models/jinja_entry.yml": "version: 2\nagents:\n  - \"{{ var('agent') }}\"\n",
            "models/mapped.yml": "version: 2\nevals: {a: 1}\n",
            "models/null_entry.yml": f"version: 2\nevals:\n  -\n  - name: after_null{valid}\n",
            "models/spaced.yml": f"""
version: 2
evals:
  - name: my eval{valid}
  - name: after{valid}
agents:
  - name: lost_agent
    type: base
    ai_model: openai/gpt-5-mini
""",
            "models/strings.yml": "version: 2\nevals: [nope]\n",
            "models/uses_lost.yml": f"""
version: 2
evals:
  - name: uses_lost
    config:
      agents: [lost_agent]{valid}
""",
        },
    )
    assert [(problem.path, problem.message) for problem in parsed.problems] == [
        ("models/first_fails.yml", "YAML error: agents: invalid type: map, expected a sequence"),
        (
            "models/jinja_entry.yml",
            "YAML error: agents: each entry must be a mapping, but this entry is a string. Jinja"
            " can give the value of a key in an entry, but not a whole entry.",
        ),
        ("models/mapped.yml", "YAML error: evals: invalid type: map, expected a sequence"),
        (
            "models/null_entry.yml",
            "YAML error: evals: each entry must be a mapping, but this entry is empty.",
        ),
        ("models/spaced.yml", "Resource name 'my eval' contains forbidden characters"),
        (
            "models/strings.yml",
            "YAML error: evals: each entry must be a mapping, but this entry is a string.",
        ),
        (
            "models/uses_lost.yml",
            "Eval 'uses_lost' runs on agent 'lost_agent', which isn't an agent of its package;"
            " its agents are: analyst, modeled",
        ),
    ]
    names = {parsed_eval.eval.name for parsed_eval in parsed.evals}
    assert not names & {"kept_out", "after", "after_null", "uses_lost"}


@pytest.mark.parametrize(
    ("text", "seconds"),
    [
        ("1 hour 2 min", 3720),
        ("4.2s", 4.2),
        ("0.5d", 43200),
        # Whitespace between digits is skipped, as humantime skips it.
        ("1 0s", 10),
        ("10µs", 1e-05),  # noqa: RUF001
        # A fraction of an hour or more must come to whole seconds.
        ("1.3333h", None),
        ("0.5ns", None),
        ("123", None),
        ("2 hours min", None),
        ("18446744073709551616s", None),
    ],
)
def test_durations_read_as_humantime_reads_them(text: str, seconds: float | None) -> None:
    assert duration.seconds(text) == seconds


@pytest.mark.parametrize(
    ("seconds", "shown"),
    [
        (0, "0s"),
        (0.3, "300ms"),
        (90.0004, "1m 30s 400us"),
        (86_400, "1day"),
        (2 * 86_400 + 3_600, "2days 1h"),
        (31_557_600 + 2_630_016, "1year 1month"),
    ],
)
def test_durations_are_shown_as_dbt_v2_shows_them(seconds: float, shown: str) -> None:
    """As Rust's `humantime` does, in a timeout's message."""
    assert duration.format_duration(seconds) == shown


def test_dbt_validates_agents_and_evals_without_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On adapters dbt validates schema files for, e.g. Snowflake, `agents:` and `evals:` are known."""
    jsonschemas = pytest.importorskip("dbt.jsonschemas.jsonschemas")
    monkeypatch.setattr(jsonschemas, "_can_run_validations", lambda: True)
    warnings: list[tuple[str, str]] = []
    monkeypatch.setattr(
        jsonschemas.deprecations,
        "warn",
        lambda name, **kwargs: warnings.append((kwargs["file"], kwargs.get("msg", name))),
    )
    _parsed("eval_nodes", tmp_path, monkeypatch)
    assert warnings == []
