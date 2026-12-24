"""
Reading agents and evals from properties files: dbt v2's `crates/dbt-eval/src/parse/tests.rs`, with
the same inputs and the same messages, except type errors, which are worded for Python (D2).

Packages here are unrendered: entries are read as written. Rendering is covered by `test_render.py`
and `test_parse_dbt.py`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
import yaml
from jinja2 import nodes

from dbt_metricflow_sql.evals_v2._render import IdentityRenderer, Renderer
from dbt_metricflow_sql.evals_v2._yaml import positions
from dbt_metricflow_sql.evals_v2.parse import (
    Diagnostic,
    Entry,
    PackageEntries,
    ParsedEval,
    SchemaFile,
    collect_entries,
    parse_package,
)
from dbt_metricflow_sql.evals_v2.spec import (
    DEFAULT_AGENT_TIMEOUT,
    Agent,
    Classifier,
    DataTest,
    LlmJudge,
)

AGENTS = """
agents:
  - name: analyst
    type: base
    ai_model: openai/gpt-5-mini
  - name: modeled
    type: base
    ai_model: anthropic/claude-sonnet-5
    api_base: https://a.com/base
    max_tokens: 100000
    reasoning_effort: high
    instructions: >
      Prefer Semantic Layer metrics over raw tables. {{ doc('revenue_basis') }}
    timeout: 90s
"""

# The spec's example eval, with one assertion of each type.
REVENUE = """
evals:
  - name: revenue
    description: Questions about company revenue.
    config:
      enabled: true
      trials: 3
      tags: [finance]
      meta:
        grace: is_cool
        tier: 1
      min_pass_count: 2
      group: finance
    cases:
      - name: net_revenue_q1
        question: What was net revenue in Q1 2026?
        config:
          trials: 5
          meta:
            tier: 2
        columns:
          - name: month
            description: The first day of the month.
            assertions:
              - type: data_test
                test: unique
          - name: net_revenue
            assertions:
              - type: data_test
                test: dbt_utils.accepted_range
                arguments:
                  min_value: 0
                  inclusive: true
        assertions:
          - name: one_row_per_month
            type: data_test
            sql: |
              select month from {{ this }}
              group by month having count(*) > 1
          - name: revenue_basis
            type: classifier
            given:
              instructions: Which revenue basis does the answer report?
              classes:
                net: Gross amounts minus refunds.
                gross: Gross amounts without subtracting refunds.
                other: Anything else.
            expect: net
            succeed_if: ">0.8"
            model: jev-latest
          - name: uses_net_revenue
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: >
              Uses {{ metric('net_revenue') }} over all of Q1 2026,
              based on data from {{ ref('fct_sales') }}.
      - name: gross_revenue_q1
        question: What was gross revenue in Q1 2026?
        config:
          enabled: false
        assertions:
          - name: judged
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: Reports gross revenue from {{ ref('retired') }}.
"""

ONE_ROW = """select 1 from {{ this }} having count(*) <> 1"""


@dataclass
class Result:
    evals: list[ParsedEval]
    diagnostics: list[Diagnostic]

    @property
    def errors(self) -> list[str]:
        return [d.message for d in self.diagnostics if d.level == "error"]

    @property
    def warnings(self) -> list[str]:
        return [d.message for d in self.diagnostics if d.level == "warning"]


def parse(
    files: list[tuple[str, str]],
    package: str = "evals",
    texts: bool = True,
    collect: bool = False,
    renderer: Renderer | None = None,
) -> Result:
    """
    Parses properties files (path, contents) as one package's. Entries are in file order, as Rust's
    test helper has them, unless `collect`, which collects them as v2 does: ordered by name.
    """
    if collect:
        schema_files = [
            SchemaFile(package, path, yaml.safe_load(text), text if texts else None)
            for path, text in files
        ]
        packages, diagnostics = collect_entries(schema_files)
    else:
        by_key: dict[str, list[Entry]] = {"agents": [], "evals": []}
        for path, text in files:
            composed = positions(text) if texts else None
            for key, items in yaml.safe_load(text).items():
                if key not in by_key:
                    continue
                for index, item in enumerate(items):
                    entry = Entry(item["name"], path, item, composed, (key, index))
                    by_key[key].append(entry)
        packages = [PackageEntries(package, tuple(by_key["agents"]), tuple(by_key["evals"]))]
        diagnostics = []
    evals: list[ParsedEval] = []
    for entries in packages:
        parsed, problems = parse_package(entries, renderer or IdentityRenderer())
        evals.extend(parsed)
        diagnostics.extend(problems)
    return Result(evals, diagnostics)


def parse_with_agents(evals: str) -> Result:
    """Parses evals that use the agents in `AGENTS`."""
    return parse([("models/agents.yml", AGENTS), ("models/evals.yml", evals)])


def revenue() -> ParsedEval:
    """The spec's example, parsed: one eval, and no errors."""
    parsed = parse_with_agents(REVENUE)
    assert parsed.errors == []
    assert len(parsed.evals) == 1
    return parsed.evals[0]


def call_text(call: nodes.Call) -> str:
    """A found call as source, its string arguments and constant keyword arguments in order."""
    assert isinstance(call.node, nodes.Name)
    parts = [repr(arg.value) for arg in call.args if isinstance(arg, nodes.Const)]
    parts += [
        f"{kw.key}={kw.value.value!r}" for kw in call.kwargs if isinstance(kw.value, nodes.Const)
    ]
    return f"{call.node.name}({', '.join(parts)})"


def depends_on(parsed: ParsedEval) -> list[str]:
    return [call_text(reference.call) for reference in parsed.depends_on]


def test_reads_the_spec_examples_node() -> None:
    """The enabled cases' references, once each: the disabled case's `ref('retired')` isn't one."""
    node = revenue()
    assert node.path == "models/evals.yml"
    assert node.package == "evals"
    assert node.enabled
    assert node.tags == ("finance",)
    assert node.meta["grace"] == "is_cool"
    assert depends_on(node) == ["metric('net_revenue')", "ref('fct_sales')"]


def test_reads_the_spec_examples_eval_and_agents() -> None:
    eval_ = revenue().eval
    assert eval_.name == "revenue"
    assert eval_.description == "Questions about company revenue."
    assert eval_.group == "finance"
    assert eval_.agents == (
        Agent("analyst", "openai/gpt-5-mini", None, None, None, None, DEFAULT_AGENT_TIMEOUT),
        Agent(
            "modeled",
            "anthropic/claude-sonnet-5",
            "https://a.com/base",
            100000,
            "high",
            # Kept as written, to render when the eval runs.
            "Prefer Semantic Layer metrics over raw tables. {{ doc('revenue_basis') }}\n",
            timedelta(seconds=90),
        ),
    )


def test_cases_take_their_evals_config() -> None:
    """A case's config replaces its eval's key by key, except `meta`, which merges."""
    (case,) = revenue().eval.cases
    assert case.name == "net_revenue_q1"
    assert case.question == "What was net revenue in Q1 2026?"
    # Set on the case, so it replaces the eval's.
    assert case.trials == 5
    # Not set on the case, so it's the eval's.
    assert case.min_pass_count == 2
    assert case.tags == ("finance",)
    assert case.meta["grace"] == "is_cool"
    assert case.meta["tier"] == 2


def test_reads_each_assertion_type() -> None:
    assertions = revenue().eval.cases[0].assertions
    # The case's own assertions, then its columns'.
    assert [a.name for a in assertions] == [
        "one_row_per_month",
        "revenue_basis",
        "uses_net_revenue",
        "unique_month",
        "dbt_utils_accepted_range_net_revenue",
    ]
    assert [a.kind.type_name() for a in assertions] == [
        "data_test",
        "classifier",
        "llm_judge",
        "data_test",
        "data_test",
    ]
    data_test = assertions[0].kind
    assert isinstance(data_test, DataTest)
    assert (data_test.test, data_test.column) == (None, None)
    assert "{{ this }}" in data_test.sql
    classifier = assertions[1].kind
    assert isinstance(classifier, Classifier)
    assert list(classifier.classes) == ["net", "gross", "other"]
    assert classifier.expect == ("net",)
    assert (classifier.succeed_if.comparison, classifier.succeed_if.probability) == (">", 0.8)
    judge = assertions[2].kind
    assert isinstance(judge, LlmJudge)
    assert "{{ metric('net_revenue') }}" in judge.rubric


def test_generic_data_tests_call_their_macro() -> None:
    case = revenue().eval.cases[0]
    assert [(c.name, c.description) for c in case.columns] == [
        ("month", "The first day of the month."),
        ("net_revenue", None),
    ]
    unique = case.assertions[3].kind
    assert isinstance(unique, DataTest)
    assert (unique.test, unique.column) == ("unique", "month")
    assert unique.sql == "{{ test_unique(model=this, column_name='month') }}"
    ranged = case.assertions[4].kind
    assert isinstance(ranged, DataTest)
    assert ranged.sql == (
        "{{ dbt_utils.test_accepted_range(model=this, column_name='net_revenue', min_value=0, "
        "inclusive=true) }}"
    )


def test_generic_data_tests_take_arguments() -> None:
    """An argument that is a `ref()` call, or a `{{ }}` expression, is passed as that expression."""
    parsed = parse_with_agents(
        """
evals:
  - name: tests
    cases:
      - name: count
        question: How many orders are there per status?
        assertions:
          - type: data_test
            test: dbt_utils.equal_rowcount
            arguments:
              compare_model: ref('order_statuses')
          - name: statuses
            type: data_test
            test: accepted_values
            arguments:
              column_name: status
              values: [placed, "it's shipped"]
              quote: "{{ var('quote_values') }}"
"""
    )
    assert parsed.errors == []
    node = parsed.evals[0]
    sqls = []
    for assertion in node.eval.cases[0].assertions:
        assert isinstance(assertion.kind, DataTest)
        sqls.append((assertion.name, assertion.kind.sql))
    assert sqls == [
        (
            "dbt_utils_equal_rowcount",
            "{{ dbt_utils.test_equal_rowcount(model=this, compare_model=ref('order_statuses')) }}",
        ),
        (
            "statuses",
            '{{ test_accepted_values(model=this, column_name="status", '
            'values=["placed","it\'s shipped"], quote=var(\'quote_values\')) }}',
        ),
    ]
    assert depends_on(node) == ["ref('order_statuses')"]


def test_instructions_are_kept_as_written() -> None:
    """The agents' `instructions` stay as written, and what they reference is every eval's."""
    parsed = parse(
        [
            (
                "models/evals.yml",
                """
agents:
  - name: analyst
    type: base
    ai_model: openai/gpt-5-mini
    instructions: |
      {{ doc('glossary') }}
      Revenue lives in {{ ref('fct_revenue') }}; use {{ my_macro() }} and {{ var('fiscal_year') }}.
evals:
  - name: simple
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - type: data_test
            test: dbt_utils.at_least_one
""",
            )
        ]
    )
    assert parsed.errors == []
    node = parsed.evals[0]
    instructions = node.eval.agents[0].instructions
    assert instructions is not None
    assert instructions.startswith(
        "{{ doc('glossary') }}\nRevenue lives in {{ ref('fct_revenue') }}"
    )
    assert depends_on(node) == ["ref('fct_revenue')"]


def test_bad_data_tests_are_reported() -> None:
    parsed = parse_with_agents(
        """
evals:
  - name: broken
    cases:
      - name: count
        question: How many orders are there?
        columns:
          - name: n
            assertions:
              - name: judged
                type: llm_judge
                model: openai/gpt-5-mini
                rubric: Counts orders.
              - type: data_test
                test: accepted_values
                arguments:
                  column_name: other
              - type: data_test
                test: "not null"
          - name: N
        assertions:
          - type: data_test
            sql: select 1
          - name: both
            type: data_test
            sql: select 1
            test: unique
          - name: neither
            type: data_test
          - name: sql_arguments
            type: data_test
            sql: select 1
            arguments:
              values: [a]
          - type: data_test
            test: unique
            arguments: [a]
          - type: data_test
            test: unique
            arguments:
              model: ref('orders')
"""
    )
    assert parsed.errors == [
        "Eval 'broken': case 'count' has more than one column named 'N'",
        "Eval 'broken': case 'count': an assertion needs a `name`; only a generic test's "
        "defaults to its own",
        "Eval 'broken': case 'count': assertion 'both' has both `sql` and `test`; give it one "
        "or the other",
        "Eval 'broken': case 'count': assertion 'neither' needs `sql`, a query whose rows are "
        "failures, or `test`, a generic data test such as unique",
        "Eval 'broken': case 'count': assertion 'sql_arguments' has `arguments`, which only a "
        "generic `test` takes",
        "Eval 'broken': case 'count': test 'unique' has `arguments` that aren't a mapping of "
        "names to values",
        "Eval 'broken': case 'count': test 'unique' has argument `model`; dbt passes `model`, "
        "the agent's rows, itself",
        "Eval 'broken': case 'count': column 'n': assertion 'judged' has `type: llm_judge`; a "
        "column's assertions are data tests, with `type: data_test`",
        "Eval 'broken': case 'count': column 'n': test 'accepted_values' has argument "
        "`column_name`; dbt passes `model` (the agent's rows) and `column_name` itself",
        "Eval 'broken': case 'count': column 'n': test 'not null' has `test: not null`; name a "
        "generic data test as name or package.name, such as unique or dbt_utils.at_least_one",
    ]
    assert parsed.evals == []


def test_evals_run_on_every_agent() -> None:
    parsed = parse_with_agents(
        f"""
evals:
  - name: simple
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: one_row
            type: data_test
            sql: {ONE_ROW}
"""
    )
    assert parsed.errors == []
    node = parsed.evals[0]
    assert [a.name for a in node.eval.agents] == ["analyst", "modeled"]
    assert node.eval.cases[0].trials == 1
    # Every trial must pass, when the eval doesn't say.
    assert node.eval.cases[0].min_pass_count == 1
    assert node.depends_on == ()


def test_evals_run_on_the_agents_their_config_names() -> None:
    """Only the named agents' instructions are the eval's dependencies."""
    parsed = parse(
        [
            (
                "models/agents.yml",
                """
agents:
  - name: analyst
    type: base
    ai_model: openai/gpt-5-mini
    instructions: Orders are in {{ ref('orders') }}.
  - name: modeled
    type: base
    ai_model: anthropic/claude-sonnet-5
  - name: careful
    type: base
    ai_model: openai/gpt-5-mini
""",
            ),
            (
                "models/evals.yml",
                f"""
evals:
  - name: picked
    config:
      agents: [modeled, careful, modeled]
    cases: &cases
      - name: count
        question: How many orders are there?
        assertions:
          - name: one_row
            type: data_test
            sql: {ONE_ROW}
  - name: unknown
    config:
      agents: [analyst, nobody]
    cases: *cases
  - name: none
    config:
      agents: []
    cases: *cases
""",
            ),
        ]
    )
    assert parsed.errors == [
        "Eval 'unknown' runs on agent 'nobody', which isn't an agent of its package; its "
        "agents are: analyst, careful, modeled",
        "Eval 'none' has `agents: []`; name the agents it runs on, or leave `agents` out to run "
        "it on every agent",
    ]
    (node,) = parsed.evals
    assert [a.name for a in node.eval.agents] == ["modeled", "careful"]
    # `analyst`'s instructions reference `orders`, but `picked` doesn't run on it.
    assert node.depends_on == ()


def test_min_pass_count_is_at_most_trials() -> None:
    parsed = parse_with_agents(
        f"""
evals:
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
            sql: {ONE_ROW}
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
  - name: zero
    config:
      min_pass_count: 0
    cases: []
"""
    )
    assert parsed.errors == [
        "Eval 'counted': case 'fewer_trials' has `min_pass_count: 2`, more than its 1 trial; it "
        "can't be larger than `trials`",
        "Eval 'counted': case 'too_many' has `min_pass_count: 4`, more than its 3 trials; it "
        "can't be larger than `trials`",
        # Python wording for serde's type error (D2).
        "config.min_pass_count: expected a whole number of at least 1, got 0",
    ]
    assert parsed.evals == []


def test_an_eval_needs_an_agent_to_run_on() -> None:
    parsed = parse(
        [
            (
                "models/evals.yml",
                """
evals:
  - name: orphan
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: judged
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: Counts orders.
""",
            )
        ]
    )
    assert parsed.errors == ["Eval 'orphan' has no agents to run on; define one under `agents:`"]
    assert parsed.evals == []


def test_bad_agents_are_reported_and_dropped() -> None:
    parsed = parse(
        [
            (
                "models/agents.yml",
                """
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
  - name: bad_timeout
    type: base
    ai_model: openai/gpt-5-mini
    timeout: soon
  - name: defaulted
    type: base
    ai_model: openai/gpt-5-mini
    default: true
  - name: elsewhere
    type: base
    ai_model: dbt/gpt-5.5
    api_base: https://example.com
""",
            )
        ]
    )
    fields = "name, type, ai_model, api_base, max_tokens, reasoning_effort, instructions, timeout"
    assert parsed.errors == [
        # Python wording for serde's type error (D2).
        "missing key `type`",
        "Agent 'http_agent' has `type: http`; the only agent type is base",
        f"Agent 'wrong_keys' has unknown field `command`; an agent takes {fields}",
        "Agent 'bad_model' has model 'gpt-5-mini'; name models as provider/model, e.g. "
        "openai/gpt-5-mini",
        # Python wording for serde's type error (D2).
        "reasoning_effort: expected one of none, minimal, low, medium, high, xhigh, max; got "
        "'extreme'",
        # Python wording for serde's type error (D2).
        "max_tokens: expected a whole number of at least 1, got 0",
        "Agent 'bad_timeout' has `timeout: soon`; give a duration like 90s, 10m or 1h",
        # An eval runs on all its agents, so no agent is the default.
        f"Agent 'defaulted' has unknown field `default`; an agent takes {fields}",
        # A properties file can't send the dbt platform login's token to another host.
        "Agent 'elsewhere' has `api_base`, but its model 'dbt/gpt-5.5' runs on your dbt "
        "platform account's AI gateway; remove `api_base`",
    ]


CASES = """
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: judged
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: Counts orders."""


def test_evals_run_on_the_agents_without_problems() -> None:
    """One whose package has no such agent is dropped, with only the agents' problems reported."""
    parsed = parse(
        [
            (
                "models/evals.yml",
                f"""
agents:
  - name: broken
    type: base
    ai_model: gpt-5-mini
  - name: fine
    type: base
    ai_model: openai/gpt-5-mini
evals:
  - name: counts{CASES}
""",
            )
        ]
    )
    assert parsed.errors == [
        "Agent 'broken' has model 'gpt-5-mini'; name models as provider/model, e.g. "
        "openai/gpt-5-mini"
    ]
    assert [a.name for a in parsed.evals[0].eval.agents] == ["fine"]

    parsed = parse(
        [
            (
                "models/evals.yml",
                f"""
agents:
  - name: broken
    type: base
    ai_model: gpt-5-mini
evals:
  - name: counts{CASES}
""",
            )
        ]
    )
    assert len(parsed.errors) == 1, parsed.errors
    assert parsed.evals == []


def test_bad_cases_and_assertions_are_reported() -> None:
    parsed = parse_with_agents(
        """
evals:
  - name: no_cases
  - name: no_runs
    config:
      trials: 0
    cases: []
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
          - name: bare_number
            type: classifier
            given:
              instructions: Which basis?
              classes:
                net: Net.
            expect: net
            succeed_if: 0.8
            model: jev-latest
          - name: other_provider
            type: classifier
            given:
              instructions: Which basis?
              classes:
                net: Net.
                gross: Gross.
            expect: net
            model: anthropic/claude-sonnet-5
          - name: on_parallel
            type: classifier
            given:
              instructions: Which basis?
              classes:
                net: Net.
                gross: Gross.
            expect: net
            model: parallel/fast
          - name: no_mode
            type: classifier
            given:
              instructions: Which basis?
              classes:
                net: Net.
                gross: Gross.
            expect: net
            model: parallel/
          - name: judge
            type: llm_judge
            model: gpt-5-mini
            rubric: Anything.
          - name: no_rubric
            type: llm_judge
            model: openai/gpt-5-mini
      - name: no_assertions
        question: Anything?
      - name: no_question
        question: "  "
        assertions:
          - name: ok
            type: data_test
            sql: select 1 from {{ this }} where false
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
"""
    )
    needs_type = "needs a `type`: one of data_test, classifier, llm_judge"
    classifier_models = (
        "a classifier runs on a TypeSafe Jev model, such as jev-latest, on OpenAI's Decisions "
        "API, such as openai/gpt-6-luna, or on Parallel's, such as parallel/fast"
    )
    compare = (
        "compare the expected classes' probability to a number between 0 and 1 with >, >=, < or "
        '<=, such as ">0.8"'
    )
    case = "Eval 'broken': case 'bad_assertions'"
    assert parsed.errors == [
        "Eval 'no_cases' has no cases; give it at least one",
        # Python wording for serde's type error (D2).
        "config.trials: expected a whole number of at least 1, got 0",
        f"{case}: assertion 'no_type' {needs_type}",
        f"{case}: assertion 'old_sql' {needs_type}",
        f"{case}: assertion 'unknown' {needs_type}",
        f"{case}: assertion 'classes' expects 'gross', which isn't one of its `classes`: net",
        f"{case}: assertion 'classes' has `succeed_if: \">1.5\"`; {compare}",
        f"{case}: assertion 'bare_number' has `succeed_if: 0.8`; {compare}",
        f"{case}: assertion 'other_provider' has model 'anthropic/claude-sonnet-5'; "
        f"{classifier_models}",
        f"{case}: assertion 'no_mode' has model 'parallel/'; {classifier_models}",
        f"{case}: assertion 'judge' has model 'gpt-5-mini'; name models as provider/model, e.g. "
        "openai/gpt-5-mini",
        # Python wording for serde's type error (D2).
        "missing key `rubric`",
        "Eval 'broken': case 'no_assertions' has no assertions; give it at least one",
        "Eval 'broken': case 'no_question' has an empty `question`; give it the question agents "
        "answer",
        "Eval 'broken': case 'twice' has more than one assertion named 'ok'",
        "Eval 'broken' has more than one case named 'again'",
    ]
    assert parsed.evals == []


def test_agents_and_evals_may_be_in_any_file() -> None:
    parsed = parse([("models/finance/revenue.yml", REVENUE), ("models/agents.yml", AGENTS)])
    assert parsed.errors == []
    assert len(parsed.evals) == 1


def test_data_tests_depend_on_what_they_reference() -> None:
    """Found in every branch, as written (a version included), once each; `sql` stays as is."""
    parsed = parse_with_agents(
        """
evals:
  - name: refs
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: matches_orders
            type: data_test
            sql: |
              select 1 from {{ this }}
              where n <> (select count(*) from {{ ref('orders') }})
              {% if target.name == 'prod' %}
              union all select 1 from {{ source('raw', 'payments') }}
              {% else %}
              union all select 1 from {{ ref('finance', 'fct_sales') }}
              {% endif %}
              union all select 1 from {{ ref('orders', v=2) }}
              union all select 1 from {{ ref('payments') | lower }} cross join {{ ref('customers') }}
"""
    )
    assert parsed.errors == []
    assert depends_on(parsed.evals[0]) == [
        "ref('orders')",
        "source('raw', 'payments')",
        "ref('finance', 'fct_sales')",
        "ref('orders', v=2)",
        "ref('payments')",
        "ref('customers')",
    ]
    data_test = parsed.evals[0].eval.cases[0].assertions[0].kind
    assert isinstance(data_test, DataTest)
    assert "{{ ref('orders') }}" in data_test.sql


def test_data_tests_must_be_valid_jinja() -> None:
    parsed = parse_with_agents(
        """
evals:
  - name: broken_sql
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: unclosed
            type: data_test
            sql: select 1 from {{ this
"""
    )
    assert len(parsed.errors) == 1, parsed.errors
    # Only up to "valid Jinja": jinja2's error text differs from minijinja's.
    assert parsed.errors[0].startswith(
        "Eval 'broken_sql': case 'count': assertion 'unclosed' has `sql` that isn't valid Jinja"
    )
    assert parsed.evals == []


def test_rubrics_must_be_valid_jinja() -> None:
    parsed = parse_with_agents(
        """
evals:
  - name: broken_rubric
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: unclosed
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: Uses {{ ref('orders')
"""
    )
    assert len(parsed.errors) == 1, parsed.errors
    assert parsed.errors[0].startswith(
        "Eval 'broken_rubric': case 'count': assertion 'unclosed' has `rubric` that isn't valid Jinja"
    )


def test_grader_refs_is_not_a_key() -> None:
    """Context for a grader comes from its `rubric`: the old key is only reported as unused."""
    parsed = parse_with_agents(
        """
evals:
  - name: old_keys
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: judged
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: Counts orders.
            grader_refs: [ref('orders')]
"""
    )
    assert parsed.errors == [
        'Ignored unexpected key `"grader_refs"`. YAML path: `cases[0].assertions[0].grader_refs`.'
    ]
    assert len(parsed.evals) == 1
    judge = parsed.evals[0].eval.cases[0].assertions[0].kind
    assert isinstance(judge, LlmJudge)
    assert judge.rubric == "Counts orders."
    assert parsed.evals[0].depends_on == ()


def test_a_disabled_cases_problems_are_warnings() -> None:
    """A disabled case is checked, but it never runs, so the eval keeps its enabled cases."""
    parsed = parse_with_agents(
        """
evals:
  - name: partly_disabled
    cases:
      - name: broken
        question: q
        config:
          enabled: false
        assertions:
          - name: a
            type: nope
      - name: fine
        question: q
        assertions:
          - name: a
            type: data_test
            sql: select 1 where false
"""
    )
    assert parsed.errors == []
    assert parsed.warnings == [
        "Eval 'partly_disabled': case 'broken': assertion 'a' needs a `type`: one of data_test, "
        "classifier, llm_judge"
    ]
    assert [case.name for case in parsed.evals[0].eval.cases] == ["fine"]


# ---------------------------------------------------------------------------------------------
# What v2's framework does: collecting, ordering, unknown keys


def test_duplicate_names_across_files_drop_every_entry() -> None:
    parsed = parse(
        [
            ("models/agents.yml", AGENTS),
            ("models/a.yml", REVENUE),
            ("models/b.yml", REVENUE),
        ],
        collect=True,
    )
    assert parsed.errors == [
        "There is more than one entry named 'revenue' under `evals:` in package 'evals': "
        "models/a.yml, models/b.yml"
    ]
    # Located at the first file, with no line.
    location = parsed.diagnostics[0].location
    assert (location.path, location.line, location.column) == ("models/a.yml", None, None)
    assert parsed.evals == []


def test_a_name_with_a_space_is_rejected_as_v2_does() -> None:
    parsed = parse(
        [
            ("models/agents.yml", AGENTS),
            ("models/a.yml", REVENUE.replace("name: revenue", "name: net revenue", 1)),
        ],
        collect=True,
    )
    assert parsed.errors == ["Resource name 'net revenue' contains forbidden characters"]
    assert parsed.evals == []


def test_entries_are_ordered_by_name() -> None:
    """Visible in `Eval.agents` when `config.agents` is left out."""
    parsed = parse(
        [
            (
                "models/z.yml",
                """
agents:
  - {name: zeta, type: base, ai_model: openai/z}
""",
            ),
            (
                "models/a.yml",
                f"""
agents:
  - {{name: beta, type: base, ai_model: openai/b}}
  - {{name: alpha, type: base, ai_model: openai/a}}
evals:
  - name: e
    cases:
      - name: c
        question: q
        assertions:
          - name: one_row
            type: data_test
            sql: {ONE_ROW}
""",
            ),
        ],
        collect=True,
    )
    assert parsed.errors == []
    assert [a.name for a in parsed.evals[0].eval.agents] == ["alpha", "beta", "zeta"]


def test_entries_without_a_name_and_keys_that_are_not_lists() -> None:
    parsed = parse(
        [
            (
                "models/a.yml",
                """
agents:
  - {type: base, ai_model: openai/a}
  - just a string
  -
evals: not a list
""",
            )
        ],
        collect=True,
    )
    assert parsed.errors == [
        "An entry under `agents:` isn't a mapping with a string `name`",
        "An entry under `agents:` isn't a mapping with a string `name`",
        "`evals:` in models/a.yml isn't a list of entries",
    ]
    # Entries are located in their file: the first has a line, the null entry is skipped.
    assert [d.location.line for d in parsed.diagnostics] == [3, 4, 6]


def test_unknown_keys_at_each_level_are_errors_with_their_yaml_path() -> None:
    parsed = parse_with_agents(
        """
evals:
  - name: typos
    descripton: x
    config:
      trails: 3
    cases:
      - name: c
        question: q
        quesion: x
        config:
          enabld: true
        columns:
          - name: n
            descriptin: x
            assertions:
              - type: data_test
                test: unique
                argumnets: {}
        assertions:
          - name: cls
            type: classifier
            given:
              instructions: i
              clases: {}
              classes: {a: A}
            expect: a
            model: jev-latest
            expct: a
          - name: judged
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: r
            rubrik: r
"""
    )
    unexpected = 'Ignored unexpected key `"{}"`. YAML path: `{}`.'
    assert parsed.errors == [
        unexpected.format("descripton", "descripton"),
        unexpected.format("trails", "config.trails"),
        unexpected.format("quesion", "cases[0].quesion"),
        unexpected.format("enabld", "cases[0].config.enabld"),
        unexpected.format("descriptin", "cases[0].columns[0].descriptin"),
        unexpected.format("expct", "cases[0].assertions[0].expct"),
        unexpected.format("clases", "cases[0].assertions[0].given.clases"),
        unexpected.format("rubrik", "cases[0].assertions[1].rubrik"),
        # Assertions are read after the case, its own first, then its columns'.
        unexpected.format("argumnets", "cases[0].columns[0].assertions[0].argumnets"),
    ]
    # As in v2, the entry still reads: only the other checks drop it.
    assert len(parsed.evals) == 1


@pytest.mark.parametrize(
    ("config", "message"),
    [
        # `bool` is never a number, though Python's `True` is an `int`.
        ("trials: true", "config.trials: expected a whole number of at least 1, got true"),
        # A float isn't a whole number, as in serde.
        ("trials: 3.0", "config.trials: expected a whole number of at least 1, got 3.0"),
        ("trials: 0", "config.trials: expected a whole number of at least 1, got 0"),
        ("trials: three", "config.trials: expected a whole number of at least 1, got 'three'"),
        ("tags: finance", "config.tags: expected a list of strings, got a string"),
        ("tags: [1]", "config.tags[0]: expected a string, got a number"),
        ("enabled: maybe", "config.enabled: expected true or false, got 'maybe'"),
        ("meta: [a]", "config.meta: expected a mapping, got a list"),
        ("group: 5", "config.group: expected a string, got a number"),
    ],
)
def test_type_errors_are_worded_for_python(config: str, message: str) -> None:
    parsed = parse_with_agents(
        f"""
evals:
  - name: typed
    config:
      {config}
    cases:
      - name: c
        question: q
        assertions:
          - name: one_row
            type: data_test
            sql: select 1
"""
    )
    assert parsed.errors == [message]
    assert parsed.evals == []


def test_a_number_is_not_a_string() -> None:
    parsed = parse_with_agents(
        """
evals:
  - name: typed
    cases:
      - name: c
        question: 42
        assertions:
          - name: one_row
            type: data_test
            sql: select 1
"""
    )
    assert parsed.errors == ["cases[0].question: expected a string, got a number"]


def test_yaml_1_1_booleans_arrive_as_booleans() -> None:
    """A known difference from v2's YAML 1.2 loader: `yes` is true, as dbt v1's loader reads it."""
    parsed = parse_with_agents(
        """
evals:
  - name: yes_please
    config:
      enabled: no
    cases:
      - name: c
        question: q
        assertions:
          - name: one_row
            type: data_test
            sql: select 1
"""
    )
    assert parsed.errors == []
    assert not parsed.evals[0].enabled


def test_an_optional_field_that_renders_to_null_is_left_out(render_project: Any) -> None:
    # v2 renders before it deserializes, so a template that renders to null is null.
    agent = """
agents:
  - name: templated
    type: base
    ai_model: "{{ var('model', 'openai/gpt-5-mini') }}"
    api_base: "{{ var('api_base', none) }}"
    max_tokens: "{{ var('max_tokens', none) }}"
    reasoning_effort: "{{ none }}"
    timeout: "{{ none }}"
"""
    assert parse([("models/agents.yml", agent)], renderer=Renderer(*render_project)).errors == []
    # A required one is still missing.
    required = agent.replace("'openai/gpt-5-mini'", "none")
    parsed = parse([("models/agents.yml", required)], renderer=Renderer(*render_project))
    assert parsed.errors == ["ai_model: expected a string, got null"]


def test_an_agent_whose_name_renders_differently_runs_without_its_references(
    render_project: Any,
) -> None:
    # v2 keys an agent by its entry's name, as written, but names it as rendered, so the eval
    # finds no references for it rather than failing.
    files = [
        (
            "models/agents.yml",
            """agents:
  - name: "{{ var('agent_name', 'analyst') }}"
    type: base
    ai_model: openai/gpt-5-mini
    instructions: Revenue lives in {{ ref('fct_revenue') }}.
""",
        ),
        (
            "models/evals.yml",
            """evals:
  - name: revenue
    cases:
      - name: c
        question: q
        assertions:
          - name: one_row
            type: data_test
            sql: select 1
""",
        ),
    ]
    parsed = parse(files, renderer=Renderer(*render_project))
    assert parsed.errors == []
    [node] = parsed.evals
    assert [agent.name for agent in node.eval.agents] == ["analyst"]
    assert depends_on(node) == []


def test_a_key_that_is_not_a_string_drops_the_agent() -> None:
    # v2's serde reads every key as a field name, so it rejects these.
    parsed = parse(
        [
            (
                "models/agents.yml",
                """agents:
  - name: a
    type: base
    ai_model: openai/gpt-5-mini
    123: ignored
    true: ignored
""",
            )
        ]
    )
    fields = "name, type, ai_model, api_base, max_tokens, reasoning_effort, instructions, timeout"
    assert parsed.errors == [
        f"Agent 'a' has a key that isn't a string, 123; an agent takes {fields}",
        f"Agent 'a' has a key that isn't a string, true; an agent takes {fields}",
    ]
    # Located at each key.
    assert [(d.location.line, d.location.column) for d in parsed.diagnostics] == [(5, 5), (6, 5)]


# ---------------------------------------------------------------------------------------------
# Positions


def location_of(parsed: Result, fragment: str) -> tuple[int | None, int | None] | None:
    for diagnostic in parsed.diagnostics:
        if fragment in diagnostic.message:
            return diagnostic.location.line, diagnostic.location.column
    return None


def test_diagnostics_have_the_line_and_column_v2_reports() -> None:
    parsed = parse(
        [
            (
                "models/agents.yml",
                """version: 2

agents:
  - name: http
    type: http
    ai_model: openai/gpt-5-mini
  - name: timed
    type: base
    ai_model: openai/gpt-5-mini
    timeout: soon
  - name: ok
    type: base
    ai_model: openai/gpt-5-mini
""",
            ),
            (
                "models/evals.yml",
                """version: 2

evals:
  - name: located
    config:
      agents: [ok, nobody]
      trails: 3
    cases:
      - name: count
        question: q
        assertions:
          - name: no_type
            sql: select 1
""",
            ),
        ]
    )
    # The value of a bad `type`; of a bad `timeout`; an agent's name in `config.agents`; the key
    # of an unknown one; and the whole assertion.
    assert location_of(parsed, "has `type: http`") == (5, 11)
    assert location_of(parsed, "has `timeout: soon`") == (10, 14)
    assert location_of(parsed, "runs on agent 'nobody'") == (6, 20)
    assert location_of(parsed, '`"trails"`') == (7, 7)
    assert location_of(parsed, "assertion 'no_type'") == (12, 13)
    path = {d.location.path for d in parsed.diagnostics}
    assert path == {"models/agents.yml", "models/evals.yml"}


def test_an_entry_error_is_at_the_entry_and_a_case_error_at_its_name() -> None:
    parsed = parse(
        [
            (
                "models/e.yml",
                """evals:
  - name: empty
    cases: []
  - name: bare
    cases:
      - name: nothing
        question: q
""",
            ),
            ("models/agents.yml", AGENTS),
        ]
    )
    assert location_of(parsed, "'empty' has no cases") == (2, 5)
    assert location_of(parsed, "case 'nothing' has no assertions") == (6, 15)


def test_positions_fall_back_to_the_file_when_it_cannot_be_read() -> None:
    parsed = parse(
        [("models/agents.yml", AGENTS), ("models/e.yml", "evals:\n  - name: e\n")], texts=False
    )
    assert parsed.errors == ["Eval 'e' has no cases; give it at least one"]
    location = parsed.diagnostics[0].location
    assert (location.path, location.line, location.column) == ("models/e.yml", None, None)


def test_an_anchored_entry_is_located_where_it_was_written() -> None:
    """Aliases reuse a node, so positions under one are its anchor's; they never fail parsing."""
    parsed = parse(
        [
            ("models/agents.yml", AGENTS),
            (
                "models/e.yml",
                """evals:
  - name: one
    cases: &cases
      - name: c
        question: q
        assertions:
          - name: a
            type: nope
  - name: two
    cases: *cases
""",
            ),
        ]
    )
    assert len(parsed.errors) == 2
    assert [d.location.line for d in parsed.diagnostics] == [7, 7]


def test_an_agents_problems_are_located_at_what_is_wrong() -> None:
    parsed = parse(
        [
            (
                "models/agents.yml",
                """agents:
  - name: wrong_keys
    type: base
    ai_model: openai/gpt-5-mini
    command: x
  - name: bad_model
    type: base
    ai_model: gpt-5-mini
  - name: bad_tokens
    type: base
    ai_model: openai/gpt-5-mini
    max_tokens: 0
""",
            )
        ]
    )
    # The key of an unknown field; the entry; the value of a bad field.
    assert location_of(parsed, "unknown field `command`") == (5, 5)
    assert location_of(parsed, "has model 'gpt-5-mini'") == (6, 5)
    assert location_of(parsed, "max_tokens:") == (12, 17)


@pytest.mark.parametrize(
    ("field", "message"),
    [
        ("max_tokens: true", "max_tokens: expected a whole number of at least 1, got true"),
        ("max_tokens: 1.5", "max_tokens: expected a whole number of at least 1, got 1.5"),
        ("max_tokens: .nan", "max_tokens: expected a whole number of at least 1, got NaN"),
        ("max_tokens: -.inf", "max_tokens: expected a whole number of at least 1, got -inf"),
        ("ai_model: 5", "ai_model: expected a string, got a number"),
        ("timeout: 5", "timeout: expected a string, got a number"),
    ],
)
def test_agent_type_errors_are_worded_for_python(field: str, message: str) -> None:
    key = field.split(":", maxsplit=1)[0]
    model = "" if key == "ai_model" else "    ai_model: openai/gpt-5-mini\n"
    parsed = parse(
        [("models/agents.yml", f"agents:\n  - name: a\n    type: base\n{model}    {field}\n")]
    )
    assert parsed.errors == [message]
