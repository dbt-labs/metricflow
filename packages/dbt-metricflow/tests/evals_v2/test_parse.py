"""
Reading agents and evals from properties files: dbt v2's `crates/dbt-eval/src/parse/tests.rs`, with
the same inputs and the same messages, except type errors, which are worded for Python (D2).

Packages here are unrendered: entries are read as written. Rendering is covered by `test_render.py`
and `test_parse_dbt.py`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pytest

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
import yaml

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
