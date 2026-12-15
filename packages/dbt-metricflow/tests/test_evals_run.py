"""`dbtsl eval`: dbt Wizard answers each case as each agent, and its answers are graded.

Wizard is a fake, dbt v2's (dbt v2's `fake_wizard.rs`): it answers by the question, with a
fixed query, and reports one tool call and its token usage. Judges are fakes too, which pass.
"""

from __future__ import annotations

import json
import re
import sys
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from tests.utils import copy_project, invoke, stand_in

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
from dbt.adapters.duckdb.connections import DuckDBConnectionManager

from dbt_metricflow_sql import cli
from dbt_metricflow_sql.evals import acp, data_tests, models, wizard
from dbt_metricflow_sql.evals.run import Reporter

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the fake Wizard is a shell script")

# dbt v2's fake `dbt-wizard acp`. It appends each `session/new` request to `sessions` in its home,
# and fails to start a session, as Wizard does for a model it can't use, when the request contains
# a line of `fail_on` in its home. It answers a question with columns only when the prompt names
# them, and starts no session for instructions that still hold Jinja. When `duckdb_check` is in
# its home, it says the warehouse is locked when it can't open the project's DuckDB file, as
# Wizard's own tools couldn't; it answers a question asked "slowly" after a second.
FAKE_WIZARD = r"""#!/bin/sh
sessions=0
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/^{[^{]*"id":\([0-9]*\).*/\1/p')
  session=$(printf '%s\n' "$line" | sed -n 's/.*"sessionId":"\([^"]*\)".*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":'$id',"result":{"protocolVersion":1,"agentInfo":{"version":"0.1.1-beta.174"},"_meta":{"dbt.wizard/ext":1}}}' ;;
    *'"method":"session/new"'*'{{'*)
      echo '{"jsonrpc":"2.0","id":'$id',"error":{"code":-32602,"message":"the instructions hold unrendered Jinja"}}' ;;
    *'"method":"session/new"'*)
      printf '%s\n' "$line" >> "$DBT_WIZARD_HOME/sessions"
      if [ -f "$DBT_WIZARD_HOME/fail_on" ] && printf '%s\n' "$line" | grep -qF -f "$DBT_WIZARD_HOME/fail_on"; then
        echo '{"jsonrpc":"2.0","id":'$id',"error":{"code":-32603,"message":"error creating thread: the model is unavailable"}}'
      else
        sessions=$((sessions + 1))
        echo '{"jsonrpc":"2.0","id":'$id',"result":{"sessionId":"fake'$sessions'"}}'
      fi ;;
    *'"method":"session/prompt"'*)
      case "$line" in
        *"How many orders"*) answer='{"answer":"3 orders","sql":"select count(*) as n from main.orders;"}' ;;
        *"largest order"*) answer='{"answer":"75","sql":"select min(amount) as amount from main.orders"}' ;;
        *"Which orders"*"- order_id"*) answer='{"answer":"1, 2 and 3","sql":"select id from main.orders"}' ;;
        *) answer='{"answer":"I do not know","sql":null}' ;;
      esac
      case "$line" in *slowly*) sleep 1 ;; esac
      if [ -f "$DBT_WIZARD_HOME/duckdb_check" ] && ! "$(cat "$DBT_WIZARD_HOME/duckdb_check")" -c "import duckdb; duckdb.connect('eval_nodes.duckdb')" 2>/dev/null; then
        answer='{"answer":"the warehouse is locked","sql":null}'
      fi
      escaped=$(printf '%s' "$answer" | sed 's/\\/\\\\/g; s/"/\\"/g')
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"'$session'","update":{"sessionUpdate":"tool_call_update"},"_meta":{"dbt.wizard/event":{"type":"itemCompleted","params":{"item":{"type":"nativeToolCall","tool":"dbt_warehouse","arguments":{},"result":"","success":true}}}}}}'
      echo '{"jsonrpc":"2.0","method":"_dbt/event","params":{"type":"threadTokenUsageUpdated","params":{"threadId":"'$session'","tokenUsage":{"total":{"inputTokens":10,"outputTokens":5}}}}}'
      echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\",\"_meta\":{\"dbt.wizard/turnStart\":{\"status\":\"completed\",\"items\":[{\"type\":\"agentMessage\",\"text\":\"$escaped\"}]}}}}" ;;
  esac
done
"""
VERDICT = json.dumps({"verdict": "pass", "rationale": "Counts every order."})
CONNECT = models.connect


@dataclass
class FakeWizard:
    home: Path

    def models_run(self) -> list[str]:
        """The AI model of each session Wizard was asked to start, in order."""
        path = self.home / "sessions"
        lines = path.read_text().splitlines() if path.exists() else []
        return [json.loads(line)["params"]["_meta"][wizard.THREAD_START]["model"] for line in lines]


@pytest.fixture
def fake_wizard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeWizard:
    binary = tmp_path / "wizard" / "dbt-wizard"
    binary.parent.mkdir()
    binary.write_text(FAKE_WIZARD)
    binary.chmod(0o755)
    home = tmp_path / "wizard" / "home"
    home.mkdir()
    monkeypatch.setenv("DBT_WIZARD_HOME", str(home))
    monkeypatch.setattr(wizard.Wizard, "locate", classmethod(lambda _: wizard.Wizard(binary)))
    return FakeWizard(home)


@dataclass
class FakeJudges:
    """Stands in for `models.connect`, keeping what each judge was asked."""

    judged: list[str] = field(default_factory=list)
    connected: list[str] = field(default_factory=list)

    def connect(self, name: str) -> Any:
        self.connected.append(name)
        judged = self.judged

        class _Model:
            def ask(self, system: str, text: str, schema_name: str, schema: Any) -> str:  # noqa: PLR6301
                judged.append(text)
                return VERDICT

        return _Model()


@pytest.fixture
def judges(monkeypatch: pytest.MonkeyPatch) -> FakeJudges:
    judges = FakeJudges()
    monkeypatch.setattr(models, "connect", judges.connect)
    return judges


@pytest.fixture
def project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fake_wizard: FakeWizard, judges: FakeJudges
) -> Path:
    """`eval_nodes`, built, as an eval's agents query its models."""
    project = copy_project("eval_nodes", tmp_path, monkeypatch)
    assert invoke(project, "build").success
    # As `dbtsl eval` starts, in a process of its own: dbt-duckdb keeps the file open, and locked,
    # in the process that opened it.
    if DuckDBConnectionManager._ENV is not None:  # noqa: SLF001
        DuckDBConnectionManager._ENV.close()  # noqa: SLF001
    DuckDBConnectionManager.close_all_connections()
    return project


def run_eval(project: Path, *args: str) -> int:
    return cli.main(["eval", *args, "--project-dir", str(project), "--profiles-dir", str(project)])


def trials(project: Path) -> list[dict[str, Any]]:
    lines = (project / "target" / "eval_trials.jsonl").read_text().splitlines()
    return [json.loads(line) for line in lines]


def test_evals_grade_answers_with_data_tests(
    project: Path, fake_wizard: FakeWizard, capsys: pytest.CaptureFixture[str]
) -> None:
    """
    `order_counts` has only data tests: SQL of their own, using `ref()`, `var()` and a project
    macro, and generic tests on its rows and columns, dbt's and the project's, one with a
    `fail_calc`. One case is answered right, one wrong, and one without the column it declares,
    on both agents. Each trial is a row of `target/eval_trials.jsonl`, and the tables that held
    the agents' rows are dropped once they're graded.
    """
    assert run_eval(project, "--select", "order_counts") == 1
    out = capsys.readouterr().out
    assert (
        "'order_counts' failed: 4 of 6 case results didn't pass:"
        " order_counts.largest_order.analyst passed 0 of 1 trials, needs 1 (assertion 'is_250':"
        " returned 1 row); order_counts.largest_order.modeled passed 0 of 1 trials, needs 1"
        " (assertion 'is_250': returned 1 row); order_counts.order_ids.analyst passed 0 of 1"
        " trials, needs 1 (assertion 'unique_order_id': the agent's rows have no column"
        " 'order_id'; they have id); order_counts.order_ids.modeled passed 0 of 1 trials, needs 1"
        " (assertion 'unique_order_id': the agent's rows have no column 'order_id'; they have id)"
    ) in out
    shown = out.split(
        "order_counts.largest_order.analyst, trial 1 of 1, assertion 'is_250' returned:"
    )
    assert len(shown) == 2, out
    assert re.match(r"\s*amount\s*\n-+\n\s*75\s*\n", shown[1]), out

    rows = trials(project)
    assert sorted((row["case_name"], row["agent_name"], row["status"]) for row in rows) == [
        ("count_orders", "analyst", "pass"),
        ("count_orders", "modeled", "pass"),
        ("largest_order", "analyst", "fail"),
        ("largest_order", "modeled", "fail"),
        ("order_ids", "analyst", "fail"),
        ("order_ids", "modeled", "fail"),
    ]
    counted = next(row for row in rows if row["case_name"] == "count_orders")
    assert counted["eval_unique_id"] == "eval.eval_nodes.order_counts"
    assert counted["sql"] == "select count(*) as n from main.orders;"
    assert counted["result_row_count"] == 1
    assert json.loads(counted["result_sample"]) == [{"n": 3}]
    assert [
        (a["name"], a["status"], a["test"], a["column_name"]) for a in counted["assertions"]
    ] == [
        ("matches_orders", "pass", None, None),
        ("one_row", "pass", None, None),
        ("expected_count", "pass", None, None),
        ("has_rows", "pass", "has_rows", None),
        ("not_null_n", "pass", "not_null", "n"),
        ("eval_nodes_positive_n", "pass", "eval_nodes.positive", "n"),
        ("at_least_n", "pass", "at_least", "n"),
    ]
    assert "<> 3" in counted["assertions"][2]["rendered_sql"]
    assert [call["name"] for call in counted["tool_calls"]] == ["dbt_warehouse"]
    assert (counted["input_tokens"], counted["output_tokens"]) == (10, 5)
    assert re.fullmatch(r"fake\d+", counted["wizard_thread_id"])

    # Each agent's session, on its own model, started with its rendered instructions.
    assert sorted(set(fake_wizard.models_run())) == [
        "anthropic/claude-sonnet-5",
        "openai/gpt-5-mini",
    ]
    sessions = [
        json.loads(line) for line in (fake_wizard.home / "sessions").read_text().splitlines()
    ]
    modeled = next(
        start
        for session in sessions
        if (start := session["params"]["_meta"][wizard.THREAD_START])["model"].startswith(
            "anthropic"
        )
    )
    assert 'Every order is in "eval_nodes"."main"."orders".' in modeled["developerInstructions"]
    assert {session["params"]["cwd"] for session in sessions} == {str(project.absolute())}

    left = invoke(
        project,
        "show",
        "--inline",
        "select count(*) as n from information_schema.tables where table_name like 'dbt_eval_%'",
    )
    assert left.success
    assert left.result.results[0].agate_table.rows[0][0] == 0


def test_judges_see_the_trial_and_the_rendered_rubric(
    project: Path, judges: FakeJudges, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    A judge's rubric renders as a model's SQL does before the judge sees it: `ref()` is the
    relation, and `var()`, project macros, `doc()` and `env_var()` resolve. The judge sees the
    question, what the agent did, its answer, SQL and rows.
    """
    monkeypatch.delenv("DBT_EVAL_RUBRIC_MODE", raising=False)
    assert run_eval(project, "--select", "rubric_context", "--agents", "analyst") == 0
    (prompt,) = judges.judged
    for rendered in (
        '"eval_nodes"."main"."orders"',
        "3 orders, none larger than 250.",
        "Count every order once, whatever its amount.",
        "Mode: strict.",
        '"tool": "dbt_warehouse"',
        '"rows": [\n      {\n        "n": 3',
    ):
        assert rendered in prompt, f"{rendered} not in {prompt}"
    assert "{{" not in prompt
    (row,) = trials(project)
    assert row["assertions"][0]["rendered_rubric"].startswith('Counts the rows of "eval_nodes"')


CLASSIFIED = """
version: 2
evals:
  - name: classified
    config:
      agents: [analyst]
    cases:
      - name: count
        question: How many orders are there?
        assertions:
          - name: answers
            type: classifier
            given:
              instructions: Does it count every order?
              classes:
                "true": It counts every order.
                "false": It doesn't.
            expect: "true"
            model: jev-latest
          - name: judged
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: Counts every order.
          - name: basis
            type: classifier
            given:
              instructions: Which basis does it count on?
              classes:
                net: Net of returns.
                gross: Before returns.
            expect: gross
            succeed_if: ">0.5"
            model: jev-latest
"""


def test_classifiers_grade_each_trial_in_one_request(
    project: Path,
    fake_wizard: FakeWizard,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """
    TypeSafe Jev grades a trial's classifiers together, on what the agent asked, did and
    returned; without its key, the command stops before any agent runs.
    """
    (project / "models" / "classified.yml").write_text(CLASSIFIED)
    monkeypatch.delenv("TYPESAFE_API_KEY", raising=False)
    assert run_eval(project, "--select", "classified") == 1
    assert (
        "Eval 'classified': case 'count': assertion 'answers': classifier assertions need"
        " TYPESAFE_API_KEY to be set in the environment"
    ) in capsys.readouterr().err
    assert fake_wizard.models_run() == []

    monkeypatch.setenv("TYPESAFE_API_KEY", "key")
    reply = {
        "model": "jev-1.13.0",
        "answers": {
            "answers": {"type": "noul", "noul": 0.95},
            "basis": {"type": "choice", "probabilities": {"net": 0.7, "gross": 0.3}},
        },
    }
    with stand_in([reply]) as (url, requests):
        monkeypatch.setenv("TYPESAFE_API_BASE", url)
        assert run_eval(project, "--select", "classified") == 1
    (request,) = requests
    assert sorted(request["body"]["questions"]) == ["answers", "basis"]
    state = request["body"]["state"]
    assert state["sql"] == "select count(*) as n from main.orders;"
    assert state["result"]["rows"] == [{"n": 3}]
    assert state["trajectory"][0]["tool"] == "dbt_warehouse"
    (row,) = trials(project)
    assert [(a["name"], a["type"], a["status"], a["message"]) for a in row["assertions"]] == [
        ("answers", "classifier", "pass", "expected true: p=0.95 >= 0.8"),
        ("judged", "llm_judge", "pass", "Counts every order."),
        ("basis", "classifier", "fail", "expected gross: p=0.30, not > 0.5 (top: net 0.70)"),
    ]


def test_agents_picks_the_agents_that_run(
    project: Path, fake_wizard: FakeWizard, capsys: pytest.CaptureFixture[str]
) -> None:
    """
    `--agents` runs only the agents it names, as a list or with commas. An agent no selected eval
    runs on stops the command before any agent runs, as `analyst_only` runs only on `analyst`, and
    so does a selected eval that runs on none of them.
    """
    assert run_eval(project, "--select", "order_counts", "--agents", "analyst") == 1
    assert {row["agent_name"] for row in trials(project)} == {"analyst"}
    assert run_eval(project, "--select", "order_counts", "--agents", " analyst, modeled ") == 1
    assert {row["agent_name"] for row in trials(project)} == {"analyst", "modeled"}
    capsys.readouterr()
    assert run_eval(project, "--select", "order_counts", "--agents", " , ") == 1
    assert (
        "`--agents` names no agents; name one or more of: analyst, modeled"
        in capsys.readouterr().err
    )

    asked = len(fake_wizard.models_run())
    assert run_eval(project, "--select", "analyst_only", "--agents", "modeled") == 1
    assert (
        "`--agents` names 'modeled', which no selected eval runs on; the agents are: analyst"
        in capsys.readouterr().err
    )
    assert len(fake_wizard.models_run()) == asked

    # Every selected eval runs on one of them, as `analyst_only` doesn't on `modeled`.
    assert run_eval(project, "--agents", "modeled") == 1
    assert (
        "Eval 'analyst_only' runs on none of the agents `--agents` names; its agents are: analyst"
        in capsys.readouterr().err
    )
    assert len(fake_wizard.models_run()) == asked


def test_selecting_by_tag_runs_each_trial(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """`revenue` is tagged `finance`, and has 3 trials of its one case on each agent."""
    assert run_eval(project, "--select", "tag:finance") == 1
    rows = trials(project)
    assert sorted((row["agent_name"], row["trial_index"]) for row in rows) == [
        (agent, index) for agent in ("analyst", "modeled") for index in range(3)
    ]
    assert {row["case_status"] for row in rows} == {"fail"}
    assert {row["reason"] for row in rows} == {
        "assertion 'one_row': the agent gave no SQL",
    }
    # As dbt selects nodes: `+` adds only what the eval depends on, and `--exclude` takes away.
    assert (
        run_eval(project, "--select", "+revenue", "rubric_context", "--exclude", "tag:finance") == 0
    )
    assert {row["eval_name"] for row in trials(project)} == {"rubric_context"}
    capsys.readouterr()
    assert run_eval(project, "--select", "orders+") == 0
    assert (
        "The selection criterion 'fqn:orders+' does not match any enabled evals"
        in capsys.readouterr().err
    )


def test_a_session_wizard_cant_start_isnt_tried_again(
    project: Path, fake_wizard: FakeWizard, capsys: pytest.CaptureFixture[str]
) -> None:
    """
    A trial that ends without an answer is reported as it ends, as well as when its eval does.
    When Wizard can't start a session for an agent's first trial, even when asked again, the
    agent's other trials aren't tried: they end with the same error, reported only with the eval.
    """
    (fake_wizard.home / "fail_on").write_text("anthropic/claude-sonnet-5\n")
    assert run_eval(project, "--select", "order_counts") == 1
    # Its first trial, and the one retry of it.
    assert fake_wizard.models_run().count("anthropic/claude-sonnet-5") == 2
    reason = "dbt-wizard failed: error creating thread: the model is unavailable"
    modeled = [row for row in trials(project) if row["agent_name"] == "modeled"]
    assert [(row["status"], row["reason"]) for row in modeled] == [("error", reason)] * 3
    out = capsys.readouterr().out
    assert out.count(f"modeled, trial 1 of 1: {reason}") == 1, out
    assert {row["status"] for row in trials(project) if row["agent_name"] == "analyst"} == {
        "pass",
        "fail",
    }


def test_every_eval_answers_before_any_is_graded_on_duckdb(
    project: Path, fake_wizard: FakeWizard
) -> None:
    """
    Grading opens the project's DuckDB file, which then stays locked until dbt exits, so Wizard's
    own tools couldn't open it: on DuckDB, every selected eval answers before any is graded, and a
    rubric that queries the warehouse renders only as its trial is graded.
    """
    (fake_wizard.home / "duckdb_check").write_text(sys.executable)
    (project / "models" / "slow.yml").write_text(
        """
version: 2
evals:
  - name: slow
    config:
      agents: [analyst]
    cases:
      - name: count_orders
        question: How many orders are there, slowly?
        assertions:
          - {name: three, type: data_test, sql: "select 1 from {{ this }} where n <> 3"}
          - name: judged
            type: llm_judge
            model: openai/gpt-5-mini
            rubric: "{{ run_query('select 1') }} Counts every order."
"""
    )
    assert run_eval(project, "--select", "order_counts", "slow") == 1
    answers = {(row["eval_name"], row["case_name"]): row["answer"] for row in trials(project)}
    assert answers["slow", "count_orders"] == "3 orders"
    assert answers["order_counts", "count_orders"] == "3 orders"


def test_only_a_query_that_passes_the_check_takes_a_table(project: Path) -> None:
    """As dbt v2 numbers them: a trial without SQL, or with SQL refused, takes no table."""
    (project / "models" / "numbered.yml").write_text(
        """
version: 2
evals:
  - name: numbered
    config:
      agents: [analyst]
    cases:
      - name: unknown
        question: What is the meaning of it all?
        assertions:
          - {name: any, type: data_test, sql: "select 1 from {{ this }} where false"}
      - name: count_orders
        question: How many orders are there?
        assertions:
          - {name: three, type: data_test, sql: "select 1 from {{ this }} where n <> 3"}
"""
    )
    assert run_eval(project, "--select", "numbered") == 1
    counted = next(row for row in trials(project) if row["case_name"] == "count_orders")
    assert re.search(r"dbt_eval_[a-z0-9]+_0\b", counted["assertions"][0]["rendered_sql"])


def test_evals_are_graded_on_dbts_threads_and_reported_as_each_ends(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    As dbt runs nodes: as many evals at once as the profile's `threads`, each reported as it ends.
    `first`'s judge waits until `second` is reported, which it can be only while `first` runs.
    """
    profiles = project / "profiles.yml"
    profiles.write_text(profiles.read_text().replace("threads: 1", "threads: 2"))
    for name in ("first", "second"):
        (project / "models" / f"{name}.yml").write_text(
            f"""
version: 2
evals:
  - name: {name}
    config:
      agents: [analyst]
    cases:
      - name: count_orders
        question: How many orders are there?
        assertions:
          - {{name: judged, type: llm_judge, model: openai/gpt-5-mini, rubric: Rubric of {name}.}}
"""
        )
    second_reported = threading.Event()
    report = Reporter.__call__

    def reporting(self: Reporter, line: str) -> None:
        report(self, line)
        if line.startswith("Eval 'second' passed"):
            second_reported.set()

    class _Judge:
        def ask(self, system: str, text: str, schema_name: str, schema: Any) -> str:  # noqa: PLR6301
            if "Rubric of first." in text and not second_reported.wait(10):
                return json.dumps({"verdict": "fail", "rationale": "Graded alone."})
            return VERDICT

    monkeypatch.setattr(Reporter, "__call__", reporting)
    monkeypatch.setattr(models, "connect", lambda _: _Judge())
    assert run_eval(project, "--select", "first", "second") == 0


def test_a_stopped_run_asks_no_more_graders(project: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Stopped, e.g. with Ctrl-C, while `slow`'s first judge is out, `slow`'s trial asks no other
    grader, so the process doesn't wait on every judge left before it exits.
    """
    profiles = project / "profiles.yml"
    profiles.write_text(profiles.read_text().replace("threads: 1", "threads: 2"))
    for name, rubrics in [("fast", ["Fast."]), ("slow", ["Waits.", "Never asked."])]:
        assertions = "".join(
            f"\n          - {{name: judged_{index}, type: llm_judge, model: openai/gpt-5-mini,"
            f" rubric: {rubric}}}"
            for index, rubric in enumerate(rubrics)
        )
        (project / "models" / f"{name}.yml").write_text(
            f"""
version: 2
evals:
  - name: {name}
    config:
      agents: [analyst]
    cases:
      - name: count_orders
        question: How many orders are there?
        assertions:{assertions}
"""
        )
    waiting, released = threading.Event(), threading.Event()
    asked: list[str] = []
    report = Reporter.__call__

    def reporting(self: Reporter, line: str) -> None:
        report(self, line)
        if line.startswith("Eval 'fast'") and waiting.wait(10):
            raise KeyboardInterrupt

    class _Judge:
        def ask(self, system: str, text: str, schema_name: str, schema: Any) -> str:  # noqa: PLR6301
            asked.append(text.rpartition("## Rubric\n")[2])
            if text.endswith("Waits."):
                waiting.set()
                released.wait(10)
            return VERDICT

    monkeypatch.setattr(Reporter, "__call__", reporting)
    monkeypatch.setattr(models, "connect", lambda _: _Judge())
    with pytest.raises(KeyboardInterrupt):
        run_eval(project, "--select", "fast", "slow")
    released.set()
    for thread in threading.enumerate():
        if thread.name.startswith("dbt_eval"):
            thread.join(10)
    assert "Never asked." not in asked


def test_instructions_that_dont_render_are_each_trials_error(
    project: Path, fake_wizard: FakeWizard, capsys: pytest.CaptureFixture[str]
) -> None:
    """Instructions render as the eval runs; if they don't, the agent is never asked."""
    (project / "models" / "skilled.yml").write_text(
        """
version: 2
agents:
  - name: skilled
    type: base
    ai_model: openai/gpt-5-mini
    instructions: "{{ skill('sql') }}"
evals:
  - name: skilled_only
    config:
      agents: [skilled]
    cases:
      - name: largest_order
        question: What is the largest order amount?
        assertions:
          - {name: is_250, type: data_test, sql: "select 1 from {{ this }} where amount <> 250"}
"""
    )
    assert run_eval(project, "--select", "skilled_only") == 1
    assert "No trial of eval 'skilled_only' could be graded: agent 'skilled': its instructions" in (
        capsys.readouterr().out
    )
    assert fake_wizard.models_run() == []


def test_problems_stop_the_command_before_any_agent_runs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fake_wizard: FakeWizard,
    judges: FakeJudges,
    capsys: pytest.CaptureFixture[str],
) -> None:
    project = copy_project("eval_spec_errors", tmp_path, monkeypatch)
    assert run_eval(project) == 1
    err = capsys.readouterr().err
    assert "models/agents.yml: Agent 'prod_agent' has `type: http`" in err
    assert judges.connected == []
    assert fake_wizard.models_run() == []
    # A selector dbt refuses is reported first, as dbt v2 reads its options first.
    assert run_eval(project, "--select", "bogus:x") == 1
    err = capsys.readouterr().err
    assert "Invalid node selector method: `bogus`" in err
    assert "prod_agent" not in err
    # Even before dbt parses the project, so a project dbt can't parse doesn't hide it.
    (project / "profiles.yml").unlink()
    assert run_eval(project, "--select", "bogus:x") == 1
    assert "Invalid node selector method: `bogus`" in capsys.readouterr().err


def test_a_judge_without_credentials_stops_the_command(
    project: Path,
    fake_wizard: FakeWizard,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Every judge a selected eval calls has its client before any agent runs."""
    monkeypatch.setattr(models, "connect", CONNECT)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_BASE", raising=False)
    assert run_eval(project, "--select", "rubric_context") == 1
    err = capsys.readouterr().err
    assert (
        "Eval 'rubric_context': case 'count_orders': assertion 'counts_every_order': model"
        " 'openai/gpt-5-mini' needs OPENAI_API_KEY to be set in the environment"
    ) in err

    # Nor does a provider dbt v1 can't call.
    rubric = project / "models" / "rubric.yml"
    rubric.write_text(rubric.read_text().replace("openai/gpt-5-mini", "dbt/gpt-5.5"))
    assert run_eval(project, "--select", "rubric_context") == 1
    assert "model 'dbt/gpt-5.5': dbt v1 doesn't run dbt/ judges yet" in capsys.readouterr().err
    assert fake_wizard.models_run() == []
    assert not (project / "target" / "eval_trials.jsonl").exists()

    # Only the selected evals' judges are connected.
    run_eval(project, "--select", "order_counts")
    assert fake_wizard.models_run() != []


def test_a_missing_wizard_stops_the_command(
    project: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def missing(_: type) -> wizard.Wizard:
        raise wizard.WizardError("dbt-wizard isn't installed")

    monkeypatch.setattr(wizard.Wizard, "locate", classmethod(missing))
    assert run_eval(project, "--select", "order_counts") == 1
    assert "dbt-wizard isn't installed" in capsys.readouterr().err
    # First, as dbt v2 looks: before the judges' keys.
    monkeypatch.setattr(models, "connect", CONNECT)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_BASE", raising=False)
    assert run_eval(project, "--select", "rubric_context") == 1
    err = capsys.readouterr().err
    assert "dbt-wizard isn't installed" in err
    assert "OPENAI_API_KEY" not in err
    assert not (project / "target" / "eval_trials.jsonl").exists()


def test_a_trial_that_breaks_is_its_own_error(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Whatever goes wrong in one trial, the others are graded, and every trial is written."""
    run = acp.Servers.run

    def breaking(servers: acp.Servers, agent: Any, question: str, **kwargs: Any) -> Any:
        if "largest order" in question:
            raise RuntimeError("a bug")
        return run(servers, agent, question, **kwargs)

    monkeypatch.setattr(acp.Servers, "run", breaking)
    assert run_eval(project, "--select", "order_counts", "--agents", "analyst") == 1
    statuses = {row["case_name"]: (row["status"], row["reason"]) for row in trials(project)}
    assert statuses["count_orders"] == ("pass", None)
    assert statuses["largest_order"] == ("error", "the trial failed: a bug")


def test_an_assertion_that_breaks_is_its_own_error(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Whatever goes wrong grading one assertion, the trial's others are still graded."""
    check = data_tests.check

    def breaking(warehouse: Any, test: Any) -> Any:
        if "breaks" in test.sql:
            raise RuntimeError("a bug")
        return check(warehouse, test)

    monkeypatch.setattr(data_tests, "check", breaking)
    (project / "models" / "broken.yml").write_text(
        """
version: 2
evals:
  - name: broken
    config:
      agents: [analyst]
    cases:
      - name: largest_order
        question: What is the largest order amount?
        assertions:
          - {name: is_250, type: data_test, sql: "select 1 from {{ this }} where amount <> 250"}
          - {name: breaks, type: data_test, sql: "select 1 from {{ this }} where false -- breaks"}
"""
    )
    assert run_eval(project, "--select", "broken") == 1
    (row,) = trials(project)
    assert row["status"] == "fail"
    assert [(a["name"], a["status"]) for a in row["assertions"]] == [
        ("is_250", "fail"),
        ("breaks", "error"),
    ]


def test_a_dbt_platform_login_goes_only_to_dbt_platform(
    project: Path,
    fake_wizard: FakeWizard,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Before an agent on a `dbt/` model runs, dbt checks where Wizard would send its login."""
    agents = project / "models" / "agents.yml"
    agents.write_text(agents.read_text().replace("openai/gpt-5-mini", "dbt/gpt-5.5"))
    monkeypatch.setenv("DBT_WIZARD_DBT_GATEWAY_BASE_URL", "http://evil.example/v1")
    assert run_eval(project, "--select", "order_counts") == 1
    assert (
        "DBT_WIZARD_DBT_GATEWAY_BASE_URL is http://evil.example/v1, which isn't https on dbt"
        " platform or on this machine" in capsys.readouterr().err
    )
    assert fake_wizard.models_run() == []
