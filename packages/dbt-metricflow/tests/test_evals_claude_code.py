"""`dbtsl eval` on `type: claude_code` agents: Claude Code answers, through its ACP adapter.

The adapter is a fake, shaped as `@agentclientprotocol/claude-agent-acp` speaks: it says something,
runs one tool, answers in two chunks, and reports its token usage with the turn's end.
"""

from __future__ import annotations

import datetime
import json
import os
import sys
import time
import urllib.error
from email.message import Message
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

from tests.utils import copy_project, invoke, server_command

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
from dbt.adapters.duckdb.connections import DuckDBConnectionManager

from dbt_metricflow_sql import cli
from dbt_metricflow_sql.evals import acp, claude_code, models

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="the fake adapter is a shell script"
)

# The fake adapter. It appends each `session/new` request to `sessions` in `$FAKE_CLAUDE_HOME`, each
# mode it's asked for to `modes`, and each `session/close` to `closed`; it reports the session in
# `$FAKE_CLAUDE_MODE`, if set.
FAKE_ADAPTER = r"""#!/bin/sh
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/^{[^{]*"id":\([0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":'$id',"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"close":{}}},"agentInfo":{"name":"@agentclientprotocol/claude-agent-acp","version":"0.116.0"}}}' ;;
    *'"method":"session/new"'*)
      printf '%s\n' "$line" >> "$FAKE_CLAUDE_HOME/sessions"
      target=$(printf '%s\n' "$line" | sed -n 's/.*"DBT_TARGET_PATH":"\([^"]*\)".*/\1/p')
      ls "$target" > "$FAKE_CLAUDE_HOME/target"
      echo '{"jsonrpc":"2.0","id":'$id',"result":{"sessionId":"claude1"}}' ;;
    *'"method":"session/set_config_option"'*)
      printf '%s\n' "$line" >> "$FAKE_CLAUDE_HOME/modes"
      mode=${FAKE_CLAUDE_MODE:-$(printf '%s\n' "$line" | sed -n 's/.*"value":"\([A-Za-z]*\)".*/\1/p')}
      echo '{"jsonrpc":"2.0","id":'$id',"result":{"configOptions":[{"id":"mode","type":"select","currentValue":"'$mode'","options":[]}]}}' ;;
    *'"method":"session/close"'*)
      printf '%s\n' "$line" >> "$FAKE_CLAUDE_HOME/closed"
      echo '{"jsonrpc":"2.0","id":'$id',"result":{}}' ;;
    *'"method":"session/prompt"'*)
      update() { printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"claude1","update":'"$1"'}}'; }
      update '{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Let me count them."}}'
      update '{"sessionUpdate":"tool_call","toolCallId":"t1","title":"Terminal","kind":"execute","status":"pending","rawInput":{},"_meta":{"claudeCode":{"toolName":"Bash"}}}'
      update '{"sessionUpdate":"tool_call_update","toolCallId":"t1","title":"dbtsl query --local","rawInput":{"command":"dbtsl query --local \"SELECT 1\"","password":"hunter2"},"_meta":{"claudeCode":{"toolName":"Bash"}}}'
      update '{"sessionUpdate":"tool_call_update","toolCallId":"t1","status":"completed","rawOutput":"n\n3","_meta":{"claudeCode":{"toolName":"Bash"}}}'
      case "$line" in
        *"How many orders"*) answer='{"answer":"3 orders","sql":"select count(*) as n from main.orders"}' ;;
        *"revenue by plan"*) answer='{"answer":"51.50 on pro","sql":"SELECT customer.plan AS plan, AGG(revenue) AS revenue FROM sales GROUP BY ALL","semantic":true}' ;;
        *) answer='{"answer":"none","sql":"SELECT AGG(profit) FROM sales","semantic":true}' ;;
      esac
      escaped=$(printf '%s' "$answer" | sed 's/\\/\\\\/g; s/"/\\"/g')
      # In two chunks, split inside the object.
      first=$(printf '%s' "$escaped" | cut -c1-20)
      rest=$(printf '%s' "$escaped" | cut -c21-)
      update '{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"'"$first"'"}}'
      update '{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"'"$rest"'"}}'
      echo '{"jsonrpc":"2.0","id":'$id',"result":{"stopReason":"end_turn","usage":{"inputTokens":4,"outputTokens":30,"cachedReadTokens":100,"cachedWriteTokens":50,"totalTokens":184}}}' ;;
  esac
done
"""

CLAUDE_EVALS = """
version: 2
agents:
  - name: claude
    type: claude_code
    ai_model: anthropic/claude-haiku-5-5
    reasoning_effort: high
    instructions: Every order is in {{ ref('orders') }}.
evals:
  - name: claude_counts
    config:
      agents: [claude]
    cases:
      - name: count_orders
        question: How many orders are there?
        assertions:
          - name: matches_orders
            type: data_test
            sql: |
              select 1 from {{ this }}
              where n <> (select count(*) from {{ ref('orders') }})
"""


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """`eval_nodes`, built, with a Claude Code agent, which the fake adapter runs."""
    adapter = tmp_path / "adapter" / "claude-agent-acp"
    adapter.parent.mkdir()
    adapter.write_text(FAKE_ADAPTER)
    adapter.chmod(0o755)
    home = tmp_path / "adapter" / "home"
    home.mkdir()
    monkeypatch.setenv("FAKE_CLAUDE_HOME", str(home))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
    monkeypatch.setenv("PATH", f"{adapter.parent}{os.pathsep}{os.environ['PATH']}")
    # Wizard isn't needed: no agent of the eval is Wizard's.
    monkeypatch.setattr(models, "connect", lambda name: pytest.fail(f"no judge: {name}"))
    # In a directory whose name, as Claude Code matches rules by glob, is one.
    project = copy_project("eval_nodes", tmp_path / "repo (1)", monkeypatch)
    (project / "models" / "claude.yml").write_text(CLAUDE_EVALS)
    assert invoke(project, "build").success
    if DuckDBConnectionManager._ENV is not None:  # noqa: SLF001
        DuckDBConnectionManager._ENV.close()  # noqa: SLF001
    DuckDBConnectionManager.close_all_connections()
    return project


def _closed(tmp_path: Path) -> list[str]:
    lines = (tmp_path / "adapter" / "home" / "closed").read_text().splitlines()
    return [json.loads(line)["params"]["sessionId"] for line in lines]


def _sessions(tmp_path: Path) -> list[dict[str, Any]]:
    lines = (tmp_path / "adapter" / "home" / "sessions").read_text().splitlines()
    return [json.loads(line) for line in lines]


def test_claude_code_answers_read_only(project: Path, tmp_path: Path) -> None:
    """
    Claude Code answers in a session that can't change the project: it asks nobody, runs no
    tool that edits, and runs commands in its sandbox, which writes only to a directory of the
    trial's own, removed once it ends, where dbt's own files go. It reads only the project's
    settings and instructions, not the user's, and queries the warehouse as the eval does. Its
    answer is the text after its last tool call, graded as any agent's.
    """
    # A skill of the repository the project is in, and one of the project's own.
    for root, name in ((project.parent, "stray"), (project, "own")):
        skill = root / ".claude" / "skills" / name / "SKILL.md"
        skill.parent.mkdir(parents=True)
        skill.write_text(f"---\nname: {name}\ndescription: x\n---\n")
    args = ["eval", "--select", "claude_counts", "--project-dir", str(project)]
    # Relative to where the evals run, the project. dbt reads vars as YAML, dates included.
    assert cli.main([*args, "--profiles-dir", ".", "--vars", "{since: 2024-01-01}"]) == 0

    (session,) = _sessions(tmp_path)
    params = session["params"]
    assert params["cwd"] == str(project.absolute())
    assert params["_meta"]["systemPrompt"]["append"].startswith(
        'Every order is in "eval_nodes"."main"."orders".'
    )
    options = params["_meta"]["claudeCode"]["options"]
    assert (options["model"], options["effort"]) == ("claude-haiku-5-5", "high")
    # In Manual mode, which asks dbt, which declines, for whatever the sandbox doesn't allow.
    (mode,) = [
        json.loads(line)
        for line in (tmp_path / "adapter" / "home" / "modes").read_text().splitlines()
    ]
    assert mode["params"] == {"sessionId": "claude1", "configId": "mode", "value": "default"}
    assert options["allowDangerouslySkipPermissions"] is False
    assert options["settingSources"] == ["project"]
    # Nor the user's memory, their own CLAUDE.md and rules, or those of the directories the project
    # is in, which Claude Code reads whatever the sources: only the project's own.
    assert options["settings"]["autoMemoryEnabled"] is False
    excludes = options["settings"]["claudeMdExcludes"]
    root = project.resolve()
    assert {
        str(tmp_path / "claude" / "CLAUDE.md"),
        str(tmp_path / "claude" / "rules" / "**"),
        str(root.parent / "CLAUDE.md"),
        str(root.parents[2] / ".claude" / "CLAUDE.md"),
        str(root.parent.parent / "repo \\(1\\)" / ".claude" / "rules" / "**"),
    } <= set(excludes)
    assert not [each for each in excludes if Path(each).is_relative_to(root)]
    # Tools that read and run commands, none that edit or reach the web.
    assert options["tools"] == ["Bash", "Read", "Glob", "Grep", "Skill"]
    # The commands the agent is told to run aren't declined, whatever Claude Code asks about; the
    # skills of the directories the project is in are, as their CLAUDE.md isn't read.
    assert options["settings"]["permissions"] == {
        "allow": ["Bash(dbtsl:*)"],
        "deny": ["Skill(stray)"],
    }
    sandbox = options["settings"]["sandbox"]
    assert sandbox["enabled"] is True
    assert sandbox["failIfUnavailable"] is True
    assert sandbox["allowUnsandboxedCommands"] is False
    scratch = Path(options["env"]["DBT_TARGET_PATH"]).parent
    assert sandbox["filesystem"]["denyWrite"] == [str(project.absolute())]
    assert sandbox["filesystem"]["allowWrite"] == [str(scratch)]
    assert not scratch.exists()
    # Where the agent's commands find what dbt parsed of the project, so they parse only changes.
    target = (tmp_path / "adapter" / "home" / "target").read_text().split()
    assert target == ["partial_parse.msgpack"]
    env = options["env"]
    assert env["DBT_PROFILES_DIR"] == str(project)
    assert env["DBT_TARGET"] == "dev"
    # dbt has no environment variable for `--vars`; `dbtsl` reads this one.
    assert yaml.safe_load(env["DBTSL_EVAL_VARS"]) == {"since": datetime.date(2024, 1, 1)}
    assert Path(env["DBT_LOG_PATH"]).parent == scratch
    # The `dbtsl` that runs the evals is the one the agent runs.
    assert env["PATH"].split(":")[0] == str(Path(sys.executable).parent)

    (row,) = [
        json.loads(line)
        for line in (project / "target" / "eval_trials.jsonl").read_text().splitlines()
    ]
    assert row["status"] == "pass"
    assert row["answer"] == "3 orders"
    assert row["sql"] == "select count(*) as n from main.orders"
    assert row["tool_calls"] == [
        {
            "name": "Bash",
            "arguments": json.dumps(
                {"command": 'dbtsl query --local "SELECT 1"', "password": "<redacted>"},
                separators=(",", ":"),
            ),
            "output": "n\n3",
        }
    ]
    # Cache reads and writes are input too.
    assert (row["input_tokens"], row["cached_input_tokens"], row["output_tokens"]) == (154, 100, 30)
    assert row["wizard_thread_id"] == "claude1"
    # Closed once it's answered: the adapter runs Claude Code for each session it keeps.
    assert _closed(tmp_path) == ["claude1"]


def test_a_session_claude_code_wont_run_in_manual_mode_runs_nothing(
    project: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    A session left in another mode, such as Auto, which approves itself, isn't prompted, but
    closed. Claude Code leaves every session so, so the agent's other trials start none.
    """
    monkeypatch.setenv("FAKE_CLAUDE_MODE", "auto")
    evals = project / "models" / "claude.yml"
    evals.write_text(
        evals.read_text().replace("agents: [claude]", "agents: [claude]\n      trials: 4")
    )
    args = ["eval", "--select", "claude_counts", "--project-dir", str(project)]
    assert cli.main(args) == 1

    rows = [
        json.loads(line)
        for line in (project / "target" / "eval_trials.jsonl").read_text().splitlines()
    ]
    assert len(rows) == 4
    for row in rows:
        assert row["status"] == "error"
        assert "auto" in row["reason"]
        assert not row["tool_calls"]
    # The first trial's session, and its second try's.
    assert len(_sessions(tmp_path)) == 2
    assert _closed(tmp_path) == ["claude1", "claude1"]


def test_claude_code_is_located_or_explained(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The adapter on `PATH` runs as it is; without it or `npx`, the evals say how to get it."""
    adapter = tmp_path / "claude-agent-acp"
    adapter.write_text(FAKE_ADAPTER)
    adapter.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))
    assert claude_code.locate_adapter() == (str(adapter),)

    # Absolute, as the adapter runs from the project, where a relative `PATH` entry means another.
    npx = tmp_path / "bin" / "npx"
    npx.parent.mkdir()
    npx.write_text("#!/bin/sh\n")
    npx.chmod(0o755)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PATH", "bin")
    assert claude_code.locate_adapter()[0] == str(npx)

    monkeypatch.setenv("PATH", str(tmp_path / "nothing"))
    with pytest.raises(claude_code.ClaudeCodeError, match="npm install -g @agentclientprotocol"):
        claude_code.locate_adapter()


SEMANTIC_EVALS = """
version: 2
agents:
  - name: claude
    type: claude_code
    ai_model: anthropic/claude-haiku-5-5
evals:
  - name: by_plan
    cases:
      - name: revenue_by_plan
        question: What is revenue by plan?
        assertions:
          - name: pro_revenue
            type: data_test
            sql: select 1 from {{ this }} where plan = 'pro' and revenue <> 51.5
          - name: two_plans
            type: data_test
            sql: select 1 from {{ this }} having count(*) <> 2
      - name: profit
        question: What is profit?
        assertions:
          - name: has_rows
            type: data_test
            sql: select 1 from {{ this }} having count(*) = 0
"""


def test_semantic_sql_compiles_before_it_is_graded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, project: Path
) -> None:
    """
    An agent that answers with semantic SQL has it compiled, through the project's own semantic
    layer, to the warehouse's, whose rows are graded. Semantic SQL that doesn't compile fails its
    trial, as SQL that fails does.
    """
    shop = copy_project("shop", tmp_path, monkeypatch)
    (shop / "models" / "evals.yml").write_text(SEMANTIC_EVALS)
    dbt_vars = json.dumps({"metricflow_server": server_command(), "metricflow_publish": False})
    built = invoke(shop, "build", dbt_vars=json.loads(dbt_vars))
    assert built.success, built.exception
    if DuckDBConnectionManager._ENV is not None:  # noqa: SLF001
        DuckDBConnectionManager._ENV.close()  # noqa: SLF001
    DuckDBConnectionManager.close_all_connections()

    args = ["eval", "--project-dir", str(shop), "--profiles-dir", str(shop), "--vars", dbt_vars]
    assert cli.main(args) == 1

    rows = {
        row["case_name"]: row
        for row in map(json.loads, (shop / "target" / "eval_trials.jsonl").read_text().splitlines())
    }
    by_plan = rows["revenue_by_plan"]
    assert by_plan["status"] == "pass", by_plan["reason"]
    assert by_plan["sql"] == (
        "SELECT customer.plan AS plan, AGG(revenue) AS revenue FROM sales GROUP BY ALL"
    )
    profit = rows["profit"]
    assert profit["status"] == "fail"
    assert profit["reason"].startswith(
        "assertion 'has_rows': the agent's semantic SQL doesn't compile:"
    ), profit["reason"]


def test_semantic_sql_that_cannot_be_compiled_is_whose_failure_it_is(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Semantic SQL the semantic layer rejects is the agent's failure; a semantic layer that can't
    answer, or isn't running, is dbt's, and the trial isn't graded.
    """
    from dbt_metricflow_sql import plugin  # noqa: PLC0415
    from dbt_metricflow_sql.client import MetricFlowError  # noqa: PLC0415
    from dbt_metricflow_sql.evals import command  # noqa: PLC0415
    from dbt_metricflow_sql.evals.data_tests import CaptureError  # noqa: PLC0415

    def failing(cause: Exception) -> Any:
        def compile_locally(*_: Any) -> Any:
            raise MetricFlowError(str(cause)) from cause

        return compile_locally

    compile_sql = command._compiler(cast(Any, None), cast(Any, None))  # noqa: SLF001
    rejected = urllib.error.HTTPError("http://x", 400, "Unknown metric `profit`", Message(), None)
    for cause, agents in ((rejected, True), (ConnectionRefusedError("refused"), False)):
        monkeypatch.setattr(plugin, "compile_locally", failing(cause))
        with pytest.raises(CaptureError) as raised:
            compile_sql("SELECT AGG(profit) FROM sales")
        assert raised.value.agents is agents, cause


@pytest.mark.parametrize(
    "then",
    [
        # Stops when its stdin closes, as the adapter does, but leaves its child running.
        "cat > /dev/null",
        # Doesn't stop, so it's killed.
        "wait",
    ],
)
def test_closing_a_server_stops_what_its_launcher_started(
    then: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """As `npx` does, the launcher runs the adapter as its child, which must stop with it."""
    launcher = tmp_path / "launcher"
    launcher.write_text(f'#!/bin/sh\nsleep 300 > /dev/null 2>&1 &\necho $! > "$1"\n{then}\n')
    launcher.chmod(0o755)
    child_pid = tmp_path / "child"
    monkeypatch.setattr(acp, "SHUTDOWN_GRACE", 0.2)
    harness = claude_code.ClaudeCode((str(launcher), str(child_pid)), {}, tmp_path)
    server = harness.spawn(None, tmp_path)
    deadline = time.monotonic() + 10
    while not child_pid.exists() or not child_pid.read_text().strip():
        assert time.monotonic() < deadline, "the launcher didn't start its child"
        time.sleep(0.05)
    pid = int(child_pid.read_text())

    server.close()

    while _running(pid):
        assert time.monotonic() < deadline, "the launcher's child outlived its server"
        time.sleep(0.05)


def _running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True
