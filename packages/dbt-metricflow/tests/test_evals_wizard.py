"""dbt Wizard as evals' agent harness, over its ACP server, as dbt v2 runs it (dbt v2's
`wizard.rs`, whose tests these are). Wizard is a fake shell script: it answers each request dbt
sends, and records how it was started and what it was sent.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
from dbt_metricflow_sql.evals import acp, wizard
from dbt_metricflow_sql.evals.acp import (
    AgentError,
    Answered,
    InfraError,
    ToolCall,
)
from dbt_metricflow_sql.evals.spec import Agent, Case, Column

posix = pytest.mark.skipif(sys.platform == "win32", reason="the fake Wizard is a shell script")


@pytest.fixture(autouse=True)
def wizard_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The home each fake Wizard keeps what it was sent in, as Wizard finds its own."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("DBT_WIZARD_HOME", str(home))
    return home


def agent(**changes: Any) -> Agent:
    return replace(
        Agent(name="analyst", ai_model="openai/gpt-5-mini", instructions="Prefer metrics."),
        **changes,
    )


@pytest.mark.parametrize(
    ("message", "answer"),
    [
        (
            '{"answer": "42 orders", "sql": "select count(*) from orders;"}',
            ("42 orders", "select count(*) from orders;"),
        ),
        ('Here you go:\n```json\n{"answer": "42", "sql": null}\n```', ("42", None)),
        ('{"answer": "42", "sql": "  "}', ("42", None)),
        ("There are 42 orders.", ("There are 42 orders.", None)),
        # Braces before the object, and a second object after it.
        (
            'I didn\'t use {{ ref(\'orders\') }}. {"answer": "42", "sql": "select 42"}'
            ' {"answer": "43", "sql": null}',
            ("42", "select 42"),
        ),
        (
            '{"answer": "42", "sql": "SELECT AGG(orders) FROM sales", "semantic": true}',
            ("42", "SELECT AGG(orders) FROM sales", True),
        ),
    ],
)
def test_answers_are_the_first_json_object_that_has_one(
    message: str, answer: tuple[Any, ...]
) -> None:
    assert acp.parse_answer(message) == acp.ParsedAnswer(*answer)


def _update(session: str, item: dict[str, Any]) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session,
            "update": {"sessionUpdate": "tool_call_update"},
            "_meta": {"dbt.wizard/event": {"type": "itemCompleted", "params": {"item": item}}},
        },
    }


def test_tool_calls_are_read_from_wizards_items() -> None:
    transcript = wizard._Transcript(session_id="t1")  # noqa: SLF001
    notifications: list[dict[str, acp.Json]] = [
        _update(
            "t1",
            {
                "type": "nativeToolCall",
                "tool": "dbt_warehouse",
                "arguments": '{"sql":"select 1"}',
                "result": "1 row",
                "success": True,
            },
        ),
        _update(
            "t1",
            {
                "type": "mcpToolCall",
                "server": "docs",
                "tool": "search",
                "arguments": {"q": "revenue"},
                "result": {
                    "content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]
                },
            },
        ),
        _update(
            "t1", {"type": "commandExecution", "command": "ls", "aggregatedOutput": "models\n"}
        ),
        _update("t1", {"type": "webSearch", "query": "net revenue"}),
        # An empty output is one.
        _update(
            "t1",
            {
                "type": "nativeToolCall",
                "tool": "dbt_show",
                "arguments": {},
                "result": "",
                "error": {"message": "no"},
            },
        ),
        _update(
            "t1",
            {
                "type": "mcpToolCall",
                "server": "docs",
                "tool": "get",
                "arguments": {},
                "error": "",
                "result": {"content": [{"type": "text", "text": "a"}]},
            },
        ),
        _update("t1", {"type": "reasoning", "summary": []}),
        # A subagent's session.
        _update("t2", {"type": "nativeToolCall", "tool": "dbt_show", "arguments": {}}),
        _update("t1", {"type": "agentMessage", "text": '{"answer":"42"}'}),
        {
            "jsonrpc": "2.0",
            "method": "_dbt/event",
            "params": {
                "type": "threadTokenUsageUpdated",
                "params": {
                    "threadId": "t1",
                    "tokenUsage": {
                        "total": {
                            "totalTokens": 1205,
                            "inputTokens": 1000,
                            "cachedInputTokens": 10,
                            "outputTokens": 200,
                            "reasoningOutputTokens": 5,
                        }
                    },
                },
            },
        },
        {
            "jsonrpc": "2.0",
            "method": "_dbt/event",
            "params": {
                "type": "error",
                "params": {"error": {"message": "stream disconnected"}, "willRetry": True},
            },
        },
    ]
    for notification in notifications:
        transcript.read(notification)
    assert transcript.tool_calls == [
        ToolCall("dbt_warehouse", {"sql": "select 1"}, "1 row"),
        ToolCall("docs.search", {"q": "revenue"}, "a\nb"),
        ToolCall("shell", {"command": "ls"}, "models\n"),
        ToolCall("web_search", {"query": "net revenue"}, None),
        ToolCall("dbt_show", {}, ""),
        ToolCall("docs.get", {}, ""),
    ]
    assert transcript.final_message == '{"answer":"42"}'
    assert transcript.usage.total == 1200
    assert transcript.usage.cached_input_tokens == 10
    # A retried error isn't the run's.
    assert transcript.error is None


def test_the_prompt_names_the_cases_columns() -> None:
    """The case's columns follow its question, so the agent's rows have what its data tests test."""
    case = Case(
        name="revenue",
        question="What was revenue by month? ",
        trials=1,
        min_pass_count=1,
        assertions=[],
    )
    assert acp.prompt(case) == "What was revenue by month?"
    case = replace(
        case,
        columns=[Column("month", "The first day of the month."), Column("revenue", None)],
    )
    assert acp.prompt(case) == (
        "What was revenue by month?\n\nYour query must return these columns, named exactly so,"
        " with any others you need:\n- month: The first day of the month.\n- revenue\n"
    )


def test_credentials_in_tool_calls_are_redacted() -> None:
    profile = (
        "dev:\n  type: snowflake\n  user: elias\n  password: hunter2\n"
        "  private_key_passphrase: 'pass phrase'\n  threads: 4\n"
    )
    assert acp.redact(profile) == (
        "dev:\n  type: snowflake\n  user: elias\n  password: <redacted>\n"
        "  private_key_passphrase: <redacted>\n  threads: 4\n"
    )
    assert (
        acp.redact("OPENAI_API_KEY=sk-123 DBT_CLOUD_TOKEN=abc max_tokens: 500")
        == "OPENAI_API_KEY=<redacted> DBT_CLOUD_TOKEN=<redacted> max_tokens: 500"
    )
    assert (
        acp.redact("key:\n-----BEGIN RSA PRIVATE KEY-----\nMIIE\n-----END RSA PRIVATE KEY-----\n")
        == "key:\n<redacted>\n"
    )
    arguments: acp.Json = {
        "sql": "select 1",
        "password": "x",
        "auth": {"api_key": 1},
        "env": ["SECRET=y"],
        "total_tokens": 3,
    }
    assert acp.redact_json(arguments) == {
        "sql": "select 1",
        "password": "<redacted>",
        "auth": {"api_key": "<redacted>"},
        "env": ["SECRET=<redacted>"],
        "total_tokens": 3,
    }


def test_wizard_must_speak_the_acp_dbt_reads() -> None:
    def reply(protocol: int, ext: int) -> dict[str, Any]:
        return {
            "protocolVersion": protocol,
            "agentInfo": {"version": "0.1.1-beta.174"},
            "_meta": {"dbt.wizard/ext": ext},
        }

    assert wizard.check_initialized(reply(1, 1)) is None
    assert wizard.check_initialized(reply(1, 2)) == (
        "dbt-wizard 0.1.1-beta.174 speaks ACP 1 with Wizard extensions 2, but dbtsl eval needs ACP 1"
        " with extensions 1; run `dbt-wizard update`, then run the evals again"
    )


def test_approvals_are_declined() -> None:
    """Every approval Wizard asks for is declined, with the option that rejects."""
    request: dict[str, acp.Json] = {
        "jsonrpc": "2.0",
        "id": 7,
        "method": "session/request_permission",
        "params": {
            "options": [
                {"optionId": "accept", "kind": "allow_once"},
                {"optionId": "acceptForSession", "kind": "allow_always"},
                {"optionId": "no", "kind": "reject_once"},
            ]
        },
    }
    assert acp.reply_to(request, wizard.answer) == {
        "jsonrpc": "2.0",
        "id": 7,
        "result": {"outcome": {"outcome": "selected", "optionId": "no"}},
    }
    no_options: dict[str, acp.Json] = {"id": 8, "method": "session/request_permission"}
    assert acp.reply_to(no_options, wizard.answer) == {
        "jsonrpc": "2.0",
        "id": 8,
        "result": {"outcome": {"outcome": "cancelled"}},
    }
    question: dict[str, acp.Json] = {"id": 9, "method": "session/ask_user", "params": {}}
    assert acp.reply_to(question, wizard.answer) == {
        "jsonrpc": "2.0",
        "id": 9,
        "error": {"code": -32601, "message": "dbtsl eval runs agents without a person to ask"},
    }


def test_versions_compare_by_semver_precedence() -> None:
    least = "0.1.1-beta.174"
    assert acp.is_older("0.1.1-beta.68", least) is True
    assert acp.is_older("0.1.1-beta.173.9", least) is True
    assert acp.is_older("0.1.1-beta.174", least) is False
    assert acp.is_older("0.1.1-beta.174.16", least) is False
    assert acp.is_older("0.1.1", least) is False
    assert acp.is_older("0.1.0", least) is True
    assert acp.is_older("0.2.0-alpha", least) is False
    assert acp.is_older("0.1.1-alpha.500", least) is True
    assert acp.is_older("dev", least) is None


# What the fake Wizard prints before it answers a prompt: a tool call and the thread's usage.
ANSWERED_UPDATES = "\n".join(
    json.dumps(line, separators=(",", ":"))
    for line in (
        _update(
            "t1",
            {
                "type": "nativeToolCall",
                "tool": "dbt_warehouse",
                "arguments": {"sql": "select 42"},
                "result": "42",
                "success": True,
            },
        ),
        {
            "jsonrpc": "2.0",
            "method": "_dbt/event",
            "params": {
                "type": "threadTokenUsageUpdated",
                "params": {
                    "threadId": "t1",
                    "tokenUsage": {
                        "total": {
                            "inputTokens": 1000,
                            "cachedInputTokens": 10,
                            "outputTokens": 200,
                            "reasoningOutputTokens": 5,
                        }
                    },
                },
            },
        },
    )
)
ANSWERED_TURN = json.dumps(
    {
        "status": "completed",
        "items": [{"type": "agentMessage", "text": '{"answer":"42","sql":"select 42"}'}],
    },
    separators=(",", ":"),
)


def _script(path: Path, text: str) -> Path:
    path.write_text(text)
    path.chmod(0o755)
    return path


def fake_wizard(
    tmp_path: Path,
    updates: str = ANSWERED_UPDATES,
    turn: str = ANSWERED_TURN,
    before_initialize: str = "",
    fail_session: str | None = None,
    after_prompt: str = "",
    before_prompt: str = "",
    extensions: int = 1,
) -> wizard.Wizard:
    """
    A fake `dbt-wizard acp`. It records each start and its arguments, and each request it gets,
    runs `before_initialize` and answers `initialize` and `session/new` (numbering sessions `t1`,
    `t2`, ...), or fails the latter with `fail_session`, then runs `before_prompt` and answers each
    prompt with `updates` (lines it prints first) and `turn` (the prompt's `_meta` turn), and runs
    `after_prompt`. It speaks Wizard's ACP extensions `extensions`.
    """
    session_reply = (
        f"""'{{"jsonrpc":"2.0","id":'$id',"error":{{"code":-32603,"message":"{fail_session}"}}}}'"""
        if fail_session
        else """'{"jsonrpc":"2.0","id":'$id',"result":{"sessionId":"t'$sessions'"}}'"""
    )
    script = _script(
        tmp_path / "dbt-wizard",
        f"""#!/bin/sh
echo $$ >> "$DBT_WIZARD_HOME/starts"
printf '%s\\n' "$@" > "$DBT_WIZARD_HOME/args"
sessions=0
while IFS= read -r line; do
  printf '%s\\n' "$line" >> "$DBT_WIZARD_HOME/requests"
  id=$(printf '%s\\n' "$line" | sed -n 's/^{{[^{{]*"id":\\([0-9]*\\).*/\\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      {before_initialize}
      echo '{{"jsonrpc":"2.0","id":'$id',"result":{{"protocolVersion":1,"agentInfo":{{"version":"0.1.1-beta.174"}},"_meta":{{"dbt.wizard/ext":{extensions}}}}}}}' ;;
    *'"method":"session/new"'*)
      sessions=$((sessions + 1))
      echo {session_reply} ;;
    *'"method":"session/prompt"'*)
      {before_prompt}
      cat <<'UPDATES'
{updates}
UPDATES
      echo '{{"jsonrpc":"2.0","id":'$id',"result":{{"stopReason":"end_turn","_meta":{{"dbt.wizard/turnStart":{turn}}}}}}}'
      {after_prompt} ;;
  esac
done
""",
    )
    return wizard.Wizard(script)


def starts(tmp_path: Path) -> int:
    """How many times the fake Wizard in `tmp_path` started."""
    path = tmp_path / "home" / "starts"
    return len(path.read_text().splitlines()) if path.exists() else 0


def pids(tmp_path: Path) -> list[int]:
    """The process of each start of the fake Wizard in `tmp_path`."""
    return [int(line) for line in (tmp_path / "home" / "starts").read_text().splitlines()]


def running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def wait_until(condition: Callable[[], bool], reason: str) -> None:
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline, reason
        time.sleep(0.02)


def requests(tmp_path: Path) -> list[dict[str, Any]]:
    lines = (tmp_path / "home" / "requests").read_text().splitlines()
    return [json.loads(line) for line in lines]


@posix
def test_a_run_answers_with_usage_and_tool_calls(tmp_path: Path) -> None:
    with acp.Servers({"base": fake_wizard(tmp_path)}, tmp_path) as servers:
        run = servers.run(agent(reasoning_effort="high"), "How many orders?")
    assert run.end == Answered()
    assert (run.answer, run.sql) == ("42", "select 42")
    assert run.usage.total == 1200
    assert run.thread_id == "t1"
    assert [call.name for call in run.tool_calls] == ["dbt_warehouse"]

    home = tmp_path / "home"
    assert (home / "args").read_text().splitlines() == ["acp", "--session-source", "exec"]
    sent = requests(tmp_path)
    session = sent[1]["params"]
    assert session["cwd"] == str(tmp_path.absolute())
    assert session["mcpServers"] == []
    thread_start = session["_meta"]["dbt.wizard/threadStart"]
    assert thread_start["model"] == "openai/gpt-5-mini"
    assert thread_start["modelProvider"] == "openai"
    assert thread_start["approvalPolicy"] == "on-request"
    assert thread_start["sandbox"] == "read-only"
    assert thread_start["ephemeral"] is True
    assert thread_start["validationEnabled"] is False
    assert thread_start["developerInstructions"] == f"Prefer metrics.\n\n{wizard.ANSWER_CONTRACT}"
    assert thread_start["config"]["model_reasoning_effort"] == "high"
    turn_start = sent[2]["params"]["_meta"]["dbt.wizard/turnStart"]
    assert turn_start["input"][0]["text"] == "How many orders?"
    assert turn_start["outputSchema"] == wizard.ANSWER_SCHEMA


@posix
def test_dbt_models_run_on_wizards_own_login(tmp_path: Path) -> None:
    """A `dbt/` model names no provider: Wizard runs it on its dbt platform login."""
    with acp.Servers({"base": fake_wizard(tmp_path)}, tmp_path) as servers:
        assert servers.run(agent(ai_model="dbt/gpt-5.5"), "q").end == Answered()
    thread_start = requests(tmp_path)[1]["params"]["_meta"]["dbt.wizard/threadStart"]
    assert thread_start["model"] == "dbt/gpt-5.5"
    assert "modelProvider" not in thread_start


@posix
def test_a_run_over_its_token_budget_fails(tmp_path: Path) -> None:
    with acp.Servers({"base": fake_wizard(tmp_path)}, tmp_path) as servers:
        run = servers.run(agent(max_tokens=1000), "q")
    assert run.end == AgentError("used 1200 tokens, over the agent's max_tokens of 1000")


@posix
def test_a_run_that_takes_too_long_is_stopped(tmp_path: Path) -> None:
    """
    A trial that takes too long is stopped: dbt cancels its turn and stops waiting for it, and
    retires its Wizard, so the next trial starts another.
    """
    # The first Wizard records the cancellation. On EOF it closes stdout but still
    # needs its process group killed, without costing the next trial its deadline.
    stall = """
      if [ ! -f "$DBT_WIZARD_HOME/child" ]; then
        sleep 30 >/dev/null &
        echo $! > "$DBT_WIZARD_HOME/child"
        cat >> "$DBT_WIZARD_HOME/requests"
        exec 1>&-
        wait
      fi
    """
    with acp.Servers({"base": fake_wizard(tmp_path, before_prompt=stall)}, tmp_path) as servers:
        run = servers.run(agent(timeout=2.0), "q")
        assert run.end == AgentError("didn't answer within its timeout of 2s")
        assert run.duration < acp.SHUTDOWN_GRACE + 2
        child = int((tmp_path / "home" / "child").read_text())
        assert running(child)

        replacement = servers.run(agent(timeout=2.0), "q")
        assert replacement.end == Answered()
        assert replacement.answer == "42"
        cancels = [r["params"] for r in requests(tmp_path) if r["method"] == "session/cancel"]
        assert cancels == [{"sessionId": "t1"}]
        # The first Wizard stopped once its trial was done, and with it what the turn left running.
        first, _ = pids(tmp_path)
        assert not running(first)
        wait_until(lambda: not running(child), "the timed-out turn's child survived")
    assert starts(tmp_path) == 2


@posix
def test_a_session_that_doesnt_start_in_time_is_an_infra_error(tmp_path: Path) -> None:
    """A Wizard that doesn't start a session in time fails the trial as Wizard's failure."""
    script = _script(tmp_path / "dbt-wizard", "#!/bin/sh\nwhile IFS= read -r line; do :; done\n")
    with acp.Servers({"base": wizard.Wizard(script)}, tmp_path) as servers:
        run = servers.run(agent(timeout=0.3), "q")
    assert run.end == InfraError(
        "dbt-wizard didn't start a session within the agent's timeout of 300ms"
    )


@posix
def test_trials_share_a_wizard(tmp_path: Path) -> None:
    """
    Trials share one Wizard, each in a session of its own, at the same time. An agent with its
    own `api_base` gets a Wizard of its own, since Wizard reads it as it starts.
    """
    with acp.Servers({"base": fake_wizard(tmp_path)}, tmp_path) as servers:
        runs: list[acp.AgentRun] = []
        threads = [
            threading.Thread(target=lambda: runs.append(servers.run(agent(), "q")))
            for _ in range(3)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        for run in runs:
            assert run.end == Answered()
            # The fake reports its tool call under `t1` only: no trial reads another's session.
            assert (run.tool_calls == []) == (run.thread_id != "t1"), run.thread_id
        assert sorted(run.thread_id or "" for run in runs) == ["t1", "t2", "t3"]
        assert starts(tmp_path) == 1

        own_base = agent(api_base="http://localhost:4000")
        assert servers.run(own_base, "q").end == Answered()
        assert servers.run(agent(), "q").end == Answered()
    assert starts(tmp_path) == 2
    args = (tmp_path / "home" / "args").read_text().splitlines()
    assert args[-2:] == ["-c", 'openai_base_url="http://localhost:4000"']


@posix
def test_a_wizard_that_exited_is_started_again(tmp_path: Path) -> None:
    with acp.Servers(
        {"base": fake_wizard(tmp_path, updates="", after_prompt="exit 0")}, tmp_path
    ) as servers:
        assert servers.run(agent(), "q").end == Answered()
        wait_until(
            lambda: all(server.exited() for server in servers._running.values()),  # noqa: SLF001
            "Wizard didn't exit",
        )
        assert servers.run(agent(), "q").end == Answered()
    assert starts(tmp_path) == 2


@posix
def test_a_failed_turn_is_an_infra_error(tmp_path: Path) -> None:
    turn = json.dumps(
        {
            "status": "failed",
            "items": [],
            "error": {"message": "401 Unauthorized", "additionalDetails": "no API key"},
        },
        separators=(",", ":"),
    )
    with acp.Servers({"base": fake_wizard(tmp_path, updates="", turn=turn)}, tmp_path) as servers:
        run = servers.run(agent(), "q")
    assert run.end == InfraError("dbt-wizard failed: 401 Unauthorized: no API key")


@posix
def test_a_session_that_doesnt_start_is_an_infra_error(tmp_path: Path) -> None:
    """A session Wizard can't start, e.g. on a model it can't use, is an infra error, unthreaded."""
    with acp.Servers(
        {"base": fake_wizard(tmp_path, fail_session="model is unavailable")}, tmp_path
    ) as servers:
        run = servers.run(agent(), "q")
    assert run.end == InfraError("dbt-wizard failed: model is unavailable")
    assert run.thread_id is None


@posix
def test_an_old_wizard_is_refused(tmp_path: Path) -> None:
    def version(version: str) -> None:
        wizard.check_version(
            _script(tmp_path / "dbt-wizard", f"#!/bin/sh\necho 'dbt-wizard {version}'\n")
        )

    version("0.1.1-beta.174.16")
    with pytest.raises(wizard.WizardError) as refused:
        version("0.1.1-beta.68")
    assert str(refused.value).endswith(
        "is dbt-wizard 0.1.1-beta.68, but dbtsl eval needs 0.1.1-beta.174 or later; run"
        " `dbt-wizard update`, then run the evals again"
    )


def test_a_missing_binary_is_an_infra_error(tmp_path: Path) -> None:
    with acp.Servers({"base": wizard.Wizard(tmp_path / "nothing")}, tmp_path) as servers:
        run = servers.run(agent(), "q")
    assert isinstance(run.end, InfraError), run.end


def test_wizard_isnt_installed_without_a_terminal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Installing is for someone at a terminal to see; never in CI."""
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(wizard, "_UNIX_DIRS", ())
    monkeypatch.setattr(sys.stdin, "isatty", lambda: False)
    with pytest.raises(wizard.WizardError, match="run `dbtsl eval` once in a terminal"):
        wizard.Wizard.locate()


@posix
def test_closed_servers_start_no_wizard(tmp_path: Path) -> None:
    """
    Once the run is stopped, as with Ctrl-C, its servers stop, and none starts again: a trial
    still waiting for Wizard ends, and so does one that would start another.
    """
    # Hold the initialize reply until closing the server closes its stdin.
    slow = fake_wizard(tmp_path, before_initialize="cat >/dev/null")
    with acp.Servers({"base": slow}, tmp_path) as servers:
        runs: list[acp.AgentRun] = []
        trial = threading.Thread(target=lambda: runs.append(servers.run(agent(), "q")))
        trial.start()
        wait_until((tmp_path / "home" / "requests").exists, "Wizard got no request")
        assert trial.is_alive()
    trial.join(10)
    assert not trial.is_alive()
    (run,) = runs
    assert isinstance(run.end, InfraError), run.end
    assert isinstance(servers.run(agent(), "q").end, InfraError)
    assert starts(tmp_path) == 1
    assert [request["method"] for request in requests(tmp_path)] == ["initialize"]


@posix
def test_a_turn_the_agent_stopped_is_cancelled(tmp_path: Path) -> None:
    """A trial that ends as the agent's failure cancels its turn, if Wizard still runs it."""
    turn = json.dumps({"status": "interrupted", "items": []}, separators=(",", ":"))
    with acp.Servers({"base": fake_wizard(tmp_path, updates="", turn=turn)}, tmp_path) as servers:
        assert servers.run(agent(), "q").end == AgentError("was stopped")
    cancels = [request for request in requests(tmp_path) if request["method"] == "session/cancel"]
    assert [cancel["params"] for cancel in cancels] == [{"sessionId": "t1"}]


@posix
def test_a_wizard_that_exits_mid_trial_says_why(tmp_path: Path) -> None:
    fake = fake_wizard(tmp_path, before_prompt="echo 'out of memory' >&2; exit 1")
    with acp.Servers({"base": fake}, tmp_path) as servers:
        run = servers.run(agent(), "q")
    assert run.end == InfraError("dbt-wizard exited: out of memory")


@posix
def test_a_wizard_without_dbts_extensions_is_asked_once(tmp_path: Path) -> None:
    """How its handshake went is every trial's on that Wizard, without asking again."""
    with acp.Servers({"base": fake_wizard(tmp_path, extensions=2)}, tmp_path) as servers:
        ends = [servers.run(agent(), "q").end for _ in range(2)]
    reason = (
        "dbt-wizard 0.1.1-beta.174 speaks ACP 1 with Wizard extensions 2, but dbtsl eval needs ACP 1"
        " with extensions 1; run `dbt-wizard update`, then run the evals again"
    )
    assert ends == [InfraError(reason)] * 2
    assert [request["method"] for request in requests(tmp_path)] == ["initialize"]


@posix
def test_wizard_on_a_relative_path_is_found_absolutely(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Trials run Wizard from the project, so a `PATH` relative to here must not be read there."""
    (tmp_path / "bin").mkdir()
    binary = _script(tmp_path / "bin" / "dbt-wizard", "#!/bin/sh\necho 'dbt-wizard 0.1.1'\n")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PATH", "bin")
    assert wizard.Wizard.locate().binary == binary


@posix
def test_an_install_that_fails_says_how(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setattr(wizard, "_UNIX_DIRS", ())
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr(
        wizard, "_install_command", lambda: ["/bin/sh", "-c", "echo nope >&2; exit 3"]
    )
    with pytest.raises(wizard.WizardError) as refused:
        wizard.Wizard.locate()
    assert str(refused.value) == "couldn't install dbt-wizard (exit status: 3): nope"
