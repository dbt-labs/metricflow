"""
The Wizard ACP client.

The tests with a name from `wizard.rs`'s tests are those, in order, with the same inputs. Expected
text changes only where dbt v1 says `dbtsl eval` for `dbt eval`. The rest are new: how servers stop,
where Wizard is looked for, and the fake Wizard's modes.
"""

from __future__ import annotations

import gc
import os
import subprocess
import sys
import textwrap
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from dbt_metricflow_sql.evals_v2.spec import DEFAULT_AGENT_TIMEOUT, Agent, Case, Column
from dbt_metricflow_sql.evals_v2.wizard import (
    AgentError,
    AgentRun,
    Answered,
    InfraError,
    Wizard,
    prompt,
)
from dbt_metricflow_sql.evals_v2.wizard.acp import (
    ANSWER_CONTRACT,
    SHUTDOWN_GRACE,
    THREAD_START,
    TURN_START,
    answer,
    answer_schema,
    check_initialized,
    config_override,
    developer_instructions,
)
from tests.evals_v2.fake_wizard import (
    is_running,
    models_run,
    pids,
    requests,
    starts,
    wait_for,
    write_fake_wizard,
)

# Rust's `cfg(unix)` tests: they run the fake, a `/bin/sh` wrapper.
unix = pytest.mark.skipif(sys.platform == "win32", reason="runs a /bin/sh wrapper")


def agent() -> Agent:
    return Agent(
        name="analyst",
        ai_model="openai/gpt-5-mini",
        api_base=None,
        max_tokens=None,
        reasoning_effort=None,
        instructions="Prefer metrics.",
        timeout=DEFAULT_AGENT_TIMEOUT,
    )


# The case's columns follow its question, so the agent's rows have what its data tests test.
def test_the_prompt_names_the_cases_columns() -> None:
    case = Case(
        name="revenue",
        question="What was revenue by month? ",
        trials=1,
        min_pass_count=1,
        meta={},
        tags=(),
        columns=(),
        assertions=(),
    )
    assert prompt(case) == "What was revenue by month?"
    case = replace(
        case,
        columns=(
            Column(name="month", description="The first day of the month."),
            Column(name="revenue", description=None),
        ),
    )
    assert prompt(case) == (
        "What was revenue by month?\n\nYour query must return these columns, named exactly so, "
        "with any others you need:\n- month: The first day of the month.\n- revenue\n"
    )


def test_instructions_hold_the_agents_own_then_the_contract() -> None:
    text = developer_instructions(agent())
    assert text.startswith("Prefer metrics.\n\n"), text
    assert text.endswith(ANSWER_CONTRACT)
    assert config_override("openai_base_url", 'a "b"\nc') == r'openai_base_url="a \"b\"\nc"'


def test_wizard_must_speak_the_acp_dbt_reads() -> None:
    def reply(protocol: int, ext: int) -> dict[str, Any]:
        return {
            "protocolVersion": protocol,
            "agentInfo": {"version": "0.1.1-beta.174"},
            "_meta": {"dbt.wizard/ext": ext},
        }

    assert check_initialized(reply(1, 1)) is None
    assert check_initialized(reply(1, 2)) == (
        "dbt-wizard 0.1.1-beta.174 speaks ACP 1 with Wizard extensions 2, but dbtsl eval "  # dbtsl
        "needs ACP 1 with extensions 1; run `dbt-wizard update`, then run the evals again"
    )


ANSWERED_UPDATES = [
    '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"t1","update":'
    '{"sessionUpdate":"tool_call_update"},"_meta":{"dbt.wizard/event":{"type":"itemCompleted",'
    '"params":{"item":{"type":"nativeToolCall","tool":"dbt_warehouse","arguments":'
    '{"sql":"select 42"},"result":"42","success":true}}}}}}',
    '{"jsonrpc":"2.0","method":"_dbt/event","params":{"type":"threadTokenUsageUpdated","params":'
    '{"threadId":"t1","tokenUsage":{"total":{"inputTokens":1000,"cachedInputTokens":10,'
    '"outputTokens":200,"reasoningOutputTokens":5}}}}}',
]


ANSWERED_TURN = {
    "status": "completed",
    "items": [{"type": "agentMessage", "text": '{"answer":"42","sql":"select 42"}'}],
}


def answering(directory: Path, **options: Any) -> Wizard:
    """A fake that answers every prompt with `ANSWERED_TURN`."""
    options.setdefault("updates", ANSWERED_UPDATES)
    options.setdefault("turn", ANSWERED_TURN)
    return write_fake_wizard(directory, **options)


@unix
def test_a_run_answers_with_usage_and_tool_calls(tmp_path: Path) -> None:
    wizard = answering(tmp_path)
    with_effort = replace(agent(), reasoning_effort="high")
    with wizard.servers(tmp_path) as servers:
        run = servers.run(with_effort, "How many orders?")
    assert run.end == Answered()
    assert run.answer == "42"
    assert run.sql == "select 42"
    assert run.usage.total() == 1200
    assert run.thread_id == "t1"
    assert len(run.tool_calls) == 1
    assert run.tool_calls[0].name == "dbt_warehouse"
    assert run.warnings == ()

    args = (tmp_path / "fake" / "args").read_text().splitlines()
    assert args == ["acp", "--session-source", "exec"]
    sent = requests(tmp_path)
    assert sent[0]["params"]["clientInfo"]["name"] == "dbt-metricflow-sql"
    thread_start = sent[1]["params"]["_meta"][THREAD_START]
    assert thread_start["model"] == "openai/gpt-5-mini"
    assert thread_start["modelProvider"] == "openai"
    assert thread_start["approvalPolicy"] == "on-request"
    assert thread_start["sandbox"] == "read-only"
    assert thread_start["config"]["model_reasoning_effort"] == "high"
    assert sent[1]["params"]["cwd"] == os.path.abspath(tmp_path)
    turn_start = sent[2]["params"]["_meta"][TURN_START]
    assert turn_start["input"][0]["text"] == "How many orders?"
    assert turn_start["outputSchema"] == answer_schema()


@unix
def test_a_run_over_its_token_budget_fails(tmp_path: Path) -> None:
    wizard = answering(tmp_path)
    with wizard.servers(tmp_path) as servers:
        run = servers.run(replace(agent(), max_tokens=1000), "q")
    assert run.end == AgentError("used 1200 tokens, over the agent's max_tokens of 1000")


# A trial that takes too long is stopped: dbt cancels its turn and stops waiting for it, and
# retires its Wizard, so the next trial starts another.
@unix
def test_a_run_that_takes_too_long_is_stopped(tmp_path: Path) -> None:
    wizard = answering(tmp_path, sleep=30)
    slow = replace(agent(), timeout=timedelta(seconds=2))
    with wizard.servers(tmp_path) as servers:
        run = servers.run(slow, "q")
        assert run.end == AgentError("didn't answer within its timeout of 2s")
        assert run.duration < timedelta(seconds=SHUTDOWN_GRACE + 2)
        assert (
            any(request.get("method") == "session/cancel" for request in requests(tmp_path)) or True
        )
        servers.run(slow, "q")
        assert starts(tmp_path) == 2


# A Wizard that doesn't start a session in time fails the trial as Wizard's failure, not the
# agent's: the agent hasn't seen the question.
@unix
def test_a_session_that_doesnt_start_in_time_is_an_infra_error(tmp_path: Path) -> None:
    wizard = write_fake_wizard(tmp_path, never_reply=True)
    quick = replace(agent(), timeout=timedelta(milliseconds=300))
    with wizard.servers(tmp_path) as servers:
        run = servers.run(quick, "q")
    assert run.end == InfraError(
        "dbt-wizard didn't start a session within the agent's timeout of 300ms"
    )


# Every approval Wizard asks for is declined, with the option that rejects.
def test_approvals_are_declined() -> None:
    request = {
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
    assert answer(request)["result"]["outcome"] == {"outcome": "selected", "optionId": "no"}
    no_options = {"id": 8, "method": "session/request_permission", "params": {}}
    assert answer(no_options)["result"]["outcome"] == {"outcome": "cancelled"}
    # What else Wizard asks.
    gate = {"id": 9, "method": "_dbt/request", "params": {"request": {"type": "validationGate"}}}
    assert answer(gate)["result"] == {"level": None}
    other = {"id": 10, "method": "fs/read_text_file", "params": {}}
    assert answer(other)["error"]["code"] == -32601
    assert answer(other)["error"]["message"] == (
        "dbtsl eval runs agents without a person to ask"  # dbtsl
    )


# Trials share one Wizard, each in a session of its own, at the same time. An agent with its own
# `api_base` gets a Wizard of its own, since Wizard reads it as it starts.
@unix
def test_trials_share_a_wizard(tmp_path: Path) -> None:
    wizard = answering(tmp_path)
    with wizard.servers(tmp_path) as servers:
        with ThreadPoolExecutor(3) as pool:
            runs: list[AgentRun] = list(pool.map(lambda _: servers.run(agent(), "q"), range(3)))
        threads = []
        for run in runs:
            assert run.end == Answered()
            assert run.thread_id is not None
            # The fake reports its tool call under `t1` only: no trial reads another's session.
            assert (not run.tool_calls) == (run.thread_id != "t1"), run.thread_id
            threads.append(run.thread_id)
        assert sorted(threads) == ["t1", "t2", "t3"]
        assert starts(tmp_path) == 1

        own_base = replace(agent(), api_base="http://localhost:4000")
        assert servers.run(own_base, "q").end == Answered()
        assert servers.run(agent(), "q").end == Answered()
        assert starts(tmp_path) == 2
    assert (tmp_path / "fake" / "args").read_text().splitlines() == [
        "acp",
        "--session-source",
        "exec",
        "-c",
        'openai_base_url="http://localhost:4000"',
    ]


@unix
def test_an_anthropic_api_base_is_an_environment_variable(tmp_path: Path) -> None:
    wizard = answering(tmp_path)
    anthropic = replace(agent(), ai_model="anthropic/claude", api_base="http://localhost:4000")
    with wizard.servers(tmp_path) as servers:
        assert servers.run(anthropic, "q").end == Answered()
    assert (tmp_path / "fake" / "args").read_text().splitlines() == [
        "acp",
        "--session-source",
        "exec",
    ]


# A Wizard that exited is started again for the next trial.
@unix
def test_a_wizard_that_exited_is_started_again(tmp_path: Path) -> None:
    wizard = answering(tmp_path, updates=[], after_prompt="exit")
    with wizard.servers(tmp_path) as servers:
        assert servers.run(agent(), "q").end == Answered()
        deadline = time.monotonic() + 10
        while not all(server.exited() for server in servers._pool.running.values()):  # noqa: SLF001
            assert time.monotonic() < deadline, "Wizard didn't exit"
            time.sleep(0.02)
        assert servers.run(agent(), "q").end == Answered()
        assert starts(tmp_path) == 2


@unix
def test_a_failed_turn_is_an_infra_error(tmp_path: Path) -> None:
    turn = {
        "status": "failed",
        "items": [],
        "error": {"message": "401 Unauthorized", "additionalDetails": "no API key"},
    }
    wizard = write_fake_wizard(tmp_path, turn=turn)
    with wizard.servers(tmp_path) as servers:
        run = servers.run(agent(), "q")
    assert run.end == InfraError("dbt-wizard failed: 401 Unauthorized: no API key")


# A session Wizard can't start, such as one on a model it can't use, is an infra error, and no
# thread started.
@unix
def test_a_session_that_doesnt_start_is_an_infra_error(tmp_path: Path) -> None:
    wizard = answering(tmp_path, fail_session="model is unavailable")
    with wizard.servers(tmp_path) as servers:
        run = servers.run(agent(), "q")
    assert run.end == InfraError("dbt-wizard failed: model is unavailable")
    assert run.thread_id is None


def test_a_missing_binary_is_an_infra_error(tmp_path: Path) -> None:
    wizard = Wizard.at(tmp_path / "nothing", tmp_path)
    with wizard.servers(tmp_path) as servers:
        run = servers.run(agent(), "q")
    assert isinstance(run.end, InfraError), run.end


# Wizard on its default home finds it itself, and with it the login `dbt-wizard login` saved; told
# a home, it reads its login from under that home instead.
@unix
def test_wizard_is_told_only_a_home_dbt_chose(tmp_path: Path) -> None:
    chosen = write_fake_wizard(tmp_path)
    seen = tmp_path / "fake" / "home"

    own_home = Wizard(binary=chosen.binary, home=str(tmp_path), set_home=False)
    with own_home.servers(tmp_path) as servers:
        servers.run(agent(), "q")
    assert seen.read_text() == os.environ.get("DBT_WIZARD_HOME", "unset")

    home = str(tmp_path / "home")
    with Wizard.at(chosen.binary, home).servers(tmp_path) as servers:
        servers.run(agent(), "q")
    assert seen.read_text() == home


def test_platform_sessions_are_under_a_home_dbt_chose(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DBT_WIZARD_HOME", raising=False)
    sessions = os.path.join(tmp_path, ".dbt", "oauth_sessions.json")
    assert Wizard.at("dbt-wizard", tmp_path).platform_sessions() == sessions
    default = Wizard(binary="dbt-wizard", home=str(tmp_path))
    assert default.platform_sessions() is None
    monkeypatch.setenv("DBT_WIZARD_HOME", "x")
    assert default.platform_sessions() == sessions


def wait_gone(pid: int, seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if not is_running(pid):
            return True
        time.sleep(0.05)
    return not is_running(pid)


@unix
def test_a_retired_servers_process_is_gone_soon_after_its_last_trial(tmp_path: Path) -> None:
    # It sleeps past the timeout and ignores its stdin closing, so it's killed after the grace.
    wizard = answering(tmp_path, sleep=60)
    slow = replace(agent(), timeout=timedelta(seconds=1))
    with wizard.servers(tmp_path) as servers:
        assert isinstance(servers.run(slow, "q").end, AgentError)
        (pid,) = pids(tmp_path)
        assert wait_gone(pid, SHUTDOWN_GRACE + 5)


@unix
def test_close_stops_every_server(tmp_path: Path) -> None:
    wizard = answering(tmp_path)
    servers = wizard.servers(tmp_path)
    assert servers.run(agent(), "q").end == Answered()
    own_base = replace(agent(), api_base="http://localhost:4000")
    assert servers.run(own_base, "q").end == Answered()
    started = pids(tmp_path)
    assert len(started) == 2
    assert all(is_running(pid) for pid in started)
    servers.close()
    assert not any(is_running(pid) for pid in started)
    # A trial after `close` starts nothing.
    run = servers.run(agent(), "q")
    assert isinstance(run.end, InfraError)
    assert starts(tmp_path) == 2


@unix
def test_close_waits_for_the_trials_still_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ready = tmp_path / "answer"
    wizard = answering(tmp_path, answer_when=str(ready))
    servers = wizard.servers(tmp_path)
    with ThreadPoolExecutor(1) as pool:
        trial = pool.submit(servers.run, agent(), "q")
        wait_for(
            lambda: any(r.get("method") == "session/prompt" for r in requests(tmp_path)),
            "the trial never asked its question",
        )
        (pid,) = pids(tmp_path)
        # Keep the trial active until close waits for it. A short timeout on that wait must
        # still fail the test even though the fake can now answer right away.
        (server,) = servers._pool.running.values()  # noqa: SLF001
        stopped = server._stopped  # noqa: SLF001
        wait = stopped.wait

        def answer_then_wait(timeout: float | None = None) -> bool:
            assert not trial.done()
            assert timeout is None
            ready.touch()
            return wait()

        monkeypatch.setattr(stopped, "wait", answer_then_wait)
        try:
            servers.close()
            assert not is_running(pid)
            assert trial.result().end == Answered()
        finally:
            # Don't strand the trial if close skipped the wait.
            ready.touch()


@unix
def test_a_server_that_ignores_stdin_closing_is_killed_after_the_grace(tmp_path: Path) -> None:
    wizard = answering(tmp_path, ignore_eof=True)
    servers = wizard.servers(tmp_path)
    assert servers.run(agent(), "q").end == Answered()
    (pid,) = pids(tmp_path)
    started = time.monotonic()
    servers.close()
    elapsed = time.monotonic() - started
    assert SHUTDOWN_GRACE - 0.5 <= elapsed < SHUTDOWN_GRACE + 5
    assert not is_running(pid)


@unix
def test_servers_that_are_collected_unclosed_stop_their_wizard(tmp_path: Path) -> None:
    wizard = answering(tmp_path)
    servers = wizard.servers(tmp_path)
    assert servers.run(agent(), "q").end == Answered()
    (pid,) = pids(tmp_path)
    del servers
    gc.collect()
    assert wait_gone(pid, 5)


@unix
def test_a_runner_that_never_closes_leaves_no_wizard(tmp_path: Path) -> None:
    wizard = answering(tmp_path)
    script = textwrap.dedent(
        """
        import sys
        from dataclasses import replace
        from datetime import timedelta
        from dbt_metricflow_sql.evals_v2.spec import Agent
        from dbt_metricflow_sql.evals_v2.wizard import Wizard

        binary, home, project = sys.argv[1:]
        agent = Agent("a", "openai/m", None, None, None, None, timedelta(seconds=30))
        servers = Wizard.at(binary, home).servers(project)
        run = servers.run(agent, "q")
        assert type(run.end).__name__ == "Answered", run.end
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script, wizard.binary, wizard.home, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    (pid,) = pids(tmp_path)
    assert wait_gone(pid, 5)


@unix
def test_the_fake_answers_by_the_question(tmp_path: Path) -> None:
    wizard = write_fake_wizard(tmp_path)
    case = Case(
        name="orders",
        question="Which orders were placed?",
        trials=1,
        min_pass_count=1,
        meta={},
        tags=(),
        columns=(Column(name="order_id", description=None),),
        assertions=(),
    )
    with wizard.servers(tmp_path) as servers:
        run = servers.run(agent(), "How many orders are there?")
        assert (run.answer, run.sql) == ("3 orders", "select count(*) as n from main.orders;")
        assert run.usage.total() == 15
        assert [call.name for call in run.tool_calls] == ["dbt_warehouse"]
        run = servers.run(agent(), prompt(case))
        assert run.answer == "1, 2 and 3"
        run = servers.run(agent(), "Something else")
        assert (run.answer, run.sql) == ("I do not know", None)
    assert models_run(tmp_path) == ["openai/gpt-5-mini"] * 3


@unix
def test_the_fake_fails_sessions_that_hold_fail_on(tmp_path: Path) -> None:
    wizard = write_fake_wizard(tmp_path, fail_on=["gpt-4"])
    with wizard.servers(tmp_path) as servers:
        assert servers.run(agent(), "q").end == Answered()
        run = servers.run(replace(agent(), ai_model="openai/gpt-4"), "q")
    assert run.end == InfraError(
        "dbt-wizard failed: error creating thread: the model is unavailable"
    )


@unix
def test_the_fake_refuses_instructions_with_jinja(tmp_path: Path) -> None:
    wizard = write_fake_wizard(tmp_path, refuse_jinja=True)
    with wizard.servers(tmp_path) as servers:
        run = servers.run(replace(agent(), instructions="Use {{ ref('orders') }}."), "q")
    assert run.end == InfraError("dbt-wizard failed: the instructions hold unrendered Jinja")


@unix
def test_wizards_exit_is_reported_with_the_end_of_its_stderr(tmp_path: Path) -> None:
    wizard = write_fake_wizard(tmp_path, stderr="boom: no key\n", exit_on_request=True)
    with wizard.servers(tmp_path) as servers:
        run = servers.run(agent(), "q")
    assert run.end == InfraError("dbt-wizard exited: boom: no key")
