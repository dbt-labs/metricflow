"""
A fake `dbt-wizard`, for the tests of `evals_v2.wizard` and, later, the runner and the CLI.

It's one configurable Python ACP server in place of Rust's `/bin/sh` scripts: it covers what
`wizard.rs`'s tests need and what dbt-cli's end-to-end fake does. `write_fake_wizard` writes the
config and an executable `dbt-wizard`, and returns the `Wizard` at it.

The fake keeps its records in `<dir>/fake`, not in the Wizard's home, so a test that gives no home
(or one that reads the home) still works:
- `starts`: a line for each start; `args`: its arguments, a line each, of the last start; `pids`:
  a line for each start; `home`: the `DBT_WIZARD_HOME` it saw, or `unset`;
- `requests`: every line it was sent; `sessions`: each `session/new` it started a session for.

Run as a script (by the wrapper), it reads its config from `FAKE_WIZARD_CONFIG`.
"""

from __future__ import annotations

import json
import os
import shlex
import stat
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from dbt_metricflow_sql.evals_v2.wizard import Wizard

CONFIG_ENV = "FAKE_WIZARD_CONFIG"

# What `write_fake_wizard` takes, and what each does:
DEFAULTS: dict[str, Any] = {
    # `dbt-wizard --version` prints `dbt-wizard <version>`.
    "version": "0.1.1-beta.174.16",
    # What `initialize` reports.
    "agent_version": "0.1.1-beta.174",
    "protocol": 1,
    "ext": 1,
    # `session/new` fails with this message.
    "fail_session": None,
    # `session/new` fails, as for a model Wizard can't use, when its request holds any of these.
    "fail_on": [],
    # `session/new` fails when the request holds `{{`: instructions with unrendered Jinja.
    "refuse_jinja": False,
    # Seconds to wait before answering a prompt.
    "sleep": 0,
    # Withhold the answer until the test creates this file.
    "answer_when": None,
    # Lines to print before answering a prompt.
    "updates": [],
    # The prompt's `_meta` turn, always. Else the turn answers by the question (see `answer_for`).
    "turn": None,
    # Session ids are `<prefix>1`, `<prefix>2`, ...
    "session_prefix": "t",
    # `exit` once a prompt is answered.
    "after_prompt": None,
    # Reads every request and answers none.
    "never_reply": False,
    # Keeps running when its stdin closes.
    "ignore_eof": False,
    # Writes to stderr once started.
    "stderr": None,
    # Exits on the first request, before answering it.
    "exit_on_request": False,
}


def write_fake_wizard(directory: Path, **options: Any) -> Wizard:
    """A fake `dbt-wizard` in `directory`, as `options` configure it, with `directory/home` its
    home."""
    # Imported here: the fake runs as a script, which needs none of the package.
    from dbt_metricflow_sql.evals_v2.wizard import Wizard  # noqa: PLC0415

    unknown = set(options) - set(DEFAULTS)
    assert not unknown, f"unknown options: {sorted(unknown)}"
    records = directory / "fake"
    records.mkdir(parents=True, exist_ok=True)
    config = records / "config.json"
    config.write_text(json.dumps({**DEFAULTS, **options, "records": str(records)}))
    binary = directory / "dbt-wizard"
    binary.write_text(
        "#!/bin/sh\n"
        f"{CONFIG_ENV}={shlex.quote(str(config))} "
        f"exec {shlex.quote(sys.executable)} -I {shlex.quote(str(Path(__file__).resolve()))} "
        '"$@"\n'
    )
    binary.chmod(binary.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    home = directory / "home"
    home.mkdir(exist_ok=True)
    return Wizard.at(binary, home)


def _lines(directory: Path, name: str) -> list[str]:
    path = directory / "fake" / name
    return path.read_text().splitlines() if path.exists() else []


def starts(directory: Path) -> int:
    """How many times the fake Wizard in `directory` started."""
    return len(_lines(directory, "starts"))


def requests(directory: Path) -> list[Any]:
    """The requests the fake Wizard in `directory` was sent, as JSON."""
    return [json.loads(line) for line in _lines(directory, "requests")]


def pids(directory: Path) -> list[int]:
    """The process of each start of the fake Wizard in `directory`."""
    return [int(line) for line in _lines(directory, "pids")]


def models_run(directory: Path) -> list[str]:
    """The AI model of each session the fake Wizard in `directory` started, in order."""
    return [
        request["params"]["_meta"]["dbt.wizard/threadStart"]["model"]
        for request in map(json.loads, _lines(directory, "sessions"))
    ]


def is_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def wait_for(condition: Callable[[], bool], message: str) -> None:
    """Wait for the other process to reach its side of the prompt exchange."""
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline, message
        time.sleep(0.05)


# ---------------------------------------------------------------------------------------------
# The fake itself


def answer_for(question: str) -> str:
    """The answer by the question, as dbt-cli's fake gives it."""
    if "How many orders" in question:
        answer: dict[str, Any] = {
            "answer": "3 orders",
            "sql": "select count(*) as n from main.orders;",
        }
    elif "largest order" in question:
        answer = {"answer": "75", "sql": "select min(amount) as amount from main.orders"}
    elif "Which orders" in question and "- order_id" in question:
        answer = {"answer": "1, 2 and 3", "sql": "select id from main.orders"}
    else:
        answer = {"answer": "I do not know", "sql": None}
    return json.dumps(answer)


def _say(message: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(message, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def _append(records: Path, name: str, line: str) -> None:
    with open(records / name, "a") as file:
        file.write(line + "\n")


def _serve() -> None:
    config = json.loads(Path(os.environ[CONFIG_ENV]).read_text())
    if sys.argv[1:] == ["--version"]:
        print(f"dbt-wizard {config['version']}")
        return
    records = Path(config["records"])
    _append(records, "starts", "started")
    _append(records, "pids", str(os.getpid()))
    (records / "args").write_text("".join(f"{argument}\n" for argument in sys.argv[1:]))
    (records / "home").write_text(os.environ.get("DBT_WIZARD_HOME", "unset"))
    if config["stderr"]:
        sys.stderr.write(config["stderr"])
        sys.stderr.flush()
    sessions = 0
    for line in sys.stdin:
        _append(records, "requests", line.rstrip("\n"))
        if config["exit_on_request"]:
            return
        if config["never_reply"]:
            continue
        try:
            request = json.loads(line)
        except ValueError:
            continue
        id = request.get("id")
        method = request.get("method")
        if method == "initialize":
            _say(
                {
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": config["protocol"],
                        "agentInfo": {"version": config["agent_version"]},
                        "_meta": {"dbt.wizard/ext": config["ext"]},
                    },
                }
            )
        elif method == "session/new":
            failure = config["fail_session"]
            if config["refuse_jinja"] and "{{" in line:
                _say(
                    {
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32602,
                            "message": "the instructions hold unrendered Jinja",
                        },
                    }
                )
                continue
            _append(records, "sessions", line.rstrip("\n"))
            if failure is None and any(text in line for text in config["fail_on"]):
                failure = "error creating thread: the model is unavailable"
            if failure is not None:
                _say({"jsonrpc": "2.0", "id": id, "error": {"code": -32603, "message": failure}})
                continue
            sessions += 1
            _say(
                {
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {"sessionId": f"{config['session_prefix']}{sessions}"},
                }
            )
        elif method == "session/prompt":
            if config["answer_when"]:
                wait_for(Path(config["answer_when"]).exists, "the test never released the answer")
            time.sleep(config["sleep"])
            session = request["params"]["sessionId"]
            if config["turn"] is not None:
                for update in config["updates"]:
                    sys.stdout.write(update + "\n")
                turn = config["turn"]
            else:
                question = request["params"]["_meta"]["dbt.wizard/turnStart"]["input"][0]["text"]
                _say(
                    {
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": session,
                            "update": {"sessionUpdate": "tool_call_update"},
                            "_meta": {
                                "dbt.wizard/event": {
                                    "type": "itemCompleted",
                                    "params": {
                                        "item": {
                                            "type": "nativeToolCall",
                                            "tool": "dbt_warehouse",
                                            "arguments": {},
                                            "result": "",
                                            "success": True,
                                        }
                                    },
                                }
                            },
                        },
                    }
                )
                _say(
                    {
                        "jsonrpc": "2.0",
                        "method": "_dbt/event",
                        "params": {
                            "type": "threadTokenUsageUpdated",
                            "params": {
                                "threadId": session,
                                "tokenUsage": {"total": {"inputTokens": 10, "outputTokens": 5}},
                            },
                        },
                    }
                )
                turn = {
                    "status": "completed",
                    "items": [{"type": "agentMessage", "text": answer_for(question)}],
                }
            _say(
                {
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {"stopReason": "end_turn", "_meta": {"dbt.wizard/turnStart": turn}},
                }
            )
            if config["after_prompt"] == "exit":
                return
    if config["ignore_eof"]:
        time.sleep(300)


if __name__ == "__main__":
    _serve()
