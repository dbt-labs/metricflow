"""dbt Wizard, the agent harness evals run against, as dbt v2 runs it (dbt v2's `wizard.rs`).

`dbt-wizard acp` is an ACP server: newline-delimited JSON-RPC over its stdio. Trials share one
server, each in a session of its own, started read-only and ephemeral with the agent's model,
instructions and reasoning effort; Wizard's own extensions to the ACP carry what the ACP has no
place for. dbt declines every approval Wizard asks for, so a tool that would change the project or
the warehouse never runs. What Wizard reports of each session (its tool calls, token usage and
final message) is read as it goes, with credentials redacted before anything else sees it.

Wizard is found as `dbt wizard` finds it, and installed as `dbt wizard` installs it when it's
missing and someone is at a terminal. It must be at least `MIN_VERSION`, the first whose ACP
server dbt reads.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
from collections.abc import Callable, Hashable
from dataclasses import dataclass
from pathlib import Path

from dbt_metricflow_sql.evals import acp, platform
from dbt_metricflow_sql.evals.acp import (
    ACP_VERSION,
    AgentError,
    AgentRun,
    Answered,
    InfraError,
    Json,
    RunEnd,
    Server,
    Usage,
    content_text,
    error_message,
    get,
    parse_answer,
    tail,
    text_of,
    tool_call,
)
from dbt_metricflow_sql.evals.spec import Agent

WIZARD_EXECUTABLE = "dbt-wizard"
MIN_VERSION = "0.1.1-beta.174"
# Where `dbt wizard` installs Wizard from.
INSTALL_CDN_HOST = "public.cdn.getdbt.com"
# The version of Wizard's own ACP extensions (`_meta["dbt.wizard/ext"]`) dbt reads.
WIZARD_EXT_VERSION = 1
# Where Wizard reads a session's own settings, and reports the thread it started.
THREAD_START = "dbt.wizard/threadStart"
# Where Wizard reads a prompt's own settings, and reports the turn it ran.
TURN_START = "dbt.wizard/turnStart"
# Where a `session/update` carries Wizard's own event.
WIZARD_EVENT = "dbt.wizard/event"
ANSWER_CONTRACT = (
    "You are answering one question about this dbt project's data, without a person to ask."
    " When you have the answer, reply with only a JSON object and nothing else:"
    ' {"answer": "<your answer, in words>", "sql": "<the one read-only query whose result'
    " supports your answer, or null>\"}. The query must run as is on the project's warehouse: use"
    " fully qualified relation names, and no Jinja."
)
# Where `dbt wizard` looks for Wizard after `PATH`, as its installer puts it there.
_UNIX_DIRS = (
    "~/.local/bin",
    "~/.pyenv/shims",
    "/opt/homebrew/bin",
    "/usr/local/bin",
)
_WINDOWS_DIRS = (
    "~/.local/bin",
    "%LOCALAPPDATA%/Microsoft/WinGet/Links",
    "~/.pyenv/pyenv-win/shims",
)


class WizardError(Exception):
    """Wizard can't run evals: it's missing, or too old."""


def usage_of(counts: Json) -> Usage:
    """From Wizard's token counts, `{inputTokens, cachedInputTokens, ...}`."""

    return Usage(
        acp.count(counts, "inputTokens"),
        acp.count(counts, "cachedInputTokens"),
        acp.count(counts, "outputTokens"),
        acp.count(counts, "reasoningOutputTokens"),
    )


@dataclass(frozen=True)
class Wizard:
    """
    The Wizard CLI, the harness of `type: base` agents. It finds its own home and the dbt platform
    login in it, from `DBT_WIZARD_HOME` or its default, as `dbt-wizard login` saves it.
    """

    binary: Path
    name = WIZARD_EXECUTABLE

    @classmethod
    def locate(cls) -> Wizard:
        """
        The installed Wizard CLI, found as `dbt wizard` finds it, and installed as `dbt wizard`
        installs it if it isn't there. Raises `WizardError` if it can't be, or is too old.
        """
        binary = _find_binary() or _install()
        check_version(binary)
        return cls(binary)

    @staticmethod
    def launch(agent: Agent) -> Hashable:
        return _Launch.of(agent)

    def spawn(self, launch: Hashable, project_dir: Path) -> Server:
        assert isinstance(launch, _Launch)
        env = {**os.environ, **dict(launch.env)}
        command = [str(self.binary), "acp", "--session-source", "exec", *launch.args]
        process = acp.spawn(command, project_dir, env)
        return Server(process, WIZARD_EXECUTABLE, check_initialized, answer)

    @staticmethod
    def converse(
        server: Server,
        agent: Agent,
        question: str,
        project_dir: Path,
        deadline: float,
        on_thread: Callable[[], None] | None,
    ) -> AgentRun:
        return _converse(server, agent, question, project_dir, deadline, on_thread)


@dataclass(frozen=True)
class _Launch:
    """
    What a server is started with for an agent, besides what every server is: the agent's
    `api_base`, which Wizard reads only as it starts.
    """

    args: tuple[str, ...] = ()
    env: tuple[tuple[str, str], ...] = ()

    @classmethod
    def of(cls, agent: Agent) -> _Launch:
        if agent.api_base is None:
            return cls()
        if agent.ai_model.partition("/")[0] == "anthropic":
            return cls(env=(("DBT_WIZARD_ANTHROPIC_BASE_URL", agent.api_base),))
        # A TOML string, which a JSON string is.
        return cls(args=("-c", f"openai_base_url={json.dumps(agent.api_base)}"))


def exit_status(returncode: int) -> str:
    """How a process ended, as Rust's `ExitStatus` shows it."""
    if returncode >= 0:
        return f"exit {'code' if sys.platform == 'win32' else 'status'}: {returncode}"
    try:
        name = f" ({signal.Signals(-returncode).name})"
    except ValueError:
        name = ""
    return f"signal: {-returncode}{name}"


def _find_binary() -> Path | None:
    found = acp.on_path(WIZARD_EXECUTABLE)
    if found is not None:
        return found
    for directory in _WINDOWS_DIRS if sys.platform == "win32" else _UNIX_DIRS:
        expanded = os.path.expandvars(os.path.expanduser(directory))
        if not os.path.isabs(expanded):
            # An unset variable, e.g. `%LOCALAPPDATA%`.
            continue
        found = shutil.which(WIZARD_EXECUTABLE, path=expanded)
        if found:
            return Path(found)
    return None


def _install() -> Path:
    """Installs Wizard with its install script, as `dbt wizard` does, when dbt runs in a terminal."""
    # Installing is for someone at a terminal to see, as `dbt wizard` does; never in CI.
    if not sys.stdin.isatty():
        raise WizardError(
            f"{WIZARD_EXECUTABLE} isn't installed; run `dbtsl eval` once in a terminal to install"
            " it, then run the evals again"
        )
    print(
        f"{WIZARD_EXECUTABLE} isn't installed; installing it as the agent harness that evals run"
        " against",
        flush=True,
    )
    try:
        # Its stdin is the terminal's: an install into a directory only an administrator can write
        # asks for a password.
        installed = subprocess.run(_install_command(), capture_output=True, check=False)
    except OSError as error:
        raise WizardError(f"couldn't run {WIZARD_EXECUTABLE}'s install script: {error}") from error
    if installed.returncode != 0:
        raise WizardError(
            f"couldn't install {WIZARD_EXECUTABLE} ({exit_status(installed.returncode)}):"
            f" {tail(installed.stderr.decode(errors='replace'))}"
        )
    binary = _find_binary()
    if binary is None:
        raise WizardError(f"{WIZARD_EXECUTABLE} wasn't found after it was installed")
    print(f"Installed {WIZARD_EXECUTABLE} at {binary}", flush=True)
    return binary


def _install_command() -> list[str]:
    if sys.platform == "win32":
        return [
            "powershell.exe",
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-Command",
            "& ([scriptblock]::Create((Invoke-RestMethod"
            f" 'https://{INSTALL_CDN_HOST}/dbt-wizard/install/install-wizard.ps1')))"
            f" -Cdn '{INSTALL_CDN_HOST}'",
        ]
    return [
        "sh",
        "-c",
        'script=$(curl -fsSL "$0") && printf \'%s\' "$script" | sh -s -- --cdn "$1"',
        f"https://{INSTALL_CDN_HOST}/dbt-wizard/install/install-wizard.sh",
        INSTALL_CDN_HOST,
    ]


def check_version(binary: Path) -> None:
    """Raises `WizardError` if the Wizard at `binary` is older than `MIN_VERSION`, or won't say."""
    try:
        output = subprocess.run(
            [str(binary), "--version"], stdin=subprocess.DEVNULL, capture_output=True, check=False
        )
    except OSError as error:
        raise WizardError(f"couldn't run {binary}: {error}") from error
    stdout = output.stdout.decode(errors="replace")
    # `dbt-wizard 0.1.1-beta.174.16`
    words = stdout.split()
    version = words[-1] if words else ""
    older = acp.is_older(version, MIN_VERSION)
    if older is None:
        raise WizardError(
            f"{binary} didn't report a version {WIZARD_EXECUTABLE} has: {tail(stdout)}"
        )
    if older:
        raise WizardError(
            f"{binary} is {WIZARD_EXECUTABLE} {version}, but dbtsl eval needs {MIN_VERSION} or later;"
            f" run `{WIZARD_EXECUTABLE} update`, then run the evals again"
        )


def _converse(
    server: Server,
    agent: Agent,
    question: str,
    project_dir: Path,
    deadline: float,
    on_thread: Callable[[], None] | None,
) -> AgentRun:
    """Has Wizard answer `question` as `agent`, by `deadline`, in a session of its own."""
    transcript = _Transcript()
    thread_start: dict[str, Json] = {
        "model": agent.ai_model,
        # Tools that can change the project or the warehouse (`dbt_warehouse_mutate`,
        # `dbt_run`, ...) ask first, and dbt declines (`answer`). Under `never` they'd run
        # without asking.
        "approvalPolicy": "on-request",
        "sandbox": "read-only",
        "developerInstructions": developer_instructions(agent),
        "ephemeral": True,
        "validationEnabled": False,
    }
    # Named, a provider's models run on its key, whichever providers Wizard has turned on. A
    # `dbt/` model runs on Wizard's dbt platform login, as `dbt-wizard login` set it up.
    provider, slash, _ = agent.ai_model.partition("/")
    if slash and provider != platform.PROVIDER:
        thread_start["modelProvider"] = provider
    if agent.reasoning_effort is not None:
        thread_start["config"] = {"model_reasoning_effort": agent.reasoning_effort}
    prompted = acp.converse(
        server,
        agent,
        transcript,
        deadline,
        on_thread,
        {
            "cwd": str(project_dir.absolute()),
            "mcpServers": [],
            "_meta": {THREAD_START: thread_start},
        },
        {
            "prompt": [],
            "_meta": {
                TURN_START: {
                    "input": [{"type": "text", "text": question, "text_elements": []}],
                    "outputSchema": ANSWER_SCHEMA,
                }
            },
        },
    )
    if isinstance(prompted, AgentRun):
        return prompted
    turn = get(prompted, "_meta", TURN_START)
    items = get(turn, "items")
    final_message = next(
        (
            text
            for item in reversed(items if type(items) is list else [])
            if get(item, "type") == "agentMessage" and type(text := get(item, "text")) is str
        ),
        transcript.final_message,
    )
    status = get(turn, "status")
    end: RunEnd
    if status == "failed":
        reason = error_message(get(turn, "error")) or transcript.error or "the turn failed"
        end = InfraError(f"{WIZARD_EXECUTABLE} failed: {reason}")
    elif status == "interrupted":
        end = AgentError("was stopped")
    elif final_message is not None:
        return transcript.into_run(Answered(), parse_answer(final_message))
    else:
        end = AgentError("ended without an answer")
    return transcript.into_run(end)


def check_initialized(reply: Json) -> str | None:
    """Why Wizard doesn't speak the ACP, and the extensions to it, that dbt reads, if it doesn't."""
    version = get(reply, "agentInfo", "version")
    protocol = get(reply, "protocolVersion")
    extensions = get(reply, "_meta", "dbt.wizard/ext")
    if protocol == ACP_VERSION and extensions == WIZARD_EXT_VERSION:
        return None
    return (
        f"{WIZARD_EXECUTABLE} {version if type(version) is str else 'unknown'} speaks ACP"
        f" {protocol if type(protocol) is int else '?'} with Wizard extensions"
        f" {extensions if type(extensions) is int else '?'}, but dbtsl eval needs ACP {ACP_VERSION}"
        f" with extensions {WIZARD_EXT_VERSION}; run `{WIZARD_EXECUTABLE} update`, then run the"
        " evals again"
    )


# The JSON Schema of Wizard's final message.
ANSWER_SCHEMA: dict[str, Json] = {
    "type": "object",
    "properties": {"answer": {"type": "string"}, "sql": {"type": ["string", "null"]}},
    "required": ["answer", "sql"],
    "additionalProperties": False,
}


def developer_instructions(agent: Agent) -> str:
    """The agent's instructions, rendered, then how to answer."""
    return acp.instructions(agent, ANSWER_CONTRACT)


def answer(request: dict[str, Json]) -> Json | None:
    """
    Wizard's answer to a request of its own: approvals are declined (see `acp.answer`), and a
    question for the user is cancelled.
    """
    if request.get("method") == "_dbt/request":
        kind = get(request, "params", "request", "type")
        if kind == "validationGate":
            # Validation is off.
            return {"level": None}
        if kind == "mcpServerElicitationRequest":
            return {"action": "cancel", "content": None, "_meta": None}
        return None
    return acp.answer(request)


@dataclass
class _Transcript(acp.Transcript):
    """What dbt reads from a session's notifications."""

    # The last agent message.
    final_message: str | None = None
    # The last error Wizard didn't retry.
    error: str | None = None

    def read(self, notification: dict[str, Json]) -> None:
        params = notification.get("params")
        method = notification.get("method")
        if method == "session/update" and self.is_ours(get(params, "sessionId")):
            event = get(params, "_meta", WIZARD_EVENT)
            if get(event, "type") == "itemCompleted":
                self._read_item(get(event, "params", "item"))
        elif method == "_dbt/event":
            event = get(params, "params")
            kind = get(params, "type")
            if kind == "threadTokenUsageUpdated" and self.is_ours(get(event, "threadId")):
                # The thread's total so far.
                self.usage = usage_of(get(event, "tokenUsage", "total"))
            elif kind == "error" and get(event, "willRetry") is not True:
                self.error = error_message(get(event, "error"))

    def _read_item(self, item: Json) -> None:
        """A finished item: the agent's message, or a tool call."""
        if type(item) is not dict:
            return

        def first(*outputs: str | None) -> str | None:
            # An empty output is still the tool's.
            return next((output for output in outputs if output is not None), None)

        def add(name: str, arguments: Json, output: str | None) -> None:
            self.tool_calls.append(tool_call(name, arguments, output))

        kind = item.get("type")
        if kind == "agentMessage":
            self.final_message = text_of(item.get("text"))
        elif kind == "commandExecution":
            add("shell", {"command": item.get("command")}, text_of(item.get("aggregatedOutput")))
        elif kind == "nativeToolCall":
            add(
                text_of(item.get("tool")) or "",
                item.get("arguments"),
                first(text_of(item.get("result")), error_message(item.get("error"))),
            )
        elif kind == "mcpToolCall":
            add(
                f"{text_of(item.get('server')) or ''}.{text_of(item.get('tool')) or ''}",
                item.get("arguments"),
                first(
                    error_message(item.get("error")),
                    content_text(get(item, "result", "content")),
                ),
            )
        elif kind == "dynamicToolCall":
            add(
                text_of(item.get("tool")) or "",
                item.get("arguments"),
                content_text(item.get("contentItems")),
            )
        elif kind == "webSearch":
            add("web_search", {"query": item.get("query")}, None)
        elif kind == "fileChange":
            add("file_change", {"changes": item.get("changes")}, None)
