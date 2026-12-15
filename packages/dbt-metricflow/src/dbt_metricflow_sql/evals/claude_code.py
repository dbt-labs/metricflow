"""Claude Code, the harness of `type: claude_code` agents, through its ACP adapter.

`claude-agent-acp` (`@agentclientprotocol/claude-agent-acp`) runs Claude Code as an ACP server, on
the sign-in Claude Code has. Trials share one server, each in a session of its own, which can't
change the project: it runs in Manual mode, whose approvals dbt declines, has no tool that edits,
and runs commands in Claude Code's sandbox, which writes only to a directory of the trial's own,
where dbt's logs and `target/` go too. It reads the project's own Claude Code settings, skills and
CLAUDE.md, but none of the user's, nor their memory, nor the CLAUDE.md or skills of a directory
the project is in, so a trial runs alike whoever runs it and wherever the project is. Its commands
reach the project's semantic layer and warehouse as `dbtsl` does, on the target the evals run on,
but nothing beyond this computer: its sandbox allows no network but localhost, so only a local
warehouse, such as DuckDB's, answers its queries.

The adapter is found on `PATH`, else run with `npx`.
"""

from __future__ import annotations

import os
import re
import shutil
import sys
import tempfile
from collections.abc import Callable, Hashable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

from dbt_metricflow_sql.evals import acp
from dbt_metricflow_sql.evals.acp import (
    ACP_VERSION,
    AgentError,
    AgentRun,
    Answered,
    InfraError,
    Json,
    Result,
    RunEnd,
    Server,
    Usage,
    get,
    text_of,
)
from dbt_metricflow_sql.evals.spec import Agent

ADAPTER_EXECUTABLE = "claude-agent-acp"
ADAPTER_PACKAGE = "@agentclientprotocol/claude-agent-acp"
# The first whose sessions take every option dbt sets; `npx` runs this one.
MIN_ADAPTER_VERSION = "0.116.0"
# The tools a trial has: those that read the project, its skills', and run commands, none that edit
# it or reach the web. Fewer tools also make a shorter prompt, so a quicker trial.
TOOLS = ("Bash", "Read", "Glob", "Grep", "Skill")
# What dbt saves of what it parsed, in a target directory, so its next parse is a partial one.
PARSE_CACHE = "partial_parse.msgpack"
CONTRACT = (
    "You are answering one question about this dbt project's data, without a person to ask. You"
    " can read the project and run commands, but not change the project or the warehouse. The"
    " project's semantic layer defines its metrics, entities and docs: find what the question"
    " needs with `dbtsl search --local <keywords>`, read what you find with"
    " `dbtsl get-objects --local <id>...`, and run semantic SQL with"
    ' `dbtsl query --local "<sql>"`, or see what it compiles to with `dbtsl explain --local`;'
    " `dbtsl docs` explains semantic SQL. When you have the answer, reply with only a JSON object"
    ' and nothing else: {"answer": "<your answer, in words>", "sql": "<the one read-only query'
    ' whose result supports your answer, or null>", "semantic": <true if `sql` is semantic SQL,'
    " which `dbtsl query` runs; false only if it's the warehouse's own SQL>}. Prefer semantic SQL:"
    ' give the query you ran with `dbtsl query`, as you ran it, with `"semantic": true`.'
    " Warehouse SQL must run as is on the project's warehouse: use fully qualified relation names,"
    " and no Jinja."
)
# How a turn that ended without answering says why: dbt sets no turn limit, and a turn it cancels
# has outlived its trial.
_STOPPED = {"max_tokens": "ran out of output tokens", "refusal": "refused to answer"}
# The session's mode: Manual, in which Claude Code asks dbt, which declines, for whatever its
# sandbox doesn't allow. The adapter starts a session in the user's own default mode, or Auto,
# whatever `permissionMode` asks for, and has no `dontAsk` mode.
MODE = "default"


class ClaudeCodeError(Exception):
    """Claude Code can't run evals: its ACP adapter is missing, or its sandbox can't run."""


@dataclass(frozen=True)
class ClaudeCode:
    """The ACP adapter of Claude Code, and how agents' commands reach the project's warehouse."""

    # The adapter's command, e.g. `npx --yes @agentclientprotocol/claude-agent-acp@0.116.0`.
    command: tuple[str, ...]
    # Set in agents' commands, e.g. the profiles directory and target the evals run on.
    env: Mapping[str, str]
    # The project's target directory, whose parse cache each trial starts with.
    target: Path
    name = ADAPTER_EXECUTABLE

    @staticmethod
    def launch(agent: Agent) -> Hashable:
        # Every session sets its own model, effort and instructions.
        return None

    def spawn(self, launch: Hashable, project_dir: Path) -> Server:
        return Server(acp.spawn(self.command, project_dir), ADAPTER_EXECUTABLE, check_initialized)

    def converse(
        self,
        server: Server,
        agent: Agent,
        question: str,
        project_dir: Path,
        deadline: float,
        on_thread: Callable[[], None] | None,
    ) -> AgentRun:
        # Resolved, as the sandbox and Claude Code match paths, e.g. macOS's `/private/var`.
        project_dir = project_dir.resolve()
        # The trial's own directory, the only one its commands write to.
        with tempfile.TemporaryDirectory(prefix="dbt_eval_", ignore_cleanup_errors=True) as tmp:
            scratch = Path(tmp).resolve()
            cache = self.target / PARSE_CACHE
            if cache.is_file():
                # The agent's commands parse the project as the evals did, so only what changed.
                (scratch / "target").mkdir()
                shutil.copy(cache, scratch / "target" / PARSE_CACHE)
            transcript = _Transcript()

            def prepare(conversation: acp.Conversation, session_id: str) -> RunEnd | None:
                moded = conversation.call(
                    "session/set_config_option",
                    {"sessionId": session_id, "configId": "mode", "value": MODE},
                    deadline,
                    transcript,
                )
                if not isinstance(moded, Result):
                    return moded.end(server, agent, answering=False)
                mode = _mode_of(moded.value)
                if mode == MODE:
                    return None
                # Its other modes approve what dbt would decline.
                return InfraError(
                    f"Claude Code ran the session in its {mode or 'unknown'} mode, not its {MODE}"
                    " (Manual) one"
                )

            prompted = acp.converse(
                server,
                agent,
                transcript,
                deadline,
                on_thread,
                {
                    "cwd": str(project_dir),
                    "mcpServers": [],
                    "_meta": {
                        "systemPrompt": {"append": acp.instructions(agent, CONTRACT)},
                        "claudeCode": {"options": self.options(agent, project_dir, scratch)},
                    },
                },
                {"prompt": [{"type": "text", "text": question}]},
                prepare,
            )
            if isinstance(prompted, AgentRun):
                return prompted
            transcript.usage = usage_of(get(prompted, "usage"))
            stop = get(prompted, "stopReason")
            if stop == "end_turn" and transcript.final_message is not None:
                return transcript.into_run(Answered(), acp.parse_answer(transcript.final_message))
            if stop == "end_turn":
                return transcript.into_run(AgentError("ended without an answer"))
            return transcript.into_run(
                AgentError(_STOPPED.get(str(stop), f"ended its turn: {stop}"))
            )

    def options(self, agent: Agent, project_dir: Path, scratch: Path) -> dict[str, Json]:
        """The Agent SDK's options for a trial's session, as the adapter passes them on."""
        options: dict[str, Json] = {
            "model": agent.ai_model.partition("/")[2],
            "allowDangerouslySkipPermissions": False,
            "settingSources": ["project"],
            "tools": list(TOOLS),
            "settings": {
                # Claude Code reads them whatever its setting sources.
                "autoMemoryEnabled": False,
                "claudeMdExcludes": _excluded_memory(project_dir),
                # What `CONTRACT` has the agent run, which Claude Code would otherwise ask about,
                # and dbt decline, when it can't tell a command is safe. Its sandbox still holds.
                "permissions": {
                    "allow": ["Bash(dbtsl:*)"],
                    "deny": [f"Skill({name})" for name in _excluded_skills(project_dir)],
                },
                "sandbox": {
                    "enabled": True,
                    # Unsandboxed, commands could change the project.
                    "failIfUnavailable": True,
                    "autoAllowBashIfSandboxed": True,
                    "allowUnsandboxedCommands": False,
                    "filesystem": {"allowWrite": [str(scratch)], "denyWrite": [str(project_dir)]},
                    # `dbtsl --local` runs its MetricFlow server on this machine.
                    "network": {"allowLocalBinding": True, "allowedDomains": []},
                },
            },
            "env": {
                **self.env,
                # The `dbtsl` that runs the evals.
                "PATH": f"{Path(sys.executable).parent}{os.pathsep}{os.environ.get('PATH', '')}",
                "DBT_LOG_PATH": str(scratch / "logs"),
                "DBT_TARGET_PATH": str(scratch / "target"),
                "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            },
        }
        if agent.reasoning_effort is not None:
            options["effort"] = agent.reasoning_effort
        return options


def _mode_of(reply: Json) -> str | None:
    """The session's mode, as the reply to a change of its config options has it."""
    options = get(reply, "configOptions")
    for option in options if isinstance(options, list) else []:
        if get(option, "id") == "mode":
            return text_of(get(option, "currentValue"))
    return None


def _excluded_memory(project_dir: Path) -> list[Json]:
    """
    The CLAUDE.md and rules files a trial doesn't read, though Claude Code would: the user's own,
    and those of the directories the project is in, such as a repository's that holds it. A trial
    reads the project's own, so it runs alike wherever the project is and whoever runs it. Claude
    Code matches a CLAUDE.md path as written, and rules by glob, so a directory's name is escaped.
    """
    config = _config_dir()
    ancestors = project_dir.resolve().parents
    return [
        str(config / "CLAUDE.md"),
        f"{_glob_escaped(config)}/rules/**",
        *(
            str(directory / name)
            for directory in ancestors
            for name in ("CLAUDE.md", "CLAUDE.local.md", ".claude/CLAUDE.md")
        ),
        *(f"{_glob_escaped(directory)}/.claude/rules/**" for directory in ancestors),
    ]


def _glob_escaped(path: Path) -> str:
    """`path` as a glob that matches only it: its characters that glob matches otherwise escaped."""
    return re.sub(r"[*?{}\[\]()|+!@]", lambda match: "\\" + match.group(), str(path))


def _excluded_skills(project_dir: Path) -> list[str]:
    """
    The skills a trial doesn't use, though Claude Code offers them: those of the directories the
    project is in, as `_excluded_memory` has it, except where the project has its own by the name.
    """
    project = project_dir.resolve()
    own = _skills(project)
    return sorted({name for directory in project.parents for name in _skills(directory)} - own)


def _skills(directory: Path) -> set[str]:
    """The names of the skills in a directory's `.claude/skills`."""
    skills = directory / ".claude" / "skills"
    return {skill.parent.name for skill in skills.glob("*/SKILL.md")}


def _config_dir() -> Path:
    """Where Claude Code keeps the user's own settings and instructions."""
    return Path(os.environ.get("CLAUDE_CONFIG_DIR") or "~/.claude").expanduser()


def locate_adapter() -> tuple[str, ...]:
    """The adapter's command: the one on `PATH`, else `npx` running `MIN_ADAPTER_VERSION`."""
    if sys.platform == "win32":
        # Unsandboxed, its commands could change the project.
        raise ClaudeCodeError(
            "claude_code agents run in Claude Code's sandbox, which Windows hasn't"
        )
    found = acp.on_path(ADAPTER_EXECUTABLE)
    if found is not None:
        return (str(found),)
    npx = acp.on_path("npx")
    if npx is not None:
        return (str(npx), "--yes", f"{ADAPTER_PACKAGE}@{MIN_ADAPTER_VERSION}")
    raise ClaudeCodeError(
        f"claude_code agents run on {ADAPTER_PACKAGE}, which isn't installed; install it with"
        f" `npm install -g {ADAPTER_PACKAGE}`, or Node.js, whose npx runs it, then run the evals"
        " again"
    )


def check_initialized(reply: Json) -> str | None:
    """Why the adapter isn't one dbt can work with, if it isn't."""
    version = text_of(get(reply, "agentInfo", "version")) or "unknown"
    protocol = get(reply, "protocolVersion")
    if protocol == ACP_VERSION and acp.is_older(version, MIN_ADAPTER_VERSION) is False:
        return None
    return (
        f"{ADAPTER_EXECUTABLE} {version} speaks ACP {protocol if type(protocol) is int else '?'},"
        f" but dbtsl eval needs ACP {ACP_VERSION} and {ADAPTER_PACKAGE} {MIN_ADAPTER_VERSION} or"
        f" later; run `npm install -g {ADAPTER_PACKAGE}`, then run the evals again"
    )


def usage_of(usage: Json) -> Usage:
    """From the turn's usage, `{inputTokens, cachedReadTokens, cachedWriteTokens, ...}`."""
    cached = acp.count(usage, "cachedReadTokens")
    total_input = acp.count(usage, "inputTokens") + cached + acp.count(usage, "cachedWriteTokens")
    return Usage(total_input, cached, acp.count(usage, "outputTokens"))


@dataclass
class _Transcript(acp.Transcript):
    """What dbt reads from a session's updates: its tool calls, and the agent's last message."""

    # The calls not yet done, by id: the tool's name and its input so far.
    _calls: dict[str, tuple[str, Json]] = field(default_factory=dict)
    # What the agent has said since its last tool call.
    _message: list[str] = field(default_factory=list)

    @property
    def final_message(self) -> str | None:
        return "".join(self._message).strip() or None

    def read(self, notification: dict[str, Json]) -> None:
        params = notification.get("params")
        if notification.get("method") != "session/update" or not self.is_ours(
            get(params, "sessionId")
        ):
            return
        update = get(params, "update")
        kind = get(update, "sessionUpdate")
        if kind == "agent_message_chunk":
            text = text_of(get(update, "content", "text"))
            if text is not None:
                self._message.append(text)
            return
        call_id = text_of(get(update, "toolCallId"))
        if call_id is None or kind not in ("tool_call", "tool_call_update"):
            return
        if kind == "tool_call":
            # What the agent said before it called a tool isn't its answer.
            self._message.clear()
        name, arguments = self._calls.get(call_id, ("", None))
        name = text_of(get(update, "_meta", "claudeCode", "toolName")) or name
        written = get(update, "rawInput")
        if written:
            arguments = written
        if get(update, "status") in ("completed", "failed"):
            self._calls.pop(call_id, None)
            output = text_of(get(update, "rawOutput"))
            if output is None:
                # `[{"type": "content", "content": {"type": "text", "text": ...}}]`
                items = get(update, "content")
                output = acp.content_text(
                    [get(item, "content") for item in items] if type(items) is list else None
                )
            self.tool_calls.append(acp.tool_call(name, arguments, output))
        else:
            self._calls[call_id] = (name, arguments)
