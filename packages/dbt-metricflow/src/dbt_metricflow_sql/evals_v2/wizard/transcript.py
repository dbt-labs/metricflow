"""
One trial's result, and what dbt reads from the events of a Wizard session to make it.

Ported from `wizard.rs`: `RunEnd`, `Usage`, `ToolCall`, `AgentRun`, `Transcript`, `parse_answer`
and the helpers they use. JSON is read as serde's `Value` indexing does: `field` gives `None` for a
key that's missing or a value of the wrong type, where Python would raise.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import timedelta
from typing import Any, Union

from dbt_metricflow_sql.evals_v2._rust import as_u64, trim
from dbt_metricflow_sql.evals_v2.wizard.redact import redact, redact_json

# Where a `session/update` carries Wizard's own event.
WIZARD_EVENT = "dbt.wizard/event"

# The name of Wizard's executable, in the messages that name it.
WIZARD_EXECUTABLE = "dbt-wizard"


@dataclass(frozen=True)
class Answered:
    """The agent answered."""


@dataclass(frozen=True)
class AgentError:
    """The agent didn't answer properly: its own failure, graded as a failed trial."""

    message: str


@dataclass(frozen=True)
class InfraError:
    """The trial couldn't happen (Wizard missing or failing, no credentials): not graded."""

    message: str


# How a run ended.
RunEnd = Union[Answered, AgentError, InfraError]


@dataclass(frozen=True)
class Usage:
    """Tokens across every model call in a trial."""

    input_tokens: int = 0
    cached_input_tokens: int = 0
    output_tokens: int = 0
    reasoning_output_tokens: int = 0

    def total(self) -> int:
        """Input plus output, as `max_tokens` counts them."""
        return self.input_tokens + self.output_tokens

    @staticmethod
    def from_wizard(counts: Any) -> Usage:
        """From Wizard's token counts, `{inputTokens, cachedInputTokens, ...}`."""

        def count(key: str) -> int:
            return as_u64(field(counts, key)) or 0

        return Usage(
            input_tokens=count("inputTokens"),
            cached_input_tokens=count("cachedInputTokens"),
            output_tokens=count("outputTokens"),
            reasoning_output_tokens=count("reasoningOutputTokens"),
        )


@dataclass(frozen=True)
class ToolCall:
    """A tool Wizard called during a trial."""

    name: str
    arguments: Any
    # What the tool returned, if Wizard reports it.
    output: str | None = None


@dataclass(frozen=True)
class AgentRun:
    """One run of a wizard agent."""

    end: RunEnd = dataclass_field(default_factory=Answered)
    answer: str | None = None
    # The query the agent says supports its answer.
    sql: str | None = None
    usage: Usage = dataclass_field(default_factory=Usage)
    tool_calls: tuple[ToolCall, ...] = ()
    # Whether `tool_calls` are known: Wizard started a session, whose updates report them.
    tool_calls_read: bool = False
    # The Wizard session (its thread).
    thread_id: str | None = None
    duration: timedelta = timedelta(0)
    # Problems that didn't stop the trial.
    warnings: tuple[str, ...] = ()

    @staticmethod
    def ended(end: RunEnd) -> AgentRun:
        return AgentRun(end=end)


def field(value: Any, *keys: str) -> Any:
    """
    `value[keys[0]][keys[1]]...` as serde's `Value` indexing reads it: `None` where a key is
    missing, or `value` isn't an object.
    """
    for key in keys:
        value = value.get(key) if isinstance(value, dict) else None
    return value


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def _refuse(name: str) -> Any:
    raise ValueError(name)


def strict_loads(text: str) -> Any:
    """`json.loads` as `serde_json::from_str` reads: no `NaN` or `Infinity`."""

    return json.loads(text, parse_constant=_refuse)


def error_message(error: Any) -> str | None:
    """The text of a Wizard error, `{message, additionalDetails}`, or of a plain string."""
    if isinstance(error, str):
        return error
    message = _text(field(error, "message"))
    if message is None:
        return None
    details = _text(field(error, "additionalDetails"))
    return f"{message}: {details}" if details else message


def content_text(items: Any) -> str | None:
    """The text of content items, joined, if there is any."""
    if not isinstance(items, list):
        return None
    texts = [text for text in (_text(field(item, "text")) for item in items) if text is not None]
    return "\n".join(texts) if texts else None


def json_arguments(arguments: Any) -> Any:
    """A tool's arguments: a string that holds JSON is that JSON."""
    if isinstance(arguments, str):
        try:
            return strict_loads(arguments)
        except (ValueError, RecursionError):
            return arguments
    return arguments


class _Object(dict[str, Any]):
    """A JSON object that had one of the answer's keys twice, which serde refuses."""

    duplicate = False


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    keys = [key for key, _ in pairs]
    result = _Object(pairs)
    result.duplicate = any(keys.count(key) > 1 for key in ("answer", "sql"))
    return result


_SURROGATE = re.compile("[\ud800-\udfff]")


_ANSWER_DECODER = json.JSONDecoder(parse_constant=_refuse, object_pairs_hook=_object)


def parse_answer(message: str) -> tuple[str, str | None]:
    """
    The answer and SQL in Wizard's final message: the first JSON object in it that has them,
    alone or within other text. A message that holds none is the answer, with no SQL.
    """
    for match in re.finditer(r"\{", message):
        try:
            found, _ = _ANSWER_DECODER.raw_decode(message, match.start())
        except (ValueError, RecursionError):
            continue
        if not isinstance(found, _Object) or found.duplicate:
            continue
        answer, sql = found.get("answer"), found.get("sql")
        if not isinstance(answer, str) or not (sql is None or isinstance(sql, str)):
            continue
        if _SURROGATE.search(answer) or (sql is not None and _SURROGATE.search(sql)):
            continue
        sql = None if sql is None else trim(sql)
        return answer, (sql or None)
    return trim(message), None


@dataclass
class Transcript:
    """What dbt reads from a session's notifications."""

    session_id: str | None = None
    tool_calls: list[ToolCall] = dataclass_field(default_factory=list)
    usage: Usage = dataclass_field(default_factory=Usage)
    # The last agent message.
    final_message: str | None = None
    # The last error Wizard didn't retry.
    error: str | None = None

    def read(self, notification: Any) -> None:
        params = field(notification, "params")
        method = field(notification, "method")
        if method == "session/update" and self.is_ours(field(params, "sessionId")):
            event = field(params, "_meta", WIZARD_EVENT)
            if field(event, "type") == "itemCompleted":
                self.read_item(field(event, "params", "item"))
        elif method == "_dbt/event":
            event = field(params, "params")
            kind = field(params, "type")
            if kind == "threadTokenUsageUpdated" and self.is_ours(field(event, "threadId")):
                # The thread's total so far.
                self.usage = Usage.from_wizard(field(event, "tokenUsage", "total"))
            elif kind == "error" and field(event, "willRetry") is not True:
                self.error = error_message(field(event, "error"))

    def is_ours(self, id: Any) -> bool:
        """Whether `id` is this trial's session. Wizard's subagents report under their own."""
        return self.session_id is not None and isinstance(id, str) and id == self.session_id

    def read_item(self, item: Any) -> None:
        """A finished item: the agent's message, or a tool call."""

        def tool(name: str, arguments: Any, output: str | None) -> ToolCall:
            return ToolCall(
                name=name,
                arguments=redact_json(json_arguments(arguments)),
                output=None if output is None else redact(output),
            )

        kind = field(item, "type")
        if kind == "agentMessage":
            self.final_message = _text(field(item, "text"))
            return
        if kind == "commandExecution":
            call = tool(
                "shell",
                {"command": field(item, "command")},
                _text(field(item, "aggregatedOutput")),
            )
        elif kind == "nativeToolCall":
            output = _text(field(item, "result"))
            call = tool(
                _text(field(item, "tool")) or "",
                field(item, "arguments"),
                output if output is not None else error_message(field(item, "error")),
            )
        elif kind == "mcpToolCall":
            output = error_message(field(item, "error"))
            call = tool(
                f"{_text(field(item, 'server')) or ''}.{_text(field(item, 'tool')) or ''}",
                field(item, "arguments"),
                output if output is not None else content_text(field(item, "result", "content")),
            )
        elif kind == "dynamicToolCall":
            call = tool(
                _text(field(item, "tool")) or "",
                field(item, "arguments"),
                content_text(field(item, "contentItems")),
            )
        elif kind == "webSearch":
            call = tool("web_search", {"query": field(item, "query")}, None)
        elif kind == "fileChange":
            call = tool("file_change", {"changes": field(item, "changes")}, None)
        else:
            return
        self.tool_calls.append(call)

    def into_run(self, end: RunEnd, answer: str | None = None, sql: str | None = None) -> AgentRun:
        return AgentRun(
            end=end,
            answer=answer,
            sql=sql,
            usage=self.usage,
            tool_calls=tuple(self.tool_calls),
            tool_calls_read=self.session_id is not None,
            thread_id=self.session_id,
        )
