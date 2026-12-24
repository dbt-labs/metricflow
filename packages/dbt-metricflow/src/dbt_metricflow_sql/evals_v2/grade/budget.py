"""
Grader input budgets: dbt v2's `crates/dbt-eval/src/grade/budget.rs`.

Graders see the trial's question, its trajectory (the tools the agent called), its answer, SQL and
rows, but trajectories and result sets can be large. Each grader gets a budget; anything cut is
marked in place and reported in the assertion's evidence, so it's visible when a grader saw a
partial view.

Sizes are what Rust measures: `serde_json::Value::to_string().len()`, compact UTF-8 bytes. Rust's
`serde_json` here keeps no insertion order (no `preserve_order` in dbt-eval's build), so objects
come out with sorted keys, and so do ours.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Callable, Union

from dbt_metricflow_sql.evals_v2.wizard.transcript import ToolCall

# Jev accepts about 32k input tokens per request, questions included (Parallel the same per
# question, state included), and numeric rows tokenize at about one token per byte.
CLASSIFIER_STATE_BYTES = 24 * 1024
# Longest question, answer or SQL text in a classifier state.
CLASSIFIER_TEXT_CHARS = 4_000
# Result rows shown to an LLM judge.
JUDGE_ROWS = 100
# The trajectory in a judge's prompt, as JSON.
JUDGE_TRAJECTORY_BYTES = 32 * 1024
# The trajectory in a classifier state, as JSON. Rows fill what the rest of the state leaves.
CLASSIFIER_TRAJECTORY_BYTES = 8 * 1024
# Longest arguments of one tool call in a trajectory, as JSON.
TOOL_ARGUMENTS_CHARS = 2_000
# Longest output of one tool call in a trajectory, before the trajectory's budget shrinks it.
TOOL_OUTPUT_CHARS = 1_500


@dataclass(frozen=True)
class QueryResult:
    """The first rows of the agent's result, as JSON objects."""

    columns: tuple[str, ...]
    rows: tuple[Any, ...]


@dataclass(frozen=True)
class NoSql:
    """The agent submitted no SQL."""


@dataclass(frozen=True)
class Failed:
    """The agent's SQL was rejected or failed to run."""

    error: str


@dataclass(frozen=True)
class Rows:
    """The first rows, and the total row count when known."""

    result: QueryResult
    row_count: int | None = None


# What the agent's query returned, as graders see it.
AgentResult = Union[NoSql, Failed, Rows]


class Truncation:
    """Records what a budget cut."""

    def __init__(self) -> None:
        self.notes: list[str] = []

    def note(self, what: str) -> None:
        self.notes.append(what)

    def is_empty(self) -> bool:
        return not self.notes


def to_json(value: Any) -> str:
    """`value` as `serde_json::Value::to_string` writes it: compact, keys sorted."""
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, sort_keys=True)


def to_json_pretty(value: Any) -> str:
    """`value` as `serde_json::to_string_pretty` writes it."""
    return json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True)


def _json_size(value: Any) -> int:
    """Rust's `value.to_string().len()`: bytes of compact UTF-8 JSON."""
    return len(to_json(value).encode("utf-8"))


def cap_text(text: str, max_chars: int, field: str, cut: Truncation) -> str:
    """Cuts text to `max_chars` characters, marking the cut."""
    length = len(text)
    if length <= max_chars:
        return text
    cut.note(f"{field}: {max_chars} of {length} characters")
    return f"{text[:max_chars]}…truncated, {length - max_chars} more characters"


def result_json(result: AgentResult, max_rows: int, cut: Truncation) -> dict[str, Any]:
    """The agent's result as JSON, with at most `max_rows` rows."""
    if isinstance(result, NoSql):
        return {"status": "no SQL submitted"}
    if isinstance(result, Failed):
        return {"status": "failed to run", "error": result.error}
    rows = result.result.rows
    shown = min(len(rows), max_rows)
    obj: dict[str, Any] = {
        "columns": list(result.result.columns),
        "rows": list(rows[:shown]),
        # dbt keeps the rows in a table to grade them, and a table keeps no order.
        "row_order": "not necessarily the query's: the rows were stored in a table first",
    }
    if result.row_count is not None:
        obj["row_count"] = result.row_count
    total = result.row_count if result.row_count is not None else len(rows)
    if shown < total:
        obj["truncated"] = f"…truncated, {total - shown} more rows"
        cut.note(f"result rows: {shown} of {total}")
    return obj


def trajectory_json(calls: Sequence[ToolCall] | None, max_bytes: int, cut: Truncation) -> Any:
    """
    The tools the agent called, in order, as JSON, within `max_bytes`: a status when they're
    unknown. Every call's tool and arguments come first, so to fit, outputs shrink, then later
    calls go.
    """
    if calls is None:
        return {"status": "unknown: Wizard started no session"}
    total = len(calls)

    def build(output_chars: int, kept: int) -> list[Any]:
        items: list[Any] = [_tool_call_json(call, output_chars) for call in calls[:kept]]
        if kept < total:
            items.append(f"…truncated, {total - kept} more tool calls")
        return items

    output_chars, value = fit_rows(max_bytes, TOOL_OUTPUT_CHARS, lambda n: build(n, total))
    if _json_size(value) <= max_bytes:
        kept = total
    else:
        kept, value = fit_rows(max_bytes, total, lambda n: build(0, n))
    if kept < total:
        output_chars = 0

    kept_calls = calls[:kept]
    arguments_cut = sum(
        1 for call in kept_calls if len(to_json(call.arguments)) > TOOL_ARGUMENTS_CHARS
    )
    if arguments_cut > 0:
        cut.note(
            f"trajectory: {arguments_cut} tool calls' arguments cut to "
            f"{TOOL_ARGUMENTS_CHARS} characters"
        )
    outputs_cut = sum(
        1 for call in kept_calls if call.output is not None and len(call.output) > output_chars
    )
    if outputs_cut > 0:
        if output_chars == 0:
            cut.note(f"trajectory: {outputs_cut} tool outputs left out")
        else:
            cut.note(f"trajectory: {outputs_cut} tool outputs cut to {output_chars} characters")
    if kept < total:
        cut.note(f"trajectory: {kept} of {total} tool calls")
    return value


def _tool_call_json(call: ToolCall, output_chars: int) -> dict[str, Any]:
    """One tool call, its arguments and output cut to fit."""
    ignored = Truncation()
    text = to_json(call.arguments)
    arguments = (
        cap_text(text, TOOL_ARGUMENTS_CHARS, "", ignored)
        if len(text) > TOOL_ARGUMENTS_CHARS
        else call.arguments
    )
    obj: dict[str, Any] = {"tool": call.name, "arguments": arguments}
    if call.output is not None:
        obj["output"] = cap_text(call.output, output_chars, "", ignored)
    return obj


def fit_rows(max_bytes: int, available: int, build: Callable[[int], Any]) -> tuple[int, Any]:
    """
    Fills result rows until the serialized state reaches `max_bytes`.

    `build` renders the state for a given row limit; rows are added in order until the next one
    would exceed the budget.
    """
    full = build(available)
    if _json_size(full) <= max_bytes:
        return available, full
    # Binary search for the largest row count that fits.
    lo, hi = 0, available
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if _json_size(build(mid)) <= max_bytes:
            lo = mid
        else:
            hi = mid - 1
    return lo, build(lo)
