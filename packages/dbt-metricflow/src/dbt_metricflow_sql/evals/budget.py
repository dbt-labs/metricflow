"""What graders see of a trial, within their budgets, as dbt v2 shows it (`grade/budget.rs`).

Graders see the trial's question, its trajectory (every tool the agent called, with its arguments
and output), its answer, its SQL and the rows that SQL returns, but trajectories and results can be
large. Each grader has a budget; whatever it cuts is marked in place and reported with the grade, so
it's plain when a grader saw only part of the trial.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, TypeVar, Union

from dbt_metricflow_sql.evals.acp import ToolCall
from dbt_metricflow_sql.evals.display import truncated

T = TypeVar("T")

# Result rows a judge is shown, and the most a classifier is.
JUDGE_ROWS = 100
# The trajectory in a judge's prompt, as JSON.
JUDGE_TRAJECTORY_BYTES = 32 * 1024
# A classifier's whole state, as JSON: Jev takes about 32k tokens a request, questions included,
# and numeric rows take about a token a byte.
CLASSIFIER_STATE_BYTES = 24 * 1024
# The longest question, answer or SQL in a classifier's state.
CLASSIFIER_TEXT_CHARS = 4_000
# The trajectory in a classifier's state, as JSON: rows fill what the rest of the state leaves.
CLASSIFIER_TRAJECTORY_BYTES = 8 * 1024
# The longest arguments of one tool call in a trajectory, as JSON.
TOOL_ARGUMENTS_CHARS = 2_000
# The longest output of one tool call, before the trajectory's budget shrinks it.
TOOL_OUTPUT_CHARS = 1_500


@dataclass(frozen=True)
class NoSql:
    """The agent answered with no SQL."""


@dataclass(frozen=True)
class Failed:
    """The agent's SQL was refused, or failed to run."""

    error: str


@dataclass(frozen=True)
class Rows:
    """The first rows the agent's SQL returns, and how many it returns, if known."""

    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int | None = None


AgentResult = Union[NoSql, Failed, Rows]


@dataclass(frozen=True)
class TrialView:
    """What graders see of one trial."""

    question: str
    # None when the harness started no session, whose updates report it.
    trajectory: Sequence[ToolCall] | None
    answer: str
    sql: str | None
    result: AgentResult


@dataclass(frozen=True)
class Graded:
    # None when grading failed.
    passed: bool | None
    # The judge's reason, or what went wrong.
    message: str
    # What the budget cut.
    truncated: list[str] = field(default_factory=list)


def cap_text(text: str, max_chars: int, name: str, cut: list[str]) -> str:
    """`text`, cut to `max_chars` characters with a marker, noting the cut as `name`'s."""
    if len(text) > max_chars:
        cut.append(f"{name}: {max_chars} of {len(text)} characters")
    return truncated(text, max_chars)


def result_json(result: AgentResult, max_rows: int, cut: list[str]) -> dict[str, Any]:
    """The agent's result, with at most `max_rows` rows."""
    if isinstance(result, NoSql):
        return {"status": "no SQL submitted"}
    if isinstance(result, Failed):
        return {"status": "failed to run", "error": result.error}
    shown = min(len(result.rows), max_rows)
    value: dict[str, Any] = {"columns": result.columns, "rows": result.rows[:shown]}
    # The rows were kept in a table to grade them, and a table keeps no order.
    value["row_order"] = "not necessarily the query's: the rows were stored in a table first"
    if result.row_count is not None:
        value["row_count"] = result.row_count
    total = result.row_count if result.row_count is not None else len(result.rows)
    if shown < total:
        value["truncated"] = f"…truncated, {total - shown} more rows"
        cut.append(f"result rows: {shown} of {total}")
    return value


def trajectory_json(
    calls: Sequence[ToolCall] | None, max_bytes: int, cut: list[str]
) -> dict[str, str] | list[dict[str, Any] | str]:
    """
    The tools the agent called, in order, within `max_bytes` of JSON. Every call's tool and
    arguments come first: to fit, outputs shrink, then later calls go.
    """
    if calls is None:
        return {"status": "unknown: Wizard started no session"}

    def build(output_chars: int, kept: int) -> list[dict[str, Any] | str]:
        listed: list[dict[str, Any] | str] = [
            _tool_use_json(call, output_chars) for call in calls[:kept]
        ]
        if kept < len(calls):
            listed.append(f"…truncated, {len(calls) - kept} more tool calls")
        return listed

    output_chars, value = fit(max_bytes, TOOL_OUTPUT_CHARS, lambda n: build(n, len(calls)))
    kept = len(calls)
    # Too large with no output at all, which is what `fit` found then: later calls go.
    if _size(value) > max_bytes:
        kept, value = fit(max_bytes, len(calls), lambda n: build(0, n))
    kept_calls = calls[:kept]
    arguments_cut = sum(
        1 for call in kept_calls if len(compact(call.arguments)) > TOOL_ARGUMENTS_CHARS
    )
    if arguments_cut:
        cut.append(
            f"trajectory: {arguments_cut} tool calls' arguments cut to {TOOL_ARGUMENTS_CHARS}"
            " characters"
        )
    outputs_cut = sum(
        1 for call in kept_calls if call.output is not None and len(call.output) > output_chars
    )
    if outputs_cut:
        cut.append(
            f"trajectory: {outputs_cut} tool outputs left out"
            if output_chars == 0
            else f"trajectory: {outputs_cut} tool outputs cut to {output_chars} characters"
        )
    if kept < len(calls):
        cut.append(f"trajectory: {kept} of {len(calls)} tool calls")
    return value


def _tool_use_json(call: ToolCall, output_chars: int) -> dict[str, Any]:
    arguments = compact(call.arguments)
    value: dict[str, Any] = {
        "tool": call.name,
        "arguments": (
            truncated(arguments, TOOL_ARGUMENTS_CHARS)
            if len(arguments) > TOOL_ARGUMENTS_CHARS
            else call.arguments
        ),
    }
    if call.output is not None:
        value["output"] = truncated(call.output, output_chars)
    return value


def fit(max_bytes: int, available: int, build: Callable[[int], T]) -> tuple[int, T]:
    """The most of `available` that `build` fits in `max_bytes` of JSON, and what it builds."""
    full = build(available)
    if _size(full) <= max_bytes:
        return available, full
    low, high = 0, available
    while low < high:
        middle = (low + high + 1) // 2
        if _size(build(middle)) <= max_bytes:
            low = middle
        else:
            high = middle - 1
    return low, build(low)


def _size(value: Any) -> int:
    return len(compact(value).encode())


def compact(value: Any, *, sort_keys: bool = True) -> str:
    """
    `value` as dbt v2 writes JSON: compact, in UTF-8 rather than ASCII escapes, which would cost
    non-English text, and, unless it keeps an order of its own, with an object's keys sorted, as
    serde_json's `Value` keeps them.
    """
    # `str` for what YAML parses that JSON lacks, e.g. a date in a case's `meta`.
    return json.dumps(
        value, separators=(",", ":"), ensure_ascii=False, sort_keys=sort_keys, default=str
    )
