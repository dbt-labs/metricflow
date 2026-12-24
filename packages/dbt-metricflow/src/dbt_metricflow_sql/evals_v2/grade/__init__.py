"""
Model-based grading, `classifier` and `llm_judge` assertions: dbt v2's
`crates/dbt-eval/src/grade/mod.rs`.

Both grade the whole trial: the question, the agent's trajectory (every tool it called, with its
arguments and output), the answer, the agent's SQL and the rows it returns, within an input budget
(`budget`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from dbt_metricflow_sql.evals_v2.grade.budget import AgentResult
from dbt_metricflow_sql.evals_v2.wizard.transcript import ToolCall


@dataclass(frozen=True)
class TrialView:
    """What graders see of one trial."""

    question: str
    # The tools the agent called, in order. None if they're unknown.
    trajectory: Sequence[ToolCall] | None
    answer: str
    sql: str | None
    result: AgentResult


@dataclass(frozen=True)
class Graded:
    """How a model graded one assertion."""

    # None when grading failed. (Rust's `pass`, a keyword here.)
    passed: bool | None
    # Why: the grader's reason, or what went wrong.
    message: str
    # What the input budget cut.
    truncated: tuple[str, ...] = ()

    @classmethod
    def error(cls, message: str) -> Graded:
        return cls(None, message, ())


def first_line(text: str) -> str:
    """`text`'s first line, as Rust's `lines().next().unwrap_or(text)` reads it."""
    first, newline, _ = text.partition("\n")
    return first[:-1] if newline and first.endswith("\r") else first
