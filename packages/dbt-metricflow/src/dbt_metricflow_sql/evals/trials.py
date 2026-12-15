"""`target/eval_trials.jsonl`: one row per trial of a case by an agent, with everything about it.

Its rows have the columns of dbt v2's `dbt_rt.eval_trials` table: the trial's question, answer,
SQL and a sample of its rows; every assertion's outcome, with a judge's rubric as the judge saw it
and a data test's SQL as it ran; the agent's tool calls, token usage and duration; and its case and
agent's outcome, so a rollup needs no join.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

from dbt_metricflow_sql.evals.budget import Failed, Rows, compact
from dbt_metricflow_sql.evals.display import truncated
from dbt_metricflow_sql.evals.run import CaseResult, EvalResult, TrialResult

FILE_NAME = "eval_trials.jsonl"
# The longest tool output a row keeps.
_TOOL_OUTPUT_CHARS = 4_000


def write(path: Path, invocation_id: str, results: Sequence[EvalResult]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as file:
        for result in results:
            for case in result.cases:
                for trial in case.trials:
                    row = _row(invocation_id, result, case, trial)
                    file.write(compact(row, sort_keys=False))
                    file.write("\n")


def _row(
    invocation_id: str, result: EvalResult, case: CaseResult, trial: TrialResult
) -> dict[str, Any]:
    sample = trial.result
    usage = trial.agent.usage
    # In the order of dbt v2's columns.
    return {
        "invocation_id": invocation_id,
        "started_at": trial.started_at.isoformat(timespec="microseconds").replace("+00:00", "Z"),
        "eval_unique_id": result.parsed.unique_id,
        "eval_name": result.eval.name,
        "case_name": case.case.name,
        "agent_name": case.agent.name,
        "trial_index": trial.trial_index,
        "status": trial.status,
        "reason": trial.reason,
        "case_status": case.status,
        "min_pass_count": case.case.min_pass_count,
        "question": case.case.question,
        "answer": trial.agent.answer,
        "sql": trial.agent.sql,
        "result_row_count": sample.row_count if isinstance(sample, Rows) else None,
        "result_sample": compact(sample.rows) if isinstance(sample, Rows) else None,
        "result_error": sample.error if isinstance(sample, Failed) else None,
        "assertions": [
            {
                "name": assertion.name,
                "type": assertion.kind,
                "status": assertion.status,
                "message": assertion.message,
                "rendered_rubric": assertion.rendered_rubric,
                "rubric": assertion.rubric,
                "test": assertion.test,
                "column_name": assertion.column,
                "sql": assertion.sql,
                "rendered_sql": assertion.rendered_sql,
            }
            for assertion in trial.assertions
        ],
        "tool_calls": [
            {
                "name": call.name,
                "arguments": compact(call.arguments),
                "output": None
                if call.output is None
                else truncated(call.output, _TOOL_OUTPUT_CHARS, ellipsis="..."),
            }
            for call in trial.agent.tool_calls
        ],
        "input_tokens": usage.input_tokens,
        "cached_input_tokens": usage.cached_input_tokens,
        "output_tokens": usage.output_tokens,
        "reasoning_output_tokens": usage.reasoning_output_tokens,
        "duration_ms": int(trial.agent.duration * 1000),
        "ai_model": case.agent.ai_model,
        "wizard_thread_id": trial.agent.thread_id,
        "tags": case.case.tags,
        # In the order it's written, as dbt v2 keeps it.
        "meta": compact(case.case.meta, sort_keys=False) if case.case.meta else None,
        "group_name": result.eval.group,
    }
