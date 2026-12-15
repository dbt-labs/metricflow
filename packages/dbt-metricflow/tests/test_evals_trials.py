"""`target/eval_trials.jsonl`: each trial a row, with the values dbt v2's `eval_trials` has."""

from __future__ import annotations

import datetime
import json
from pathlib import Path

import pytest

pytest.importorskip("dbt.cli.main")
from dbt_metricflow_sql.evals import trials
from dbt_metricflow_sql.evals.acp import AgentRun, Answered, ToolCall, Usage
from dbt_metricflow_sql.evals.budget import Rows
from dbt_metricflow_sql.evals.parse import ParsedEval
from dbt_metricflow_sql.evals.run import (
    AssertionResult,
    CaseResult,
    EvalResult,
    TrialResult,
)
from dbt_metricflow_sql.evals.spec import Agent, Case, Eval


def test_a_trial_is_one_row_with_its_transcript(tmp_path: Path) -> None:
    """
    As dbt v2 writes it: JSON values compact, in UTF-8, with a JSON object's keys sorted and
    `meta`'s as written; long tool output cut; the duration in whole milliseconds.
    """
    agent = Agent("analyst", "openai/gpt-5-mini")
    case = Case(
        "net",
        "What is net revenue?",
        trials=1,
        min_pass_count=1,
        assertions=[],
        tags=["finance"],
        meta={"owner": "ana", "area": {"team": "finance", "board": "rev"}},
    )
    eval = Eval("revenue", [agent], [case], group="finance")
    trial = TrialResult(
        trial_index=0,
        started_at=datetime.datetime(2027, 1, 15, 8, tzinfo=datetime.timezone.utc),
        status="fail",
        reason="assertion 'judged': Gross, not net.",
        agent=AgentRun(
            Answered(),
            answer="425",
            sql="select sum(amount) as revenue from orders",
            usage=Usage(1000, 10, 50, 5),
            tool_calls=[ToolCall("dbt_warehouse", {"sql": "select 1", "limit": 5}, "x" * 4010)],
            thread_id="t1",
            duration=1.2349,
        ),
        result=Rows(["région", "revenue"], [{"région": "Île", "revenue": 425}], 1),
        assertions=[
            AssertionResult(
                "judged",
                "llm_judge",
                "fail",
                "Gross, not net.",
                rubric="Uses {{ metric('net_revenue') }}.",
                rendered_rubric="Uses net_revenue.",
            ),
            AssertionResult(
                "unique_month",
                "data_test",
                "pass",
                test="unique",
                column="month",
                sql='{{ test_unique(model=this, column_name="month") }}',
                rendered_sql='select month from "db"."main"."dbt_eval_inv1_0" group by month',
            ),
        ],
    )
    parsed = ParsedEval(eval, "shop", "models/revenue.yml", True, [], {}, ["shop", "revenue"])
    result = EvalResult(parsed, eval, [CaseResult(case, agent, "fail", [trial])])
    path = tmp_path / "target" / trials.FILE_NAME
    trials.write(path, "inv-1", [result])

    (row,) = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert row["started_at"] == "2027-01-15T08:00:00.000000Z"
    assert (row["eval_unique_id"], row["case_name"], row["group_name"]) == (
        "eval.shop.revenue",
        "net",
        "finance",
    )
    assert (row["status"], row["case_status"], row["min_pass_count"]) == ("fail", "fail", 1)
    assert row["result_sample"] == '[{"revenue":425,"région":"Île"}]'
    assert row["tool_calls"][0]["arguments"] == '{"limit":5,"sql":"select 1"}'
    assert row["tool_calls"][0]["output"] == "x" * 4000 + "...truncated, 10 more characters"
    assert row["meta"] == '{"owner":"ana","area":{"team":"finance","board":"rev"}}'
    assert row["tags"] == ["finance"]
    assert row["duration_ms"] == 1234
    assert (row["input_tokens"], row["reasoning_output_tokens"]) == (1000, 5)
    judged, unique = row["assertions"]
    assert (judged["type"], judged["rubric"], judged["rendered_rubric"]) == (
        "llm_judge",
        "Uses {{ metric('net_revenue') }}.",
        "Uses net_revenue.",
    )
    assert (unique["test"], unique["column_name"], unique["rendered_sql"]) == (
        "unique",
        "month",
        'select month from "db"."main"."dbt_eval_inv1_0" group by month',
    )
