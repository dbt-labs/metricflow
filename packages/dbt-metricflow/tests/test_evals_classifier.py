"""`classifier` assertions, graded by TypeSafe Jev as dbt v2 grades them, against a stand-in Jev."""

from __future__ import annotations

import json
import threading
import time
from typing import Any

import pytest

from dbt_metricflow_sql.evals import budget, classifier
from dbt_metricflow_sql.evals.acp import ToolCall
from dbt_metricflow_sql.evals.spec import Classifier, SucceedIf
from tests.utils import stand_in

ANSWERS = {"true": "It counts every order.", "false": "It doesn't."}
BASIS = {"net": "Net of returns.", "gross": "Before returns.", "unclear": "It doesn't say."}


def _trial(rows: int = 1, width: int = 0) -> budget.TrialView:
    return budget.TrialView(
        question="How many orders are there?",
        trajectory=[ToolCall("dbt_warehouse", {"sql": "select 1"}, "1")],
        answer="3 orders",
        sql="select count(*) as n from orders",
        result=budget.Rows(
            columns=["n"],
            rows=[{"n": n, **({"note": "x" * width} if width else {})} for n in range(rows)],
            row_count=rows,
        ),
    )


def _jev(model: str = "jev-1.13.0", **answers: Any) -> dict[str, Any]:
    return {"model": model, "answers": answers}


def test_assertions_on_one_model_share_a_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Jev answers every question about a trial at once: a true/false one as Jev's `noul`, any
    other as a `choice`. A classifier passes when its expected classes' probability meets
    `succeed_if`.
    """
    monkeypatch.setenv("TYPESAFE_API_KEY", "key")
    assertions = [
        (
            "answers",
            Classifier("Does it count?", ANSWERS, ["true"], SucceedIf(">=", 0.8), "jev-latest"),
        ),
        (
            "basis",
            Classifier("Which basis?", BASIS, ["net", "gross"], SucceedIf(">=", 0.8), "jev-latest"),
        ),
    ]
    reply = _jev(
        answers={"type": "noul", "noul": 0.9},
        basis={"type": "choice", "probabilities": {"net": 0.25, "gross": 0.25, "unclear": 0.5}},
    )
    with stand_in([reply]) as (url, requests):
        monkeypatch.setenv("TYPESAFE_API_BASE", f"{url}/")
        graded = classifier.grade(
            classifier.Jev.from_env(), _trial(), assertions, threading.Event()
        )
    assert [(grade.passed, grade.message) for grade in graded] == [
        (True, "expected true: p=0.90 >= 0.8"),
        (False, "expected net or gross: p=0.50, not >= 0.8 (top: unclear 0.50)"),
    ]
    (request,) = requests
    assert request["path"] == "/v1/systemone"
    assert request["headers"]["Authorization"] == "Bearer key"
    sent = request["body"]
    assert sent["model"] == "jev-latest"
    assert sent["questions"] == {
        "answers": {"type": "noul", "instructions": "Does it count?", "criteria": ANSWERS},
        "basis": {"type": "choice", "instructions": "Which basis?", "criteria": BASIS},
    }
    state = sent["state"]
    assert (state["question"], state["answer"], state["sql"]) == (
        "How many orders are there?",
        "3 orders",
        "select count(*) as n from orders",
    )
    assert state["trajectory"] == [
        {"tool": "dbt_warehouse", "arguments": {"sql": "select 1"}, "output": "1"}
    ]
    assert state["result"]["rows"] == [{"n": 0}]


def test_jev_is_tried_four_times_then_its_errors_are_the_assertions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Rate limits, server errors and refused connections are tried again, four times in all;
    another error is every assertion's error, with its status as dbt v2 shows it.
    """
    monkeypatch.setenv("TYPESAFE_API_KEY", "key")
    monkeypatch.setattr(classifier, "_FIRST_BACKOFF", 0.0)
    counts = [
        (
            "counts",
            Classifier("Does it count?", ANSWERS, ["true"], SucceedIf(">", 0.5), "jev-latest"),
        )
    ]
    ok = _jev(counts={"type": "noul", "noul": 0.6})
    with stand_in([(429, {}), (503, {}), ok]) as (url, requests):
        monkeypatch.setenv("TYPESAFE_API_BASE", url)
        (graded,) = classifier.grade(classifier.Jev.from_env(), _trial(), counts, threading.Event())
    assert (graded.passed, len(requests)) == (True, 3)
    with stand_in([(503, {})] * 5) as (url, requests):
        monkeypatch.setenv("TYPESAFE_API_BASE", url)
        (graded,) = classifier.grade(classifier.Jev.from_env(), _trial(), counts, threading.Event())
    assert (graded.message, len(requests)) == ("Jev returned 503 Service Unavailable: {}", 4)
    monkeypatch.setenv("TYPESAFE_API_BASE", "http://127.0.0.1:9")
    (refused,) = classifier.grade(classifier.Jev.from_env(), _trial(), counts, threading.Event())
    assert refused.passed is None
    assert refused.message.startswith("Jev request failed:")

    too_long = {"detail": "max_tokens_exceeded"}
    with stand_in([(400, too_long), _jev(other={"type": "noul", "noul": 1})]) as (url, requests):
        monkeypatch.setenv("TYPESAFE_API_BASE", url)
        (refused,) = classifier.grade(
            classifier.Jev.from_env(), _trial(), counts, threading.Event()
        )
        (unanswered,) = classifier.grade(
            classifier.Jev.from_env(), _trial(), counts, threading.Event()
        )
    assert refused.passed is None
    assert refused.message == (
        f"Jev returned 400 Bad Request: {json.dumps(too_long)} (the classifier state is over"
        " Jev's input limit; lower the result rows it gets)"
    )
    assert (unanswered.passed, unanswered.message) == (
        None,
        "Jev response has no answer for 'counts'",
    )


def test_a_large_trial_fits_jevs_budget() -> None:
    """
    Rows fill what the rest of the state leaves, measured as dbt v2 measures it, and what's cut is
    reported with the grade.
    """
    wide = budget.Rows(
        [f"c{i}" for i in range(30)],
        [{f"c{i}": n for i in range(30)} for n in range(budget.JUDGE_ROWS)],
        budget.JUDGE_ROWS,
    )
    state, cut = classifier.state(budget.TrialView("q", [], "a", "select", wide))
    size = len(budget.compact(state).encode())
    row = len(budget.compact(wide.rows[-1]).encode())
    assert budget.CLASSIFIER_STATE_BYTES - row < size <= budget.CLASSIFIER_STATE_BYTES
    shown = len(state["result"]["rows"])
    assert cut == [f"result rows: {shown} of {budget.JUDGE_ROWS}"]
    long = budget.TrialView("q" * 5000, None, "a", None, budget.NoSql())
    state, cut = classifier.state(long)
    assert state["trajectory"] == {"status": "unknown: Wizard started no session"}
    assert cut == ["question: 4000 of 5000 characters"]


@pytest.mark.parametrize(
    ("succeed_if", "p", "holds"),
    [
        (">= 0.8", 0.8, True),
        ("> 0.8", 0.8, False),
        ("<0.2", 0.1, True),
        ("<= 0.2", 0.2000000001, True),
    ],
)
def test_succeed_if(succeed_if: str, p: float, holds: bool) -> None:
    """Jev's probabilities come rounded, so one a hair off the threshold counts as equal to it."""
    parsed = SucceedIf.parse(succeed_if)
    assert parsed is not None
    assert parsed.holds(p) is holds


def test_each_model_is_its_own_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    One model's error is only its own assertions'; grades come back in the assertions' order,
    and a class `expect` names twice counts once.
    """
    monkeypatch.setenv("TYPESAFE_API_KEY", "key")
    monkeypatch.setattr(classifier, "_FIRST_BACKOFF", 0.0)
    assertions = [
        ("a1", Classifier("A?", ANSWERS, ["true", "true"], SucceedIf(">=", 0.8), "jev-a")),
        ("b", Classifier("B?", ANSWERS, ["true"], SucceedIf(">=", 0.8), "jev-b")),
        ("a2", Classifier("A2?", ANSWERS, ["false"], SucceedIf(">=", 0.4), "jev-a")),
    ]
    reply = _jev(a1={"type": "noul", "noul": 0.6}, a2={"type": "noul", "noul": 0.6})
    with stand_in([reply, (400, {"detail": "unknown model"})]) as (url, requests):
        monkeypatch.setenv("TYPESAFE_API_BASE", url)
        graded = classifier.grade(
            classifier.Jev.from_env(), _trial(), assertions, threading.Event()
        )
    assert [request["body"]["model"] for request in requests] == ["jev-a", "jev-b"]
    assert [(grade.passed, grade.message) for grade in graded] == [
        (False, "expected true or true: p=0.60, not >= 0.8 (top: true 0.60)"),
        (None, 'Jev returned 400 Bad Request: {"detail": "unknown model"}'),
        (True, "expected false: p=0.40 >= 0.4"),
    ]


def test_a_stopped_run_asks_jev_nothing_more(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Stopped, e.g. with Ctrl-C, while one model's request waits to be tried again, grading ends at
    once: no retry, no other model's request, and every assertion left is stopped.
    """
    monkeypatch.setenv("TYPESAFE_API_KEY", "key")
    monkeypatch.setattr(classifier, "_FIRST_BACKOFF", 60.0)
    assertions = [
        ("a", Classifier("A?", ANSWERS, ["true"], SucceedIf(">=", 0.8), "jev-a")),
        ("b", Classifier("B?", ANSWERS, ["true"], SucceedIf(">=", 0.8), "jev-b")),
    ]
    stopped = threading.Event()
    graded: list[budget.Graded] = []
    with stand_in([(429, {})] * 4) as (url, requests):
        monkeypatch.setenv("TYPESAFE_API_BASE", url)
        jev = classifier.Jev.from_env()
        grading = threading.Thread(
            target=lambda: graded.extend(classifier.grade(jev, _trial(), assertions, stopped))
        )
        grading.start()
        deadline = time.monotonic() + 5
        while not requests and grading.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        stopped.set()
        grading.join(5)
    assert not grading.is_alive()
    assert len(requests) == 1
    assert [(grade.passed, grade.message) for grade in graded] == [
        (None, "the evals were stopped"),
        (None, "the evals were stopped"),
    ]


def test_jev_is_sent_valid_json() -> None:
    """A warehouse's NaN isn't JSON, so it's sent as text, as a decimal's is."""
    data_tests = pytest.importorskip("dbt_metricflow_sql.evals.data_tests")
    rows = budget.Rows(columns=["x"], rows=[{"x": data_tests.json_value(float("nan"))}])
    state, _ = classifier.state(budget.TrialView("q", None, "a", "select", rows))
    json.dumps(state, allow_nan=False)
