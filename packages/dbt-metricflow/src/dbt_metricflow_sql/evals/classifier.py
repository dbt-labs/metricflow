"""`classifier` assertions, graded by TypeSafe Jev, as dbt v2 grades them (`grade/jev.rs`).

Jev answers typed questions about one state with calibrated probabilities
(`POST {api_base}/v1/systemone`), so every classifier on a trial that uses the same model shares one
request. A true/false question is Jev's `noul` type, and any other its `choice`; a schema file
names neither. A classifier passes when the probability of its expected classes meets its
`succeed_if`.
"""

from __future__ import annotations

import http.client
import json
import os
import socket
import threading
import urllib.error
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, cast

from dbt_metricflow_sql.evals.budget import (
    CLASSIFIER_STATE_BYTES,
    CLASSIFIER_TEXT_CHARS,
    CLASSIFIER_TRAJECTORY_BYTES,
    Graded,
    Rows,
    TrialView,
    cap_text,
    compact,
    fit,
    result_json,
    trajectory_json,
)
from dbt_metricflow_sql.evals.display import first_line, status_line
from dbt_metricflow_sql.evals.spec import Classifier

KEY_ENV = "TYPESAFE_API_KEY"
BASE_ENV = "TYPESAFE_API_BASE"
DEFAULT_BASE = "https://api.typesafe.ai"
# How long a request may wait on Jev at a time, in seconds, and how many times it's tried: dbt
# v2's limits.
_TIMEOUT = 60.0
_ATTEMPTS = 4
_FIRST_BACKOFF = 1.0
# An assertion's message once the run is stopped, e.g. with Ctrl-C.
STOPPED = "the evals were stopped"


class ClassifierError(Exception):
    """Jev can't be called, or didn't answer."""


@dataclass(frozen=True)
class Decision:
    """Jev's answer to one question, as each class's probability."""

    probabilities: dict[str, float]

    def probability_of(self, expected: Sequence[str]) -> float:
        # Once each: a class named twice isn't twice as likely.
        return sum(self.probabilities.get(name, 0.0) for name in dict.fromkeys(expected))

    def top(self) -> tuple[str, float] | None:
        # A tie goes to the class last in order, as dbt v2 breaks it.
        ranked = sorted(self.probabilities.items(), reverse=True)
        return max(ranked, key=lambda item: item[1], default=None)


@dataclass(frozen=True)
class Jev:
    base: str
    key: str = field(repr=False)

    @classmethod
    def from_env(cls) -> Jev:
        """Jev, with `TYPESAFE_API_KEY` and, if it's set, `TYPESAFE_API_BASE`."""
        key = os.environ.get(KEY_ENV)
        if not key:
            raise ClassifierError(
                f"classifier assertions need {KEY_ENV} to be set in the environment"
            )
        return cls((os.environ.get(BASE_ENV) or DEFAULT_BASE).rstrip("/"), key)

    def classify(
        self,
        model: str,
        state: dict[str, Any],
        questions: dict[str, Classifier],
        stopped: threading.Event,
    ) -> dict[str, Decision]:
        """Jev's decision on each question, by name, about `state`, unless `stopped` first."""
        body = {
            "model": model,
            "state": state,
            "questions": {name: _question(kind) for name, kind in questions.items()},
        }
        status, text = self._post(compact(body).encode(), stopped)
        if not 200 <= status < 300:
            hint = (
                " (the classifier state is over Jev's input limit; lower the result rows it gets)"
                if "max_tokens_exceeded" in text
                else ""
            )
            raise ClassifierError(f"Jev returned {status_line(status)}: {text.strip()}{hint}")
        return _decisions(text, questions)

    def _post(self, body: bytes, stopped: threading.Event) -> tuple[int, str]:
        """
        The status and body of Jev's reply, trying again, as dbt v2 does, after a rate limit, an
        overloaded or failing server, a timeout or a failure to connect, until `stopped`.
        """
        request = urllib.request.Request(
            f"{self.base}/v1/systemone",
            data=body,
            headers={"Authorization": f"Bearer {self.key}", "Content-Type": "application/json"},
        )
        attempt, backoff = 1, _FIRST_BACKOFF
        while True:
            retry = attempt < _ATTEMPTS
            try:
                with cast(
                    "http.client.HTTPResponse", urllib.request.urlopen(request, timeout=_TIMEOUT)
                ) as response:
                    return response.status, response.read().decode("utf-8", "replace")
            except urllib.error.HTTPError as error:
                with error:
                    status, text = error.code, error.read().decode("utf-8", "replace")
                if not (retry and (status in (429, 529) or 500 <= status <= 599)):
                    return status, text
            except (urllib.error.URLError, socket.timeout) as error:
                if not retry:
                    raise ClassifierError(f"Jev request failed: {error}") from error
            except (OSError, http.client.HTTPException) as error:
                # Anything else, e.g. a reply cut off, isn't tried again, as dbt v2 doesn't.
                raise ClassifierError(f"Jev request failed: {error}") from error
            if stopped.wait(backoff):
                raise ClassifierError(STOPPED)
            attempt, backoff = attempt + 1, backoff * 2


def grade(
    jev: Jev,
    trial: TrialView,
    assertions: Sequence[tuple[str, Classifier]],
    stopped: threading.Event,
) -> list[Graded]:
    """
    Grades `assertions`, by name, on `trial`, in their order: one request to each model, and none
    once `stopped`.
    """
    trial_state, cut = state(trial)
    by_model: dict[str, dict[str, Classifier]] = {}
    for name, kind in assertions:
        by_model.setdefault(kind.model, {})[name] = kind
    graded: dict[str, Graded] = {}
    for model, questions in by_model.items():
        if stopped.is_set():
            graded.update((name, Graded(None, STOPPED)) for name in questions)
            continue
        try:
            decisions = jev.classify(model, trial_state, questions, stopped)
        except ClassifierError as error:
            graded.update((name, Graded(None, first_line(str(error)))) for name in questions)
            continue
        graded.update(
            (name, _graded(kind, decisions[name], cut)) for name, kind in questions.items()
        )
    return [graded[name] for name, _ in assertions]


def state(trial: TrialView) -> tuple[dict[str, Any], list[str]]:
    """
    What Jev sees of `trial`, and what its budget cut: the trajectory within its own budget, then
    the outcome, with as many rows as fit the rest.
    """
    cut: list[str] = []
    question = cap_text(trial.question, CLASSIFIER_TEXT_CHARS, "question", cut)
    trajectory = trajectory_json(trial.trajectory, CLASSIFIER_TRAJECTORY_BYTES, cut)
    answer = cap_text(trial.answer, CLASSIFIER_TEXT_CHARS, "answer", cut)
    sql = None if trial.sql is None else cap_text(trial.sql, CLASSIFIER_TEXT_CHARS, "sql", cut)

    def build(rows: int, cut: list[str]) -> dict[str, Any]:
        return {
            "question": question,
            "trajectory": trajectory,
            "answer": answer,
            "sql": sql,
            "result": result_json(trial.result, rows, cut),
        }

    available = len(trial.result.rows) if isinstance(trial.result, Rows) else 0
    rows, _ = fit(CLASSIFIER_STATE_BYTES, available, lambda rows: build(rows, []))
    return build(rows, cut), cut


def _graded(kind: Classifier, decision: Decision, cut: list[str]) -> Graded:
    p = decision.probability_of(kind.expect)
    passed = kind.succeed_if.holds(p)
    expected = " or ".join(kind.expect)
    if passed:
        return Graded(True, f"expected {expected}: p={p:.2f} {kind.succeed_if}", cut)
    top = decision.top()
    shown = f" (top: {top[0]} {top[1]:.2f})" if top else ""
    return Graded(False, f"expected {expected}: p={p:.2f}, not {kind.succeed_if}{shown}", cut)


def _is_binary(kind: Classifier) -> bool:
    return sorted(kind.classes) == ["false", "true"]


def _question(kind: Classifier) -> dict[str, Any]:
    """The question as Jev takes it."""
    question_type = "noul" if _is_binary(kind) else "choice"
    return {"type": question_type, "instructions": kind.instructions, "criteria": kind.classes}


def _decisions(text: str, questions: dict[str, Classifier]) -> dict[str, Decision]:
    try:
        payload = json.loads(text)
    except ValueError as error:
        raise ClassifierError(f"Jev response isn't JSON: {error}") from error
    answers = payload.get("answers") if type(payload) is dict else None
    if type(answers) is not dict:
        raise ClassifierError("Jev response has no answers")
    decisions = {}
    for name, kind in questions.items():
        if name not in answers:
            raise ClassifierError(f"Jev response has no answer for '{name}'")
        answer = answers[name] if type(answers[name]) is dict else {}
        if _is_binary(kind):
            p = _number(answer.get("noul"))
            if p is None:
                raise ClassifierError(f"Jev answer for '{name}' has no noul probability")
            decisions[name] = Decision({"true": p, "false": 1.0 - p})
            continue
        probabilities = answer.get("probabilities")
        if type(probabilities) is not dict:
            raise ClassifierError(f"Jev answer for '{name}' has no probabilities")
        decisions[name] = Decision(
            {
                key: number
                for key, value in probabilities.items()
                if (number := _number(value)) is not None
            }
        )
    return decisions


def _number(value: object) -> float | None:
    """`value` as a probability, if it's a JSON number: true and false aren't."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)
