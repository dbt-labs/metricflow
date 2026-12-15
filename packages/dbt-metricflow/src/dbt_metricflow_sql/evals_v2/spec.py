"""
Agents and evals, as dbt keeps them once their entries are read and checked.

Ported from dbt v2's `crates/dbt-eval/src/spec.rs`. The parser builds these from a package's
entries, and everything here has been checked by then: every eval has agents to run on, case and
assertion names are unique where they must be, and every assertion has what its type needs. So,
as in Rust, nothing here checks its fields.

Where dbt v1 differs from v2:
- v2 turns evals on with the beta flag `evals` (`flags.rs`). The v1 plugin has no flags, and
  `dbtsl eval` is opt-in already, so there is none.
- Every agent is `type: base`, as in v2: dbt runs the dbt Wizard CLI headlessly.

The module is imported by `semantics.py` on every `dbt parse`, so it must run on Python 3.9: a
union of types outside an annotation is `Union[...]` or `Optional[...]`, not `X | Y`.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal, Union

from dbt_metricflow_sql.evals_v2._rust import FLOAT, number_text, trim

# The properties-file keys agents and evals are defined under.
AGENTS_KEY = "agents"
EVALS_KEY = "evals"

# How much a reasoning model thinks before it answers. The value as written, which is also
# Wizard's name for it.
ReasoningEffort = Literal["none", "minimal", "low", "medium", "high", "xhigh", "max"]

# How long one trial may take when the agent doesn't say.
DEFAULT_AGENT_TIMEOUT = timedelta(minutes=5)

# How many times each agent answers a case when the eval doesn't say.
DEFAULT_TRIALS = 1


@dataclass(frozen=True)
class Agent:
    """
    Something that answers an eval's questions: an entry under `agents:`.

    Every agent is `type: base`: dbt runs the dbt Wizard CLI headlessly, with this definition's
    model and instructions. The base system prompt is Wizard's own.
    """

    # Unique among the package's agents.
    name: str
    # A model in litellm notation, e.g. `anthropic/claude-sonnet-5`.
    ai_model: str
    # Overrides the provider's endpoint.
    api_base: str | None
    # Total tokens, input plus output, across every model call in one trial. Above 0.
    max_tokens: int | None
    # How much a reasoning model thinks before it answers.
    reasoning_effort: ReasoningEffort | None
    # Appended to Wizard's system prompt. Kept as written: it renders when the eval runs, as a
    # rubric does, so any macro, `var()`, `doc()`, `ref()`, `source()` or `metric()` resolves
    # against the project. It is how an agent gets context from the project.
    instructions: str | None
    # How long one trial may take before dbt stops it.
    timeout: timedelta


@dataclass(frozen=True)
class Eval:
    """
    An eval: questions about one area of the project, each answered by the eval's agents.

    Each eval is one node, `eval.<package>.<name>`.
    """

    # Unique among the package's evals.
    name: str
    description: str | None
    # The agents that answer every case: the ones its `config.agents` names, or every agent of
    # the eval's package. `--agents` runs only the ones it names.
    agents: tuple[Agent, ...]
    # The eval's group, whose owner owns the eval.
    group: str | None
    # The enabled cases, in entry order.
    cases: tuple[Case, ...]


@dataclass(frozen=True)
class Case:
    """One question an eval asks its agents, and how their answers are graded."""

    # Unique within its eval.
    name: str
    question: str
    # How many times each agent answers the question.
    trials: int
    # How many of an agent's trials must pass for it to pass the case, at most `trials`. Every
    # trial happens, however many have passed.
    min_pass_count: int
    # The case's `meta`: its eval's, with its own keys over them.
    meta: Mapping[str, Any]
    tags: tuple[str, ...]
    # The columns the agent's rows must have, in entry order. Agents are told them with the
    # question.
    columns: tuple[Column, ...]
    # The case's assertions, then each column's, in entry order.
    assertions: tuple[Assertion, ...]


@dataclass(frozen=True)
class Column:
    """A column the agent's rows must have."""

    # Unique within its case.
    name: str
    # What the column holds, as agents are told.
    description: str | None


# A classifier's comparison, as `succeed_if` writes it: above, at least, below, at most.
Comparison = Literal[">", ">=", "<", "<="]

# Two-character operators first, so `>=` isn't read as `>` and `=0.8`.
_COMPARISONS: tuple[Comparison, ...] = (">=", "<=", ">", "<")

# Probabilities come rounded, so values within this of a `succeed_if`'s count as equal to it.
_SLACK = 1e-9


@dataclass(frozen=True)
class SucceedIf:
    """A classifier's `succeed_if`: a comparison to a probability, such as `>0.8`."""

    comparison: Comparison
    # Between 0 and 1.
    probability: float

    @classmethod
    def parse(cls, text: str) -> SucceedIf | None:
        """
        Reads `>0.8`, `>=0.8`, `<0.2` or `<=0.2`, with or without a space after the operator.
        None for anything else, or a probability outside 0 to 1.
        """
        text = trim(text)
        comparison = next((c for c in _COMPARISONS if text.startswith(c)), None)
        if comparison is None:
            return None
        number = trim(text[len(comparison) :])
        if not FLOAT.fullmatch(number):
            return None
        probability = float(number)
        return cls(comparison, probability) if 0.0 <= probability <= 1.0 else None

    def holds(self, p: float) -> bool:
        """Whether `p` meets the comparison, counting values within a little slack as equal."""
        if self.comparison == ">":
            return p > self.probability + _SLACK
        if self.comparison == ">=":
            return p + _SLACK >= self.probability
        if self.comparison == "<":
            return p < self.probability - _SLACK
        return p - _SLACK <= self.probability

    def __str__(self) -> str:
        return f"{self.comparison} {number_text(self.probability)}"


# What a classifier's `expect` classes need when the assertion doesn't say: `>=0.8`.
DEFAULT_SUCCEED_IF = SucceedIf(">=", 0.8)


@dataclass(frozen=True)
class DataTest:
    """
    A data test on the rows the agent's answer returns, run on the warehouse as a data test runs
    on a model: each row its SQL returns is a failure.
    """

    # The generic data test it runs as written, the project's or a package's, such as `unique` or
    # `dbt_utils.at_least_one`. None for a test with SQL of its own.
    test: str | None
    # The column it tests, for one of a column's assertions.
    column: str | None
    # Kept as written: it is rendered when it runs, as a model's SQL is, with `{{ this }}` a
    # relation that holds the agent's rows. A generic test's is a call to its macro, with `model`
    # that relation, `column_name` its column and its `arguments`.
    sql: str

    @staticmethod
    def type_name() -> Literal["data_test"]:
        """The assertion's `type`."""
        return "data_test"


@dataclass(frozen=True)
class Classifier:
    """A classifier sorts the answer into one of `classes`."""

    # The question the classifier answers about the trial.
    instructions: str
    # Each class and what it means, in entry order.
    classes: Mapping[str, str]
    # The classes that pass, all among `classes`.
    expect: tuple[str, ...]
    # What the summed probability of the `expect` classes needs for the assertion to pass.
    succeed_if: SucceedIf
    # The classifier model: a TypeSafe Jev model, sent as is, `openai/<model>` for OpenAI's
    # Decisions API, or `parallel/<mode>` for Parallel's.
    model: str

    @staticmethod
    def type_name() -> Literal["classifier"]:
        """The assertion's `type`."""
        return "classifier"


@dataclass(frozen=True)
class LlmJudge:
    """A model grades the answer against written criteria."""

    # A model in litellm notation.
    model: str
    # What a correct answer does. Kept as written: it is rendered when it runs, as a model's SQL
    # is, so any macro, `doc()`, `var()`, `env_var()`, `ref()`, `source()` or `metric()` resolves
    # against the project. It is how a judge gets context from the project.
    rubric: str

    @staticmethod
    def type_name() -> Literal["llm_judge"]:
        """The assertion's `type`."""
        return "llm_judge"


AssertionKind = Union[DataTest, Classifier, LlmJudge]


@dataclass(frozen=True)
class Assertion:
    """One check of an agent's answer to a case."""

    # Unique within its case.
    name: str
    kind: AssertionKind
