"""Agents and evals, once `dbt_metricflow_sql.evals.parse` has read and checked them.

Everything here has been checked: every eval has agents to run on, case and assertion names are
unique where they must be, and every assertion has what its type needs. dbt v2 (Fusion) reads the
same YAML, in dbt v2's `crates/dbt-eval`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, ClassVar, Literal, Union

# dbt-core requires it; `typing.assert_never` is only on Python 3.11 or later.
from typing_extensions import assert_never

from dbt_metricflow_sql.evals.rust import FLOAT, number_text, trim

# How long one trial may take, in seconds, when the agent doesn't say.
DEFAULT_AGENT_TIMEOUT = 5 * 60.0
# How many times each agent answers a case when the eval doesn't say.
DEFAULT_TRIALS = 1
# How much a reasoning model thinks before it answers, as written.
ReasoningEffort = Literal["none", "minimal", "low", "medium", "high", "xhigh", "max"]
Comparison = Literal[">", ">=", "<", "<="]
# What runs an agent: `base` is dbt Wizard, `claude_code` Claude Code.
AgentType = Literal["base", "claude_code"]
BASE: AgentType = "base"
CLAUDE_CODE: AgentType = "claude_code"
AGENT_TYPES: tuple[AgentType, ...] = (BASE, CLAUDE_CODE)
# The reasoning efforts Claude Code thinks at.
CLAUDE_CODE_EFFORTS: tuple[ReasoningEffort, ...] = ("low", "medium", "high", "xhigh", "max")
# Two-character operators first, so `>=` isn't read as `>` and `=0.8`.
_COMPARISONS: tuple[Comparison, ...] = (">=", "<=", ">", "<")


@dataclass(frozen=True)
class Agent:
    """Something that answers an eval's questions: an entry under `agents:`."""

    name: str
    # In litellm notation, e.g. `anthropic/claude-sonnet-5`.
    ai_model: str
    # How long one trial may take, in seconds.
    timeout: float = DEFAULT_AGENT_TIMEOUT
    # Overrides the provider's endpoint.
    api_base: str | None = None
    # Total tokens, input plus output, across every model call of one trial.
    max_tokens: int | None = None
    reasoning_effort: ReasoningEffort | None = None
    # Added to the agent's system prompt. Kept as written: it renders as the eval runs, so it can
    # name the project's relations, metrics, docs and vars.
    instructions: str | None = None
    # The harness that runs it.
    type: AgentType = BASE


@dataclass(frozen=True)
class Column:
    """A column the agent's rows must have, as agents are told with the question."""

    name: str
    description: str | None = None


@dataclass(frozen=True)
class DataTest:
    """
    A data test on the agent's rows, run on the warehouse as a data test runs on a model: each row
    its SQL returns is a failure.
    """

    TYPE: ClassVar[Literal["data_test"]] = "data_test"

    # Kept as written: it renders as it runs, with `{{ this }}` the relation holding the agent's
    # rows. A generic test's is a call to its macro.
    sql: str
    # The generic test it runs, e.g. `unique` or `dbt_utils.at_least_one`.
    test: str | None = None
    # The column it tests, for a column's assertion.
    column: str | None = None


@dataclass(frozen=True)
class LlmJudge:
    """A model grades the trial against written criteria."""

    TYPE: ClassVar[Literal["llm_judge"]] = "llm_judge"

    # In litellm notation.
    model: str
    # Kept as written: it renders as it runs, which is how a judge gets context from the project.
    rubric: str


@dataclass(frozen=True)
class SucceedIf:
    """What the probability of a classifier's expected classes needs, e.g. `>= 0.8`."""

    comparison: Comparison
    # Between 0 and 1.
    probability: float

    @classmethod
    def parse(cls, text: str) -> SucceedIf | None:
        """`>0.8`, `>=0.8`, `<0.2` or `<=0.2`, with or without a space; else None."""
        text = trim(text)
        comparison = next((c for c in _COMPARISONS if text.startswith(c)), None)
        if comparison is None:
            return None
        number = trim(text[len(comparison) :])
        if not FLOAT.fullmatch(number):
            return None
        probability = float(number)
        return cls(comparison, probability) if 0 <= probability <= 1 else None

    def holds(self, p: float) -> bool:
        """Whether `p` meets it. Probabilities come rounded, so ones a little off count as equal."""
        slack = 1e-9
        if self.comparison == ">":
            return p > self.probability + slack
        if self.comparison == ">=":
            return p + slack >= self.probability
        if self.comparison == "<":
            return p < self.probability - slack
        if self.comparison == "<=":
            return p - slack <= self.probability
        assert_never(self.comparison)

    def __str__(self) -> str:
        return f"{self.comparison} {number_text(self.probability)}"


# What a classifier's expected classes need when it doesn't say.
DEFAULT_SUCCEED_IF = SucceedIf(">=", 0.8)


@dataclass(frozen=True)
class Classifier:
    """TypeSafe Jev sorts the trial into one of `classes`."""

    TYPE: ClassVar[Literal["classifier"]] = "classifier"

    # The question it answers about the trial.
    instructions: str
    # Each class and what it means, in entry order.
    classes: dict[str, str]
    # The classes that pass, all among `classes`.
    expect: list[str]
    # What the expected classes' summed probability needs to pass.
    succeed_if: SucceedIf
    # A TypeSafe Jev model, sent as is.
    model: str


AssertionKind = Union[DataTest, Classifier, LlmJudge]


@dataclass(frozen=True)
class Assertion:
    # Unique within its case.
    name: str
    kind: AssertionKind


@dataclass(frozen=True)
class Case:
    """One question an eval asks its agents, and how their answers are graded."""

    name: str
    question: str
    trials: int
    # How many of an agent's trials must pass for it to pass the case, at most `trials`.
    min_pass_count: int
    # The case's own assertions, then each column's, in entry order.
    assertions: list[Assertion]
    columns: list[Column] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)
    # Its eval's, with its own keys over them.
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Eval:
    """Questions about one area of the project, each answered by the eval's agents."""

    name: str
    # Its `config.agents`, in their order, else every agent of its package, by name.
    agents: list[Agent]
    # Its enabled cases, in entry order.
    cases: list[Case]
    group: str | None = None
