"""
Agents and evals as dbt keeps them: dbt v2's `crates/dbt-eval/src/spec.rs`.

The `succeed_if` tests are `parse/tests.rs`'s, with the same inputs. The rest check where Python
would differ from Rust: what it reads as a number or as whitespace, and how it writes a number.
"""

from __future__ import annotations

from datetime import timedelta

import pytest

from dbt_metricflow_sql.evals_v2 import spec
from dbt_metricflow_sql.evals_v2.spec import (
    Classifier,
    Comparison,
    DataTest,
    LlmJudge,
    SucceedIf,
)


def _read(text: str) -> tuple[Comparison, float] | None:
    succeed_if = SucceedIf.parse(text)
    return None if succeed_if is None else (succeed_if.comparison, succeed_if.probability)


# `succeed_if_reads_each_comparison`.
@pytest.mark.parametrize(
    ("text", "read"),
    [
        (">0.8", (">", 0.8)),
        (">=0.8", (">=", 0.8)),
        ("< 0.2", ("<", 0.2)),
        (" <=1 ", ("<=", 1.0)),
    ],
)
def test_succeed_if_reads_each_comparison(text: str, read: tuple[Comparison, float]) -> None:
    assert _read(text) == read


@pytest.mark.parametrize("text", ["0.8", "=0.8", "==0.8", "> ", ">1.5", "<-0.1", "=>0.8", ">0.8x"])
def test_succeed_if_reads_nothing_else(text: str) -> None:
    assert _read(text) is None


# `succeed_if_compares_rounded_probabilities`.
def test_succeed_if_compares_rounded_probabilities() -> None:
    def at(text: str) -> SucceedIf:
        succeed_if = SucceedIf.parse(text)
        assert succeed_if is not None
        return succeed_if

    # 0.1 + 0.7 sums to just under 0.8.
    total = 0.1 + 0.7
    assert total < 0.8
    assert at(">=0.8").holds(total)
    assert not at(">0.8").holds(total)
    assert at("<=0.8").holds(total)
    assert not at("<0.8").holds(total)
    assert at(">0.8").holds(0.81)
    assert at("<0.2").holds(0.19)
    assert not at("<0.2").holds(0.21)


@pytest.mark.parametrize(
    ("text", "read"),
    [
        # Numbers Rust's `f64` parsing reads.
        (">.5", (">", 0.5)),
        (">0.", (">", 0.0)),
        (">5e-1", (">", 0.5)),
        (">+0.5", (">", 0.5)),
        (">=0", (">=", 0.0)),
        # Unicode whitespace Rust's `trim` removes.
        (f"{chr(0x3000)}>={chr(0xA0)}0.8{chr(0x2029)}", (">=", 0.8)),
    ],
)
def test_succeed_if_reads_numbers_and_spaces_as_rust_does(
    text: str, read: tuple[Comparison, float]
) -> None:
    assert _read(text) == read


@pytest.mark.parametrize(
    "text",
    [
        # Python's `float` reads these; Rust reads none, or reads them outside 0 to 1.
        ">0.5_0",
        ">infinity",
        ">inf",
        ">nan",
        ">NaN",
        "> 0x1",
        # Python's `str.isspace` counts `\x1c` to `\x1f`; Rust's `trim` keeps them.
        ">=0.8\x1f",
        "\x1c>=0.8",
    ],
)
def test_succeed_if_reads_nothing_rust_rejects(text: str) -> None:
    assert _read(text) is None


@pytest.mark.parametrize(
    ("succeed_if", "text"),
    [
        (SucceedIf(">=", 0.8), ">= 0.8"),
        (SucceedIf(">=", 1.0), ">= 1"),
        (SucceedIf("<", 0.2), "< 0.2"),
        (SucceedIf(">", 0.00001), "> 0.00001"),
        (SucceedIf("<=", 0.0), "<= 0"),
    ],
)
def test_succeed_if_is_written_as_rust_writes_it(succeed_if: SucceedIf, text: str) -> None:
    assert str(succeed_if) == text


def test_defaults() -> None:
    assert timedelta(minutes=5) == spec.DEFAULT_AGENT_TIMEOUT
    assert spec.DEFAULT_TRIALS == 1
    assert SucceedIf(">=", 0.8) == spec.DEFAULT_SUCCEED_IF
    assert spec.AGENTS_KEY == "agents"
    assert spec.EVALS_KEY == "evals"


def test_each_assertion_kind_has_its_type() -> None:
    kinds: list[spec.AssertionKind] = [
        DataTest(test="unique", column="id", sql="select 1"),
        Classifier(
            instructions="Is it right?",
            classes={"yes": "It is.", "no": "It isn't."},
            expect=("yes",),
            succeed_if=spec.DEFAULT_SUCCEED_IF,
            model="openai/gpt-5",
        ),
        LlmJudge(model="anthropic/claude-sonnet-5", rubric="Counts orders."),
    ]
    assert [kind.type_name() for kind in kinds] == ["data_test", "classifier", "llm_judge"]


def test_specs_are_frozen() -> None:
    column = spec.Column(name="orders", description=None)
    with pytest.raises(AttributeError):
        column.name = "customers"  # ty: ignore[invalid-assignment]
