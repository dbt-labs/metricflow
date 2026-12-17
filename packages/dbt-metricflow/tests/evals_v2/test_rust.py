"""Where Python would read or write text differently from Rust: `evals_v2/_rust.py`."""

from __future__ import annotations

from datetime import timedelta

import pytest

from dbt_metricflow_sql.evals_v2._rust import (
    as_u64,
    duration_text,
    parse_u64,
    split_whitespace,
)


@pytest.mark.parametrize(
    ("duration", "text"),
    [
        (timedelta(0), "0s"),
        (timedelta(seconds=2), "2s"),
        (timedelta(milliseconds=300), "300ms"),
        (timedelta(minutes=90), "1h 30m"),
        (timedelta(minutes=5), "5m"),
        (timedelta(seconds=1, milliseconds=500), "1s 500ms"),
        (timedelta(days=2), "2days"),
        (timedelta(days=1), "1day"),
        (timedelta(microseconds=7), "7us"),
    ],
)
def test_duration_text_matches_humantime(duration: timedelta, text: str) -> None:
    assert duration_text(duration) == text


@pytest.mark.parametrize(
    ("text", "number"),
    [
        ("0", 0),
        ("174", 174),
        ("+5", 5),
        ("007", 7),
        ("18446744073709551615", 2**64 - 1),
        ("18446744073709551616", None),
        ("1_0", None),
        (" 1", None),
        ("1\n", None),
        ("-1", None),
        ("", None),
        ("+", None),
        ("١٢", None),
    ],
)
def test_parse_u64_reads_what_rust_reads(text: str, number: int | None) -> None:
    assert parse_u64(text) == number


@pytest.mark.parametrize(
    ("value", "number"),
    [(1, 1), (0, 0), (-1, None), (True, None), (1.0, None), ("1", None), (None, None)],
)
def test_as_u64_is_serdes(value: object, number: int | None) -> None:
    assert as_u64(value) == number


def test_split_whitespace_keeps_the_separators_python_splits_on() -> None:
    assert split_whitespace(" dbt-wizard\t0.1.1\n") == ["dbt-wizard", "0.1.1"]
    assert split_whitespace("a\x1cb c") == ["a\x1cb", "c"]
    assert split_whitespace("a\u00a0b") == ["a", "b"]
    assert split_whitespace("") == []
