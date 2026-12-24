"""Durations as humantime reads them, for an agent's `timeout`."""

from __future__ import annotations

from datetime import timedelta

import pytest

from dbt_metricflow_sql.evals_v2._duration import parse_duration


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("90s", timedelta(seconds=90)),
        ("10m", timedelta(minutes=10)),
        ("1h", timedelta(hours=1)),
        ("1h 30m", timedelta(hours=1, minutes=30)),
        ("1h30m", timedelta(hours=1, minutes=30)),
        ("2hours", timedelta(hours=2)),
        ("500ms", timedelta(milliseconds=500)),
        ("1.5h", timedelta(hours=1, minutes=30)),
        ("2 days", timedelta(days=2)),
        ("0s", timedelta(0)),
        # The caller trims, as v2 does; a duration made only of whitespace isn't one.
        ("", None),
        ("   ", None),
        ("soon", None),
        ("10", None),
        ("10 parsecs", None),
        ("-5s", None),
        # More than `timedelta` holds.
        ("999999999999999999s", None),
    ],
)
def test_durations(text: str, expected: timedelta | None) -> None:
    assert parse_duration(text) == expected
