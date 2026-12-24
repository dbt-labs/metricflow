"""
Durations, as dbt v2 reads an agent's `timeout`: with humantime.

A port of humantime 2.3.0's `parse_duration` (chronotope/humantime, `src/duration.rs`), the version
dbt v2 locks: terms of a whole number, perhaps a fraction, and a unit, with whitespace between any
of them, e.g. `90s`, `1h 30m`, `1h30m` or `1.5h`, in u64 seconds and nanoseconds. A fraction must
come to whole nanoseconds, or whole seconds for an hour or more.
"""

from __future__ import annotations

from datetime import timedelta

from dbt_metricflow_sql.evals_v2._rust import WHITESPACE


def parse_duration(text: str) -> timedelta | None:
    """
    `text` as humantime's `parse_duration` reads it, or None if it isn't a duration. `text` is
    taken as it is: the caller trims it, as dbt v2 does.
    """
    try:
        secs, nanos = _Duration(text).parse()
    except _NotADuration:
        return None
    # `timedelta` counts microseconds, so the nanoseconds below one are dropped.
    try:
        return timedelta(seconds=secs, microseconds=nanos // 1000)
    # Longer than `timedelta` holds, which no timeout is.
    except OverflowError:
        return None


class _NotADuration(ValueError):
    pass


_U64 = 2**64
_NANOS = 10**9
# Each unit's seconds or nanoseconds, as humantime has them: a month is 30.44 days, a year 365.25.
_UNITS: dict[str, tuple[int, int]] = {
    **dict.fromkeys(("nanos", "nsec", "ns"), (0, 1)),
    **dict.fromkeys(("usec", "us", "µs"), (0, 1_000)),  # noqa: RUF001 - humantime's micro sign
    **dict.fromkeys(("millis", "msec", "ms"), (0, 1_000_000)),
    **dict.fromkeys(("seconds", "second", "secs", "sec", "s"), (1, 0)),
    **dict.fromkeys(("minutes", "minute", "min", "mins", "m"), (60, 0)),
    **dict.fromkeys(("hours", "hour", "hr", "hrs", "h"), (3_600, 0)),
    **dict.fromkeys(("days", "day", "d"), (86_400, 0)),
    **dict.fromkeys(("weeks", "week", "wk", "wks", "w"), (604_800, 0)),
    **dict.fromkeys(("months", "month", "M"), (2_630_016, 0)),
    **dict.fromkeys(("years", "year", "yr", "yrs", "y"), (31_557_600, 0)),
}


class _Duration:
    """humantime's `Parser`."""

    def __init__(self, src: str) -> None:
        self.src = src
        self.pos = 0
        self.secs = 0
        self.nanos = 0

    def parse(self) -> tuple[int, int]:
        if self.src == "0":
            return 0, 0
        n = self.first_digit()
        if n is None:
            raise _NotADuration("empty")
        while True:
            fraction = None
            off = self.pos
            while (char := self.next()) is not None:
                if "0" <= char <= "9":
                    n = _add(_mul(n, 10), int(char))
                elif _is_unit_char(char):
                    break
                elif char == ".":
                    fraction, off = self.fraction(off)
                    break
                elif char not in WHITESPACE:
                    raise _NotADuration(off)
                off = self.pos
            start = off
            off = self.pos
            digit = None
            while (char := self.next()) is not None:
                if "0" <= char <= "9":
                    digit = int(char)
                    break
                if char in WHITESPACE:
                    break
                if not _is_unit_char(char):
                    raise _NotADuration(off)
                off = self.pos
            self.unit(n, fraction, self.src[start:off])
            if digit is None:
                digit = self.first_digit()
                if digit is None:
                    return self.secs, self.nanos
            n = digit

    def next(self) -> str | None:
        if self.pos == len(self.src):
            return None
        self.pos += 1
        return self.src[self.pos - 1]

    def first_digit(self) -> int | None:
        off = self.pos
        while (char := self.next()) is not None:
            if "0" <= char <= "9":
                return int(char)
            if char not in WHITESPACE:
                raise _NotADuration(off)
        return None

    def fraction(self, off: int) -> tuple[tuple[int, int], int]:
        """The fraction after a point, and where its unit starts."""
        numerator, denominator, zeros = 0, 1, True
        while (char := self.next()) is not None:
            if char == "0":
                denominator = _mul(denominator, 10)
                if not zeros:
                    numerator = _mul(numerator, 10)
            elif "1" <= char <= "9":
                zeros = False
                denominator = _mul(denominator, 10)
                numerator = _add(_mul(numerator, 10), int(char))
            elif _is_unit_char(char):
                break
            elif char not in WHITESPACE:
                raise _NotADuration(off)
            off = self.pos
        # No digits after the point, e.g. `1.h`.
        if denominator == 1:
            raise _NotADuration(off)
        return (numerator, denominator), off

    def unit(self, n: int, fraction: tuple[int, int] | None, unit: str) -> None:
        if unit not in _UNITS:
            raise _NotADuration(unit)
        secs, nanos = _UNITS[unit]
        self.add(_mul(n, secs), _mul(n, nanos))
        if fraction is None:
            return
        numerator, denominator = fraction
        # Less than a nanosecond.
        if nanos == 1:
            raise _NotADuration(unit)
        if secs >= 3_600:
            self.add(_div(_mul(numerator, secs), denominator), 0)
        else:
            self.add(0, _div(_mul(numerator, nanos or secs * _NANOS), denominator))

    def add(self, secs: int, nanos: int) -> None:
        nanos = _add(self.nanos, nanos)
        if nanos > _NANOS:
            secs = _add(secs, nanos // _NANOS)
            nanos %= _NANOS
        secs = _add(self.secs, secs)
        # As `Duration::new` carries a whole second of nanoseconds.
        self.secs, self.nanos = _add(secs, nanos // _NANOS), nanos % _NANOS


def _mul(a: int, b: int) -> int:
    if a * b >= _U64:
        raise _NotADuration("overflow")
    return a * b


def _add(a: int, b: int) -> int:
    if a + b >= _U64:
        raise _NotADuration("overflow")
    return a + b


def _div(a: int, b: int) -> int:
    """`a / b`, if it's whole: humantime refuses what it can't hold exactly."""
    if a % b:
        raise _NotADuration("precision")
    return a // b


def _is_unit_char(char: str) -> bool:
    return "a" <= char <= "z" or "A" <= char <= "Z" or char == "µ"  # noqa: RUF001
