"""Durations, as dbt v2 reads an agent's `timeout` and shows one: with humantime.

humantime 2.3.0's (chronotope/humantime, `src/duration.rs`), the version dbt v2 locks, ported as
written: terms of a whole number, perhaps a fraction, and a unit, with whitespace between any of
them, e.g. `90s`, `1h 30m`, `1h30m` or `1.5h`, in u64 seconds and nanoseconds. A fraction must come
to whole nanoseconds, or whole seconds for an hour or more.
"""

from __future__ import annotations

from dbt_metricflow_sql.evals.rust import is_whitespace


def seconds(text: str) -> float | None:
    """`text`'s seconds, if it's a duration as humantime reads one, else None."""
    try:
        return _Duration(text).parse()
    except _NotADuration:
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

    def parse(self) -> float:
        if self.src == "0":
            return 0.0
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
                elif not is_whitespace(char):
                    raise _NotADuration(off)
                off = self.pos
            start = off
            off = self.pos
            digit = None
            while (char := self.next()) is not None:
                if "0" <= char <= "9":
                    digit = int(char)
                    break
                if is_whitespace(char):
                    break
                if not _is_unit_char(char):
                    raise _NotADuration(off)
                off = self.pos
            self.unit(n, fraction, self.src[start:off])
            if digit is None:
                digit = self.first_digit()
                if digit is None:
                    return self.secs + self.nanos / _NANOS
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
            if not is_whitespace(char):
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
            elif not is_whitespace(char):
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


# Units as Rust's `humantime` shows a duration, in nanoseconds; months and years are its averages.
_DURATION_UNITS = (
    ("year", 31_557_600 * 10**9, True),
    ("month", 2_630_016 * 10**9, True),
    ("day", 86_400 * 10**9, True),
    ("h", 3_600 * 10**9, False),
    ("m", 60 * 10**9, False),
    ("s", 10**9, False),
    ("ms", 10**6, False),
    ("us", 10**3, False),
    ("ns", 1, False),
)


def format_duration(seconds: float) -> str:
    """A duration as dbt v2 shows one (`humantime`): `2s`, `1m 30s`, `300ms`, `2days 1h`."""
    nanos = round(seconds * 10**9)
    parts = []
    for unit, size, plural in _DURATION_UNITS:
        count, nanos = divmod(nanos, size)
        if count:
            parts.append(f"{count}{unit}{'s' if plural and count > 1 else ''}")
    return " ".join(parts) or "0s"
