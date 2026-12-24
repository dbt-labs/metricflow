"""Text as Rust reads and writes it, so checks and messages match dbt v2's."""

from __future__ import annotations

import decimal
import math
import re
from datetime import timedelta

# An `f64` as Rust's `str::parse` reads one, less `inf`, `infinity` and `NaN`, which no check here
# accepts: Python's `float` also reads `0.5_0` and `infinity`.
FLOAT = re.compile(r"[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")

# Unicode's White_Space, which Rust's `char::is_whitespace` and `str::trim` use. Python's
# `str.isspace` also counts `\x1c` to `\x1f`, which Rust keeps.
WHITESPACE = "".join(
    map(
        chr,
        (
            *range(0x09, 0x0E),
            0x20,
            0x85,
            0xA0,
            0x1680,
            *range(0x2000, 0x200B),
            0x2028,
            0x2029,
            0x202F,
            0x205F,
            0x3000,
        ),
    )
)


def trim(text: str) -> str:
    """`text` as Rust's `str::trim` leaves it."""
    return text.strip(WHITESPACE)


def number_text(number: float) -> str:
    """`number` as Rust's `Display` writes an `f64`: `1` and `0.00001`, not `1.0` and `1e-05`."""
    if math.isnan(number):
        return "NaN"
    if math.isinf(number):
        return "inf" if number > 0 else "-inf"
    # `repr` is the shortest text that reads back as `number`, as Rust's is; `Decimal` writes it
    # without an exponent.
    text = format(decimal.Decimal(repr(number)), "f")
    return text[: -len(".0")] if text.endswith(".0") else text


def debug(text: str) -> str:
    """`text` quoted as Rust's `{:?}` quotes it."""
    escapes = {"\\": "\\\\", '"': '\\"', "\n": "\\n", "\r": "\\r", "\t": "\\t", "\0": "\\0"}
    quoted = (
        escapes.get(char) or (char if char.isprintable() else f"\\u{{{ord(char):x}}}")
        for char in text
    )
    return '"' + "".join(quoted) + '"'


# A `u64`'s bounds.
_U64_MAX = 2**64 - 1

# What Rust's `u64::from_str` reads: an optional `+`, then ASCII digits. Python's `int` also reads
# `1_0`, spaces and non-ASCII digits.
_U64 = re.compile(r"\+?[0-9]+", re.ASCII)


def parse_u64(text: str) -> int | None:
    """`text` as Rust's `u64::from_str` reads it, or `None` if that fails."""
    # `\Z`, not `$`, which would also match before a trailing newline.
    if not re.fullmatch(_U64, text):
        return None
    number = int(text)
    return number if number <= _U64_MAX else None


def as_u64(value: object) -> int | None:
    """`value` as serde's `Value::as_u64` reads it: an integer, not a `bool`, that isn't negative."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if 0 <= value <= _U64_MAX else None


def split_whitespace(text: str) -> list[str]:
    """`text` split as Rust's `str::split_whitespace` does, on `WHITESPACE`."""
    return [part for part in re.split(f"[{re.escape(WHITESPACE)}]+", text) if part]


def duration_text(duration: timedelta) -> str:
    """`duration` as `humantime::format_duration` writes it: `2s`, `300ms`, `1h 30m`, `0s`."""
    seconds = duration.days * 86400 + duration.seconds
    micros = duration.microseconds
    if seconds == 0 and micros == 0:
        return "0s"
    years, rest = divmod(seconds, 31_557_600)
    months, rest = divmod(rest, 2_630_016)
    days, rest = divmod(rest, 86400)
    hours, rest = divmod(rest, 3600)
    minutes, secs = divmod(rest, 60)
    parts = []
    for count, name, plural in (
        (years, "year", True),
        (months, "month", True),
        (days, "day", True),
        (hours, "h", False),
        (minutes, "m", False),
        (secs, "s", False),
        (micros // 1000, "ms", False),
        (micros % 1000, "us", False),
    ):
        if count > 0:
            parts.append(f"{count}{name}{'s' if plural and count > 1 else ''}")
    return " ".join(parts)
