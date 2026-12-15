"""Text as Rust and serde read and write it, as dbt v2 (Fusion) does in its checks and messages."""

from __future__ import annotations

import decimal
import math
import re
from typing import Any

# An `f64` as Rust's `parse` reads one, less `inf` and `NaN`: Python's `float` reads `0.5_0` too.
FLOAT = re.compile(r"[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
# Unicode's White_Space, as Rust's `char::is_whitespace` has it: Python's `isspace` adds `\x1c` to
# `\x1f`, which a question may end with and dbt v2 keeps. None is past U+3000.
_WHITESPACE = "".join(
    char for char in map(chr, range(0x3001)) if char.isspace() and not "\x1c" <= char <= "\x1f"
)


def is_whitespace(char: str) -> bool:
    return len(char) == 1 and char in _WHITESPACE


def trim(text: str) -> str:
    """`text` as Rust's `str::trim` leaves it."""
    return text.strip(_WHITESPACE)


def number_text(number: float) -> str:
    """`number` as Rust writes an `f64`: 1 and 0.00001, not 1.0 and 1e-05."""
    if math.isnan(number):
        return "NaN"
    if math.isinf(number):
        return "inf" if number > 0 else "-inf"
    return format(decimal.Decimal(repr(number)), "f").removesuffix(".0")


def debug(text: str) -> str:
    """`text` quoted as Rust's `{:?}` quotes it."""
    escapes = {"\\": "\\\\", '"': '\\"', "\n": "\\n", "\r": "\\r", "\t": "\\t", "\0": "\\0"}
    quoted = (
        escapes.get(char) or (char if char.isprintable() else f"\\u{{{ord(char):x}}}")
        for char in text
    )
    return '"' + "".join(quoted) + '"'


def unexpected(value: Any) -> str:
    """What YAML value `value` is, as serde says what it got instead of what it expected."""
    if value is None:
        return "unit value"
    if type(value) is bool:
        return f"boolean `{'true' if value else 'false'}`"
    if type(value) is int:
        return f"integer `{value}`"
    if type(value) is float:
        text = number_text(value)
        # serde shows a finite float with its point.
        point = "" if "." in text or not math.isfinite(value) else ".0"
        return f"floating point `{text}{point}`"
    if type(value) is str:
        return f"string {debug(value)}"
    if type(value) is list:
        return "sequence"
    if type(value) is dict:
        return "map"
    raise TypeError(f"{type(value).__name__} isn't a YAML value")
