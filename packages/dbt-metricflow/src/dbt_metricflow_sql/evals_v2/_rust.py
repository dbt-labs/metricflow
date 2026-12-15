"""Text as Rust reads and writes it, so checks and messages match dbt v2's."""

from __future__ import annotations

import decimal
import math
import re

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
