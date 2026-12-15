"""Text as evals show it: rows as an aligned table, errors on one line, long text cut."""

from __future__ import annotations

import json
from collections.abc import Sequence
from http import HTTPStatus
from typing import Any


def format_table(
    columns: Sequence[str],
    rows: Sequence[Sequence[Any]],
    numeric: Sequence[bool],
    count: int,
) -> str:
    """
    `rows` under `columns`, aligned: `numeric` columns to the right, others to the left, e.g.

        plan | revenue
        -----+--------
        free |    5.00
        (1 row)

    A value of several lines spans as many, the row's other values on its first. The last line
    counts the rows, `count` of them, of which `rows` may be only the first.
    """
    # Each row's cells, as their lines.
    cells = [[_cell(value).split("\n") for value in row] for row in rows]
    widths = [
        max([len(column), *(len(line) for row in cells for line in row[index])])
        for index, column in enumerate(columns)
    ]
    lines = [
        " | ".join(column.ljust(widths[index]) for index, column in enumerate(columns)).rstrip(),
        "-+-".join("-" * width for width in widths),
    ]
    for row_cells in cells:
        for line_index in range(max([1, *(len(cell) for cell in row_cells)])):
            line_cells = [cell[line_index] if line_index < len(cell) else "" for cell in row_cells]
            lines.append(
                " | ".join(
                    line_cells[index].rjust(width)
                    if numeric[index]
                    else line_cells[index].ljust(width)
                    for index, width in enumerate(widths)
                ).rstrip()
            )
    shown = "" if count == len(rows) else f", {len(rows)} shown"
    lines.append(f"({count} row{'' if count == 1 else 's'}{shown})")
    return "\n".join(lines)


def _cell(value: Any) -> str:
    if value is None:
        return "NULL"
    if type(value) in (dict, list):
        return json.dumps(value)
    return str(value)


def one_line(error: BaseException) -> str:
    """An error's message on one line, as dbt's has it without its prefix, e.g. `Runtime Error`."""
    text = getattr(error, "msg", None) or str(error)
    return " ".join(str(text).split()) or type(error).__name__


def first_line(text: str) -> str:
    return text.splitlines()[0] if text else text


def truncated(text: str, chars: int, *, ellipsis: str = "…") -> str:
    """`text`, cut to `chars` characters with a marker of what's cut."""
    if len(text) <= chars:
        return text
    return f"{text[:chars]}{ellipsis}truncated, {len(text) - chars} more characters"


def status_line(status: int) -> str:
    """An HTTP status as dbt v2 shows one, e.g. `503 Service Unavailable`."""
    try:
        reason = HTTPStatus(status).phrase
    except ValueError:
        reason = "<unknown status code>"
    return f"{status} {reason}"
