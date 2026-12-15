"""Loading and overwriting the YAML files that define test cases.

A fixture file is a flat mapping of case name to the parameters for a single
run of a test function::

    table:
      input: |-
        SELECT a FROM memory.main.x
      output: |-
        SELECT x.a AS a FROM memory.main.x AS x

`load_cases` hands each entry to `parametrize` as-is -- the mapping ruamel
loaded, not a wrapper around it -- so a test reads `case["input"]` and any
other key an entry happens to carry. Cases are identified as
``<file stem>/<case name>``, so `pytest -k table` and `pytest -k general`
both select.

Files are named one at a time rather than globbed, because each one is loaded
with the runtime parameters its cases need. Those travel alongside the entry::

    CASES = [
        *load_cases(FIXTURES / "general.yaml"),
        *load_cases(FIXTURES / "jaffle.yaml", catalog="jaffle", db="public"),
    ]

An entry with ``xfail: <reason>`` is a case that isn't supported yet, expected to fail.

Because the entries are live nodes of the loaded documents, a test in overwrite
mode records simply by assigning: ``case["output"] = block(actual)``. At the end
of the session `overwrite_fixtures` dumps the documents back through ruamel's
round-trip loader, so comments, key order, blank lines and the ``|-`` block
scalars all survive; only the assigned values differ.
"""

from __future__ import annotations

import io
import logging
from pathlib import Path
from typing import cast

import pytest
from _pytest.mark.structures import ParameterSet
from ruamel.yaml import YAML
from ruamel.yaml.scalarstring import LiteralScalarString

logger = logging.getLogger(__name__)


_YAML = YAML()
_YAML.preserve_quotes = True
# Keep long fixture text readable without wrapping it.
_YAML.width = 4096

# Every fixture document loaded this session, kept alive so that mutations tests
# make to the entries are still there to dump when the session ends.
_LOADED: dict[Path, dict[str, dict[str, object]] | None] = {}


def load_cases(path: Path, **kwargs: object) -> list[ParameterSet]:
    """Load one fixture file as a `parametrize` argument list of ``(case, params)``."""
    if path not in _LOADED:
        # Load once per file: two modules naming the same file must share one
        # document, or one module's edits would be dumped from a stale copy.
        _LOADED[path] = cast(dict[str, dict[str, object]] | None, _YAML.load(path))
    doc = _LOADED[path]
    if doc is None:
        # An empty file is a fixture set that has been reserved but not written.
        return []
    # Read-only, because every case in the file is handed the same instance.
    return [
        pytest.param(entry, kwargs, id=f"{path.stem}/{name}", marks=_marks(entry))
        for name, entry in doc.items()
    ]


def _marks(entry: dict[str, object]) -> tuple[pytest.MarkDecorator, ...]:
    """
    An entry's `xfail: <reason>` marks a case that isn't supported yet. It's strict, so a case
    that starts passing fails until its `xfail` is removed, e.g. after overwriting its output.
    """
    reason = entry.get("xfail")
    if reason is None:
        return ()
    return (pytest.mark.xfail(reason=str(reason), strict=True),)


def block(text: str) -> str:
    """Preserve multiline fixture text as a YAML block scalar.

    Assigning a bare multi-line `str` would come back out as an escaped quoted
    scalar, which is hard to read; this is the one bit of ceremony an
    overwriting test needs.
    """
    if not text.strip():
        # A blank value has no faithful block form; let ruamel quote it.
        return text
    return cast(str, LiteralScalarString(text))


def overwrite_fixtures() -> None:
    """Dump every loaded fixture file back to disk."""
    for path, doc in sorted(_LOADED.items()):
        if doc is None:
            continue
        buffer = io.StringIO()
        _YAML.dump(doc, buffer)
        # Only touch files that really differ, to keep mtimes and diffs quiet.
        if buffer.getvalue() != path.read_text():
            path.write_text(buffer.getvalue())
