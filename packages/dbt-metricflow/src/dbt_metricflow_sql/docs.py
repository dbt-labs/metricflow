"""MetricFlow's docs, as the wheel ships them, for `dbtsl docs`: mostly for AI agents.

The wheel ships the docs' `llms-full.txt`, every page as Markdown, which the release build writes
into the package, from packages/metricflow/docs, with `task mfsql:bundle-docs`; it isn't checked in. Each
page starts with its title, as a `# ` heading, and has no other: its sections are `## ` and deeper.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from importlib import resources
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    # Only Python 3.11+ has it, and the plugin supports 3.9.
    from importlib.resources.abc import Traversable

DOCS_FILE = "llms-full.txt"

_FENCE = re.compile(r"^\s*(```|~~~)")
_NOT_A_NAME = re.compile(r"[^a-z0-9]+")


class DocsMissingError(Exception):
    """The package has no docs: an install from source that `task mfsql:bundle-docs` didn't build."""


@dataclass(frozen=True)
class DocsPage:
    title: str
    # The page as Markdown, its title included.
    text: str

    @property
    def name(self) -> str:
        """What `dbtsl docs NAME` calls it, e.g. `concepts`."""
        return _NOT_A_NAME.sub("-", self.title.lower()).strip("-")


def docs_path() -> Traversable:
    return resources.files(__package__).joinpath(DOCS_FILE)


def read_docs() -> str:
    path = docs_path()
    if not path.is_file():
        raise DocsMissingError(
            "this install of dbt-metricflow-sql has no docs: run `task mfsql:bundle-docs` to build them"
        )
    return path.read_text(encoding="utf-8")


def split_pages(text: str) -> tuple[DocsPage, ...]:
    """Splits the docs into pages, at each `# ` heading outside a code block."""
    pages: list[DocsPage] = []
    lines: list[str] = []
    title: str | None = None
    fence: str | None = None
    for line in text.splitlines():
        match = _FENCE.match(line)
        if match:
            if fence is None:
                fence = cast("str", match.group(1))
            elif match.group(1) == fence:
                fence = None
        elif fence is None and line.startswith("# "):
            if title is not None:
                pages.append(DocsPage(title, "\n".join(lines).strip() + "\n"))
            title = line[2:].strip()
            lines = []
        # Anything before the first page, e.g. llms-full.txt's `<SYSTEM>` preamble, is dropped.
        if title is not None:
            lines.append(line)
    if title is not None:
        pages.append(DocsPage(title, "\n".join(lines).strip() + "\n"))
    return tuple(pages)
