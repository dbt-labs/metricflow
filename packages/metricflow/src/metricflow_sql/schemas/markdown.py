"""
Markdown pages' files: their YAML frontmatter, and their links, rewritten.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from wenmode import Wenmode
from wenmode.ast import walk
from wenmode.nodes import Link
from wenmode.plugins import frontmatter
from wenmode.presets import github

logger = logging.getLogger(__name__)

# With positions, so a link can be replaced in the source it was parsed from.
_MARKDOWN = Wenmode(rules=github(), positions=True)


@dataclass(frozen=True)
class Frontmatter:
    """A markdown file's frontmatter, which sets these fields of its page."""

    name: str | None = None
    label: str | None = None
    description: str | None = None
    meta: dict[str, Any] | None = None


def split_frontmatter(
    text: str, load_yaml: Callable[[str], Any], where: str
) -> tuple[Frontmatter, str]:
    """
    `text`'s frontmatter, and the markdown after it, without the blank lines between them.

    Frontmatter is YAML between `---` lines, at the very start of the file, e.g.
    `---\nlabel: Onboarding\n---\n# Welcome`, as wenmode's frontmatter plugin reads it: without
    a closing `---`, the opening one is markdown, a thematic break. It's parsed by `load_yaml`.
    Without it, the frontmatter is empty and the markdown is all of `text`.

    Raises `ValueError`, naming `where`, for frontmatter that isn't a mapping, or sets anything
    else.
    """
    root = Wenmode(
        rules=github(), plugins=[frontmatter.configure(load=load_yaml)], positions=True
    ).parse(text)
    if root.data is None or "frontmatter" not in root.data:
        return Frontmatter(), text
    first = root.children[0].position if root.children else None
    markdown = text[first.start :] if first is not None else ""
    document = root.data["frontmatter"]
    if document is None:
        return Frontmatter(), markdown
    if type(document) is not dict:
        raise ValueError(f"`{where}`: frontmatter must be a mapping")
    # YAML keys needn't be strings.
    keys: set[Any] = set(document)
    unknown = sorted(keys - {"name", "label", "description", "meta"})
    if unknown:
        raise ValueError(f"`{where}`: frontmatter can't set `{'`, `'.join(map(str, unknown))}`")
    for key in ("name", "label", "description"):
        if document.get(key) is not None and type(document[key]) is not str:
            raise ValueError(f"`{where}`: frontmatter's `{key}` must be a string")
    if document.get("meta") is not None and type(document["meta"]) is not dict:
        raise ValueError(f"`{where}`: frontmatter's `meta` must be a mapping")
    return Frontmatter(
        name=document.get("name"),
        label=document.get("label"),
        description=document.get("description"),
        meta=document.get("meta"),
    ), markdown


def rewrite_links(markdown: str, rewrite: Callable[[str], str | None]) -> str:
    """
    `markdown` with each link's URL replaced by `rewrite(url)`, unless that's None.

    URLs are as the parser reads them: a reference-style link's is its definition's, and they're
    percent-encoded, e.g. `a%20b.md` for `<a b.md>`. A rewritten link is written inline, keeping
    its text and title, e.g. `[guide][g]` becomes `[guide](page:guide)`; definitions are left as
    they are. Images aren't links, nor are links in code.
    """
    replacements: list[tuple[int, int, str]] = []
    for node in walk(_MARKDOWN.parse(markdown)):
        match node:
            case Link(url=url, title=title, position=position) if position is not None:
                new_url = rewrite(url)
                if new_url is None:
                    continue
                children = [child.position for child in node.children if child.position]
                text = markdown[children[0].start : children[-1].end] if children else ""
                replacements.append((position.start, position.end, _link(text, new_url, title)))
    for start, end, replacement in sorted(replacements, reverse=True):
        markdown = markdown[:start] + replacement + markdown[end:]
    return markdown


def _link(text: str, url: str, title: str | None) -> str:
    """An inline link, e.g. `[guide](page:guide "Read me")`."""
    if title is None:
        return f"[{text}]({url})"
    escaped = title.replace("\\", "\\\\").replace('"', '\\"')
    return f'[{text}]({url} "{escaped}")'
