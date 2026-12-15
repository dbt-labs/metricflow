from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Literal

from sqlglot import exp
from sqlglot.dialects.dialect import NormalizationStrategy
from wenmode import Wenmode
from wenmode.ast import plain_text, walk
from wenmode.nodes import Heading, Root
from wenmode.nodes import Link as MarkdownLink
from wenmode.presets import github

from metricflow_sql.objects.base import BaseObject, Chunk, Id, Link, Prefix
from metricflow_sql.objects.reference import parse_reference
from metricflow_sql.utils.ordered_set import OrderedSet

logger = logging.getLogger(__name__)

# Sections longer than this are split into several chunks, on block boundaries.
MAX_CHUNK_CHARS = 2000

_MARKDOWN = Wenmode(rules=github())


@dataclass(frozen=True)
class Page(BaseObject):
    """
    A markdown wiki page, stored alongside the semantic layer.

    Pages are unique by `name`, which may contain `/` to organize pages hierarchically. Unlike
    the semantic objects, pages aren't in namespaces, so a name may contain `.`, e.g.
    `guides/v1.2`.

    Links to other objects are regular markdown links with a reference as the URL, e.g.
    `[revenue](metric:sales:revenue)` - see `metricflow_sql.objects.reference`.
    """

    name: str
    content: str
    # The fragment's, which its links are written in
    dialect: str
    # The registry's, so links read names as queries do. It's not the page's, so not compared.
    normalization_strategy: NormalizationStrategy = field(compare=False)
    content_type: Literal["text/markdown"] = "text/markdown"

    @property
    def id(self) -> Id:
        return Id(Prefix.PAGE, (exp.to_identifier(self.name, quoted=True),))

    def associations(self) -> OrderedSet[Link]:
        """
        Links to other objects, in order of appearance.

        Inline, reference-style and autolinks all count; links in code spans and blocks
        don't, nor do links that aren't references (e.g. `https:`). Pages aren't in namespaces,
        so a bare name in a reference is in the default one.
        """
        links: OrderedSet[Link] = OrderedSet()
        for node in walk(self._parse()):
            match node:
                case MarkdownLink(url=url):
                    try:
                        target = parse_reference(url, self.dialect, self.normalization_strategy)
                    except ValueError as error:
                        raise ValueError(f"Page '{self.name}': {error}") from error
                    if target is not None:
                        links.add(Link(target=target, label=plain_text(node)))
        return links

    def chunks(self) -> tuple[Chunk, ...]:
        """
        The default name/label/description chunk, then the content split by heading.

        Each chunk's `section` is its heading trail, e.g. `("Setup", "Install")` for text
        under a `###` heading within a `#` heading, skipping the missing `##` level.
        """
        chunks = list(super().chunks())
        section: tuple[str, ...] = ()
        blocks: list[str] = []

        def flush() -> None:
            if blocks:
                chunks.append(Chunk(text="\n\n".join(blocks), section=section))
                blocks.clear()

        for node in self._parse().children:
            match node:
                case Heading(depth=depth):
                    flush()
                    section = (*section[: depth - 1], plain_text(node))  # ty: ignore[unsound-assignment]
                case _:
                    text = plain_text(node)
                    if not text:
                        continue
                    if blocks and sum(map(len, blocks)) + len(text) > MAX_CHUNK_CHARS:
                        flush()
                    blocks.append(text)
        flush()
        return tuple(chunks)

    def _parse(self) -> Root:
        return _MARKDOWN.parse(self.content)
