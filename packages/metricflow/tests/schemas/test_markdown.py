from __future__ import annotations

import logging
from typing import Any

import pytest
from ruamel.yaml import YAML

from metricflow_sql.schemas.markdown import Frontmatter, rewrite_links, split_frontmatter

logger = logging.getLogger(__name__)


def _yaml(text: str) -> Any:
    return YAML(typ="safe").load(text)


def test_split_frontmatter() -> None:
    text = "---\nlabel: Onboarding\nmeta:\n  owner: ops\n---\n# Welcome\n---\nmore"

    assert split_frontmatter(text, _yaml, "a.md") == (
        Frontmatter(label="Onboarding", meta={"owner": "ops"}),
        "# Welcome\n---\nmore",
    )


# Without a closing `---`, the opening one is a thematic break.
@pytest.mark.parametrize(
    "text", ["# Welcome\n---\n", "", "text --- not frontmatter", "---\nlabel: x\n"]
)
def test_split_frontmatter_without_frontmatter(text: str) -> None:
    assert split_frontmatter(text, _yaml, "a.md") == (Frontmatter(), text)


def test_split_frontmatter_that_is_empty() -> None:
    assert split_frontmatter("---\n---\nbody", _yaml, "a.md") == (Frontmatter(), "body")


def test_split_frontmatter_drops_blank_lines_before_the_markdown() -> None:
    text = "---\nlabel: x\n---\n\n\n    code\n"

    assert split_frontmatter(text, _yaml, "a.md") == (Frontmatter(label="x"), "    code\n")


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("---\n- x\n---\n", "frontmatter must be a mapping"),
        ("---\ntitle: x\ntags: []\n---\n", "frontmatter can't set `tags`, `title`"),
        ("---\nlabel: [x]\n---\n", "frontmatter's `label` must be a string"),
        ("---\nmeta: x\n---\n", "frontmatter's `meta` must be a mapping"),
    ],
)
def test_split_frontmatter_rejects_invalid_frontmatter(text: str, message: str) -> None:
    with pytest.raises(ValueError, match=f"`a.md`: {message}"):
        split_frontmatter(text, _yaml, "a.md")


def test_rewrite_links_keeps_their_text_and_title() -> None:
    markdown = (
        '- [a \\] *b* ![i](i.png)](x.md "T \\"q\\"")\n'
        "- [](x.md)\n"
        "- [kept](y.md)\n"
        "> [quoted][x]\n"
        "\n"
        "[x]: x.md\n"
    )

    def rewrite(url: str) -> str | None:
        return "page:x" if url == "x.md" else None

    assert rewrite_links(markdown, rewrite) == (
        '- [a \\] *b* ![i](i.png)](page:x "T \\"q\\"")\n'
        "- [](page:x)\n"
        "- [kept](y.md)\n"
        "> [quoted](page:x)\n"
        "\n"
        "[x]: x.md\n"
    )
