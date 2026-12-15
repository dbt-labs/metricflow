"""`--select` and `--exclude`: dbt's node selection, as dbt v2 selects eval nodes."""

from __future__ import annotations

from typing import Any

import pytest

pytest.importorskip("dbt.cli.main")
from dbt_metricflow_sql.evals import select
from dbt_metricflow_sql.evals.parse import ParsedEval
from dbt_metricflow_sql.evals.spec import Eval


def _eval(
    name: str, path: str, tags: list[str], package: str = "shop", meta: dict[str, Any] | None = None
) -> ParsedEval:
    folders = path.split("/")[1:-1]
    fqn = [package, *folders, name]
    return ParsedEval(Eval(name, [], []), package, path, True, tags, meta or {}, fqn)


EVALS = [
    _eval("revenue", "models/finance/revenue.yml", ["finance"], meta={"owner": "alice", "tier": 2}),
    _eval("order_counts", "models/order_count.yml", ["orders"]),
    _eval("refunds", "models/finance/refunds.yml", ["finance", "slow"], package="billing"),
]


@pytest.mark.parametrize(
    ("selectors", "exclude", "selected"),
    [
        (None, None, ["revenue", "order_counts", "refunds"]),
        (["revenue", "eval.billing.refunds"], None, ["revenue", "refunds"]),
        # dbt reads each value as selectors separated by spaces.
        (["revenue order_counts"], None, ["revenue", "order_counts"]),
        (["revenue, order_counts"], None, ["revenue", "order_counts"]),
        # What an eval depends on, or what depends on it, is never an eval: an eval is selected
        # only directly.
        (
            ["+revenue", "2+order_counts+1", "@refunds"],
            None,
            ["revenue", "order_counts", "refunds"],
        ),
        (["+tag:slow"], None, ["refunds"]),
        (
            ["resource_type:eval", "resource_type:experimental"],
            None,
            ["revenue", "order_counts", "refunds"],
        ),
        (["resource_type:model", "config.materialized:view", "source:shop"], None, []),
        (["tag:finance"], ["tag:slow"], ["revenue"]),
        (["TAG:finance,package:billing", "tag.anything:slow"], None, ["refunds"]),
        # An eval's config is its `enabled`, `tags` and `meta`.
        (["config.tags:slow", "config:tags:slow"], None, ["refunds"]),
        (["config.meta.owner:al*", "config.meta.tier:2"], None, ["revenue"]),
        # Only a value at the end of the whole path: dbt v2 compares the first it finds.
        (["config.meta.owner.name:alice"], None, []),
        (["config.enabled:TRUE"], None, ["revenue", "order_counts", "refunds"]),
        (["column:revenue.amount"], None, ["revenue"]),
        (["package:this"], None, ["revenue", "order_counts"]),
        # Its fqn: its package, the folders under its resource path, and its name.
        (["billing"], None, ["refunds"]),
        (["finance"], None, ["revenue", "refunds"]),
        (["shop.finance.*"], None, ["revenue"]),
        (["fqn:finance.revenue"], None, ["revenue"]),
        (["eval.shop.*"], None, ["revenue", "order_counts"]),
        (["re*"], None, ["revenue", "refunds"]),
        (
            ["path:models/finance", "models/order_count.yml"],
            None,
            ["revenue", "order_counts", "refunds"],
        ),
        (["path:./models/../models/fin*/refunds.yml"], None, ["refunds"]),
        (["path:.", "path:models/..", "path:?"], None, []),
        # Not a path outside Windows, where `\` isn't a separator.
        (["models\\finance"], None, []),
        # Not a glob: `**` is a whole path segment.
        (["re**"], None, []),
        # A glob's character classes: a reversed range matches nothing.
        (
            ["[r]evenue", "[!x]efunds", "[a-Z]*", "[z-a]*", "[!z-a]efunds"],
            None,
            ["revenue", "refunds"],
        ),
        (["[q-s]e*,[!f-]*"], None, ["revenue", "refunds"]),
        (["**/"], None, ["revenue", "order_counts", "refunds"]),
        # Values are split on spaces only.
        (["revenue\torder_counts"], None, []),
        (["file:order_count", "file:revenue.yml"], None, ["revenue", "order_counts"]),
        (None, ["revenue", "tag:orders"], ["refunds"]),
    ],
)
def test_selection(
    selectors: list[str] | None, exclude: list[str] | None, selected: list[str]
) -> None:
    chosen = select.Selection.parse(selectors, exclude).of(EVALS, project="shop")
    assert [parsed.eval.name for parsed in chosen] == selected


def test_a_selection_is_shown_as_dbt_v2_shows_it() -> None:
    """In the warning that it selects nothing."""

    def shown(selectors: list[str] | None) -> str:
        return str(select.Selection.parse(selectors, None))

    assert shown(None) == "resource_type:eval"
    assert shown(["revenue 2+Tag.x:b+", "@a,0+b+1"]) == "fqn:revenue 2+tag.x:b+ @fqn:a,+fqn:b+1"
    assert shown(["column:revenue.amount+"]) == "column:revenue.amount+"
    # Only delimiters select what nothing is named.
    assert shown([",,"]) == "fqn:,,"
    assert shown([""]) == "fqn:"


def test_a_column_selects_its_node_with_a_warning() -> None:
    selection = select.Selection.parse(["column:revenue.amount"], None)
    assert [parsed.eval.name for parsed in selection.of(EVALS, project="shop")] == ["revenue"]
    assert selection.warnings == [
        "Column selectors are unsupported at runtime; use node-level selection instead."
    ]


@pytest.mark.parametrize(
    ("selectors", "exclude", "message"),
    [
        (["tag:none,bogus:x"], None, "Invalid node selector method: `bogus`"),
        (["@"], None, "Invalid selector spec: `@`"),
        (["tag:"], None, "Invalid selector spec: `tag:`"),
        (
            ["@revenue+"],
            None,
            'Invalid selector `@revenue+` - "@" and trailing "+" are incompatible',
        ),
        (["a+b"], None, "Invalid model specifier near: a+b"),
        (["column:revenue."], None, "Invalid selector spec: `column:revenue.`"),
        (["a\nb"], None, "Invalid selector spec: `a\nb`"),
        (["state:modified"], None, "Got a state selector method, but no comparison manifest"),
        # Every value is read before `state:` is refused, as dbt v2 reads its options first.
        (["state:modified", "bogus:x"], None, "Invalid node selector method: `bogus`"),
        (
            ["tag:x"],
            ["state:new @a+"],
            'Invalid selector `@a+` - "@" and trailing "+" are incompatible',
        ),
    ],
)
def test_selectors_dbt_v2_refuses_are_refused(
    selectors: list[str], exclude: list[str] | None, message: str
) -> None:
    with pytest.raises(select.SelectorError) as refused:
        select.Selection.parse(selectors, exclude)
    assert str(refused.value) == message
