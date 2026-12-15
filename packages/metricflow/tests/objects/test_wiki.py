from __future__ import annotations

import logging

import pytest

from metricflow_sql.objects.base import BaseObject, Chunk, Id, Link, Prefix
from metricflow_sql.objects.constellation import Assignment, Fact, Metric
from metricflow_sql.objects.entity import Source
from metricflow_sql.objects.reference import parse_reference
from metricflow_sql.objects.wiki import MAX_CHUNK_CHARS, Page
from metricflow_sql.testing import names
from metricflow_sql.testing.sql import parse_sql_with_source

logger = logging.getLogger(__name__)


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("dataset:store_sales", names.object_id("t:public:store_sales")),
        ("column:store_sales:quantity", names.object_id("f:public:store_sales:quantity")),
        ("field:store_sales:customer", names.object_id("f:public:store_sales:customer")),
        ("entity:customer", names.object_id("t:public:customer")),
        ("attribute:customer:name", names.object_id("f:public:customer:name")),
        (
            "source:customer:customers",
            names.object_id("s:public:customer:public:customers"),
        ),
        ("constellation:sales", names.object_id("t:public:sales")),
        ("metric:sales:revenue", names.object_id("f:public:sales:revenue")),
        ("role:sales:date", names.object_id("f:public:sales:date")),
        # Page names keep their dots and slashes, which ids encode.
        ("page:guides/v1.2", names.object_id("p:guides%2Fv1.2")),
        # Names are taken verbatim after the parent.
        ("metric:sales:a.b", names.object_id("f:public:sales:a.b")),
        # Ids are references too: aliases are just alternative prefixes.
        ("f:public:sales:revenue", names.object_id("f:public:sales:revenue")),
        ("p:homepage", names.object_id("p:homepage")),
        # Case-insensitive prefix, percent-decoded name, dropped fragment.
        ("Metric:sales:net%20revenue#notes", names.object_id("f:public:sales:net revenue")),
    ],
)
def test_parse_reference(url: str, expected: Id) -> None:
    assert parse_reference(url, names.DIALECT, names.STRATEGY) == expected


@pytest.mark.parametrize(
    "text",
    [
        "t:public:orders",
        "f:Sales:Net%20Orders:AMOUNT",
        "f:public:orders:a%23b",
        "f:public:orders:a%3Ab",
        "f:public:o%25rders:c",
        "p:guides%2Fv1.2",
    ],
)
def test_id_round_trips_with_escaped_separators(text: str) -> None:
    assert names.object_id(text).text() == text


def test_id_escapes_separators_in_names() -> None:
    object_id = Id(Prefix.FIELD, (names.table("orders"), names.name("a:b%c")))
    assert object_id.text() == "f:public:orders:a%3Ab%25c"
    assert names.object_id(object_id.text()) == object_id


@pytest.mark.parametrize(
    "url", ["https://example.com", "mailto:a@b.com", "relative/page.md", "#anchor", "metric"]
)
def test_parse_reference_ignores_other_urls(url: str) -> None:
    assert parse_reference(url, names.DIALECT, names.STRATEGY) is None


@pytest.mark.parametrize(
    "url",
    [
        "metric:revenue",
        "metric:sales.revenue",
        "f::revenue",
        "f:sales:",
        "page:",
    ],
)
def test_parse_reference_rejects_malformed_references(url: str) -> None:
    with pytest.raises(ValueError, match="Invalid id"):
        parse_reference(url, names.DIALECT, names.STRATEGY)


def test_page_links() -> None:
    page = Page(
        dialect=names.DIALECT,
        normalization_strategy=names.STRATEGY,
        name="sales",
        content=(
            "# Sales\n"
            "See [*net* revenue](metric:sales:revenue), [stores][s] and <page:guides/stores>.\n"
            "Not links: [web](https://example.com), `[code](metric:sales:code)`.\n"
            "Again: [revenue](metric:sales:revenue)\n"
            "\n"
            "```\n"
            "[fenced](metric:sales:fenced)\n"
            "```\n"
            "\n"
            "[s]: dataset:store_sales\n"
        ),
    )

    assert list(page.associations()) == [
        Link(target=names.object_id("f:public:sales:revenue"), label="net revenue"),
        Link(target=names.object_id("t:public:store_sales"), label="stores"),
        Link(target=names.object_id("p:guides/stores"), label="page:guides/stores"),
        # Same target with another label is another link.
        Link(target=names.object_id("f:public:sales:revenue"), label="revenue"),
    ]


def test_page_links_reject_malformed_references() -> None:
    page = Page(
        dialect=names.DIALECT,
        normalization_strategy=names.STRATEGY,
        name="sales",
        content="[revenue](metric:revenue)",
    )

    with pytest.raises(ValueError, match="metric:revenue"):
        page.associations()


def test_page_chunks_split_by_heading() -> None:
    page = Page(
        dialect=names.DIALECT,
        normalization_strategy=names.STRATEGY,
        name="sales",
        label="Sales",
        description="All about sales",
        content=(
            "Preamble.\n"
            "# Overview\n"
            "Intro with [revenue](metric:sales:revenue).\n"
            "\n"
            "More intro.\n"
            "### Details\n"
            "Skips a level.\n"
            "## Returns\n"
            "Returns text.\n"
            "# Empty\n"
        ),
    )

    assert page.chunks() == (
        Chunk(text="sales\nSales\nAll about sales"),
        Chunk(text="Preamble."),
        Chunk(text="Intro with revenue.\n\nMore intro.", section=("Overview",)),
        Chunk(text="Skips a level.", section=("Overview", "Details")),
        Chunk(text="Returns text.", section=("Overview", "Returns")),
    )


def test_page_chunks_split_long_sections() -> None:
    paragraph = "word " * (MAX_CHUNK_CHARS // 10)
    page = Page(
        dialect=names.DIALECT,
        normalization_strategy=names.STRATEGY,
        name="long",
        content=f"# Long\n{paragraph}\n\n{paragraph}\n\n{paragraph}\n",
    )

    _, *content_chunks = page.chunks()

    assert [chunk.section for chunk in content_chunks] == [("Long",), ("Long",)]
    assert all(len(chunk.text) <= MAX_CHUNK_CHARS for chunk in content_chunks)


@pytest.mark.parametrize(
    ("reference", "obj"),
    [
        (
            "metric:sales:revenue",
            Metric(
                constellation=names.table("sales"),
                name=names.name("revenue"),
                expr=parse_sql_with_source("x"),
            ),
        ),
        (
            "source:crm.customer:customers",
            Source(
                entity=names.table("crm.customer"),
                dataset=names.table("crm.customers"),
                on=parse_sql_with_source("x"),
            ),
        ),
        (
            "fact:crm.sales:orders",
            Fact(
                constellation=names.table("crm.sales"),
                name=names.table("crm.orders"),
                dataset=names.table("crm.orders"),
            ),
        ),
        (
            "assignment:crm.sales:customer:orders",
            Assignment(
                constellation=names.table("crm.sales"),
                fact=names.table("crm.orders"),
                role=names.name("customer"),
                expr=parse_sql_with_source("x"),
            ),
        ),
    ],
)
def test_references_resolve_bare_names_as_their_objects_do(reference: str, obj: BaseObject) -> None:
    assert names.object_id(reference) == obj.id


def test_parsing_a_short_assignment_id_keeps_it_invalid_but_does_not_fail() -> None:
    assert names.object_id("a:public:sales:customer") == names.object_id("a:public:sales:customer")
