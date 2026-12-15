from __future__ import annotations

from collections.abc import Collection
from dataclasses import replace

import pytest
from sqlglot import exp
from sqlglot.errors import SchemaError

from metricflow_sql.objects.base import DEPENDENCY_LINK, Backlink, BaseObject, Id, Link, Path
from metricflow_sql.objects.constellation import (
    Assignment,
    Constellation,
    Fact,
    Import,
    Metric,
    Role,
)
from metricflow_sql.objects.dataset import Calculation, Column, Relationship, Table
from metricflow_sql.objects.entity import Attribute, Entity, KeyColumn, Source
from metricflow_sql.objects.field_selector import Exclude, FieldSelector, Include, IncludeAll
from metricflow_sql.objects.wiki import Page
from metricflow_sql.registry.memory import InMemoryRegistry
from metricflow_sql.registry.operation import Batch, Insert
from metricflow_sql.registry.registry import (
    SearchResults,
)
from metricflow_sql.testing import names
from metricflow_sql.testing.sql import parse_sql_with_source
from metricflow_sql.utils.ordered_set import OrderedSet
from metricflow_sql.utils.sql import UNKNOWN, type_or_unknown


@pytest.mark.parametrize("declared_type", [None, UNKNOWN, exp.DataType.build("ARRAY<INT>")])
def test_type_lookup_returns_independent_ast(declared_type: exp.DataType | None) -> None:
    original = declared_type if declared_type is not None else UNKNOWN
    datatype = type_or_unknown(declared_type)
    another = type_or_unknown(declared_type)

    assert datatype == another == original
    original_nodes = {id(node) for node in original.walk()}
    assert original_nodes.isdisjoint(id(node) for node in datatype.walk())
    assert {id(node) for node in datatype.walk()}.isdisjoint(id(node) for node in another.walk())

    exp.ColumnDef(this=exp.to_identifier("value"), kind=datatype)
    datatype.set("this", exp.DType.TEXT)
    assert original.parent is None
    assert another == original
    assert datatype != original


def test_entity_struct_types_do_not_share_datatype_nodes() -> None:
    registry = names.registry()
    key_type = exp.DataType.build("INT")
    column_type = exp.DataType.build("ARRAY<INT>")
    registry.insert(
        Entity(
            name=names.table("event"),
            key={
                names.name("id"): KeyColumn(datatype=key_type),
                names.name("untyped"): KeyColumn(),
            },
        )
    )
    registry.insert(
        Column(dataset=names.table("events"), name=names.name("values"), datatype=column_type)
    )
    registry.insert(
        Source(entity=names.table("event"), dataset=names.table("events"), on=exp.true())
    )
    registry.insert(
        Attribute(
            entity=names.table("event"),
            name=names.name("values"),
            expr=parse_sql_with_source("events.values"),
        )
    )
    registry.insert(
        Attribute(
            entity=names.table("event"), name=names.name("computed"), expr=exp.Literal.number(1)
        )
    )
    registry.insert(Table(name=names.table("events"), location=exp.to_table("physical_events")))

    first = registry.entity_struct_type(names.table("public.event"))
    second = registry.entity_struct_type(names.table("public.event"))

    assert first == second
    assert key_type.parent is None
    assert column_type.parent is None
    assert UNKNOWN.parent is None
    first_nodes = {id(node) for node in first.walk()}
    assert first_nodes.isdisjoint(id(node) for node in second.walk())
    for original in (key_type, column_type, UNKNOWN):
        assert first_nodes.isdisjoint(id(node) for node in original.walk())
    for root in (first, second):
        for node in root.walk():
            for child in node.iter_expressions():
                assert child.parent is node


REVENUE = names.object_id("f:public:sales:revenue")


MISSING = names.object_id("p:missing")
SALES = names.object_id("p:sales")
RETURNS = names.object_id("p:returns")


def test_get_objects_by_id() -> None:
    registry = names.registry()
    metric = Metric(
        constellation=names.table("sales"),
        name=names.name("revenue"),
        expr=parse_sql_with_source("sales.amount"),
    )
    page = Page(
        dialect=names.DIALECT,
        normalization_strategy=names.STRATEGY,
        name="guides/sales",
        content="# Sales",
    )
    registry.insert(metric)
    registry.insert(page)

    # One entry per distinct id, in order, with None for missing objects.
    assert list(registry.get_objects([page.id, MISSING, REVENUE, page.id]).items()) == [
        (page.id, page),
        (MISSING, None),
        (REVENUE, metric),
    ]
    assert registry.get_objects([]) == {}


def _linked_pages() -> InMemoryRegistry:
    registry = names.registry()
    registry.insert(
        Page(
            dialect=names.DIALECT,
            normalization_strategy=names.STRATEGY,
            name="sales",
            content="[rev](metric:sales:revenue) [ret](page:returns)",
        )
    )
    registry.insert(
        Page(
            dialect=names.DIALECT,
            normalization_strategy=names.STRATEGY,
            name="returns",
            content="[revenue](metric:sales:revenue)",
        )
    )
    return registry


def test_get_links() -> None:
    registry = _linked_pages()

    assert registry.get_links([SALES, RETURNS, MISSING, REVENUE]) == {
        SALES: [Link(target=REVENUE, label="rev"), Link(target=RETURNS, label="ret")],
        RETURNS: [Link(target=REVENUE, label="revenue")],
        # No object, so no links.
        MISSING: [],
        REVENUE: [],
    }


def test_get_backlinks() -> None:
    registry = _linked_pages()
    # Query order must not become backlink order when links are cached lazily.
    registry.get_links([RETURNS, SALES])

    assert registry.get_backlinks([REVENUE, SALES, RETURNS, MISSING]) == {
        # Linked to, though the object doesn't exist. By source, not as the links were added.
        REVENUE: [Backlink(source=RETURNS, label="revenue"), Backlink(source=SALES, label="rev")],
        # An object nothing links to.
        SALES: [],
        RETURNS: [Backlink(source=SALES, label="ret")],
        MISSING: [],
    }


def test_links_filter_by_label_and_type() -> None:
    registry = _linked_pages()

    assert registry.get_backlinks([REVENUE], labels=["rev"]) == {
        REVENUE: [Backlink(source=SALES, label="rev")]
    }
    assert registry.get_links([SALES], types=["Page"]) == {
        SALES: [Link(target=RETURNS, label="ret")]
    }
    # `revenue` isn't defined, so it's of no type.
    assert registry.get_links([SALES, RETURNS], types=["Metric"]) == {SALES: [], RETURNS: []}


def test_reinsert_replaces_backlinks() -> None:
    registry = names.registry()
    registry.insert(
        Page(
            dialect=names.DIALECT,
            normalization_strategy=names.STRATEGY,
            name="sales",
            content="[rev](metric:sales:revenue)",
        )
    )
    assert registry.get_backlinks([REVENUE]) == {REVENUE: [Backlink(source=SALES, label="rev")]}
    registry.insert(
        Page(
            dialect=names.DIALECT,
            normalization_strategy=names.STRATEGY,
            name="sales",
            content="[ret](page:returns)",
        )
    )

    assert registry.get_backlinks([REVENUE, RETURNS]) == {
        REVENUE: [],
        RETURNS: [Backlink(source=SALES, label="ret")],
    }


def test_relationship_replacement_refreshes_consumer_links() -> None:
    registry = names.registry()
    orders = names.table("orders")
    person = names.table("person")
    other_person = names.table("other_person")
    age = Attribute(entity=person, name=names.name("age"), expr=parse_sql_with_source("42"))
    other_age = replace(age, entity=other_person)
    customer = Relationship(dataset=orders, name=names.name("customer"), target=person, key={})
    customer_age = Calculation(
        dataset=orders,
        name=names.name("customer_age"),
        expr=parse_sql_with_source("customer.age"),
    )
    registry.apply(
        Batch(
            [
                Insert(obj)
                for obj in (
                    Table(name=orders, location=names.reference("physical_orders")),
                    Entity(name=person, key={}),
                    Entity(name=other_person, key={}),
                    age,
                    other_age,
                    customer,
                    customer_age,
                )
            ]
        )
    )
    old_link = Link(target=age.id, label=DEPENDENCY_LINK)
    new_link = Link(target=other_age.id, label=DEPENDENCY_LINK)
    backlink = Backlink(source=customer_age.id, label=DEPENDENCY_LINK)
    assert old_link in registry.get_links([customer_age.id])[customer_age.id]
    assert registry.get_backlinks([age.id, other_age.id]) == {
        age.id: [backlink],
        other_age.id: [],
    }

    # The calculation is unchanged, but its path now reaches a different entity.
    registry.insert(replace(customer, target=other_person))
    links = registry.get_links([customer_age.id])[customer_age.id]
    assert old_link not in links
    assert new_link in links
    assert registry.get_backlinks([age.id, other_age.id]) == {
        age.id: [],
        other_age.id: [backlink],
    }


def test_outgoing_links_resolve_only_requested_objects() -> None:
    visited: list[Id] = []
    reads: list[Id] = []

    class RecordingCalculation(Calculation):
        def dependencies(self) -> OrderedSet[Id | Path]:
            visited.append(self.id)
            return super().dependencies()

    class RecordingRegistry(InMemoryRegistry):
        def get_objects(
            self, ids: Collection[Id], include_resolved_types: bool = False
        ) -> dict[Id, BaseObject | None]:
            reads.extend(ids)
            return super().get_objects(ids, include_resolved_types=include_resolved_types)

    registry = RecordingRegistry(dialect=names.DIALECT, normalization_strategy=names.STRATEGY)
    table = Table(name=names.table("sales"), location=names.reference("physical_sales"))
    amount = Column(dataset=table.name, name=names.name("amount"))
    calculations = [
        RecordingCalculation(
            dataset=table.name,
            name=names.name(f"total_{index}"),
            expr=parse_sql_with_source("amount + 1"),
        )
        for index in range(100)
    ]
    registry.apply(Batch([Insert(obj) for obj in (table, amount, *calculations)]))
    requested = calculations[0].id
    links = registry.get_links([requested])
    assert set(visited) == {requested}

    registry.insert(
        Page(
            name="unrelated",
            content="Note",
            dialect=names.DIALECT,
            normalization_strategy=names.STRATEGY,
        )
    )
    visited.clear()
    reads.clear()
    assert registry.get_links([requested]) == links
    assert not visited
    assert not reads

    registry.get_backlinks([amount.id])
    assert set(visited) == {calculation.id for calculation in calculations[1:]}
    visited.clear()
    registry.get_backlinks([amount.id])
    assert not visited


def test_cold_path_lookup_tracks_missing_attribute_sources() -> None:
    registry = names.registry()
    qualified = Table(name=names.table("region.sales"), location=names.reference("physical_sales"))
    local = replace(qualified, name=names.table("region"))
    orders = replace(qualified, name=names.table("orders"))
    amount = Column(dataset=qualified.name, name=names.name("amount"))
    sales = Column(dataset=local.name, name=names.name("sales"))
    person = Entity(name=names.table("person"), key={})
    source = Source(entity=person.name, dataset=qualified.name, on=parse_sql_with_source("TRUE"))
    attribute = Attribute(
        entity=person.name, name=amount.name, expr=parse_sql_with_source("region.sales.amount")
    )
    buyer = Relationship(dataset=orders.name, name=names.name("buyer"), target=person.name, key={})
    calculation = Calculation(
        dataset=orders.name,
        name=names.name("value"),
        expr=parse_sql_with_source("buyer.amount.unit"),
    )
    registry.apply(
        Batch(
            [
                Insert(obj)
                for obj in (
                    qualified,
                    local,
                    orders,
                    amount,
                    sales,
                    person,
                    source,
                    attribute,
                    buyer,
                    calculation,
                )
            ]
        )
    )
    # Only the calculation is cached; the attribute's own links have never been requested.
    original = registry.get_links([calculation.id])[calculation.id]
    assert Link(target=amount.id, label=DEPENDENCY_LINK) in original
    registry.insert(replace(source, dataset=local.name))
    refreshed = registry.get_links([calculation.id])[calculation.id]
    assert Link(target=amount.id, label=DEPENDENCY_LINK) not in refreshed
    assert Link(target=sales.id, label=DEPENDENCY_LINK) in refreshed


def test_search() -> None:
    registry = names.registry()
    registry.insert(Constellation(name=names.table("sales"), description="Store and web sales"))
    registry.insert(
        Page(
            dialect=names.DIALECT,
            normalization_strategy=names.STRATEGY,
            name="returns",
            content="# Returns\nReturns reduce net sales.\n# Other\nUnrelated.",
        )
    )

    results = registry.search("SALES")
    assert [(hit.id.text(), hit.section) for hit in results.hits] == [
        ("t:public:sales", ()),
        ("p:returns", ("Returns",)),
    ]
    assert results.total == 2
    assert [(hit.type, hit.description) for hit in results.hits] == [
        ("Constellation", "Store and web sales"),
        ("Page", None),
    ]
    assert [hit.id.text() for hit in registry.search("net sales").hits] == ["p:returns"]
    assert registry.search("  ") == SearchResults(hits=[], total=0)


def test_search_pages() -> None:
    registry = names.registry()
    registry.insert(Constellation(name=names.table("sales"), description="Store and web sales"))
    registry.insert(Constellation(name=names.table("web_sales"), description="Web sales"))

    first = registry.search("sales", limit=1)
    second = registry.search("sales", limit=1, offset=1)
    past_the_end = registry.search("sales", limit=1, offset=2)

    assert [hit.id.text() for hit in first.hits + second.hits] == [
        "t:public:sales",
        "t:public:web_sales",
    ]
    assert (first.total, second.total, past_the_end) == (2, 2, SearchResults(hits=[], total=2))


def test_search_types() -> None:
    registry = names.registry()
    registry.insert(Constellation(name=names.table("sales"), description="Store and web sales"))
    registry.insert(
        Page(
            dialect=names.DIALECT,
            normalization_strategy=names.STRATEGY,
            name="returns",
            content="# Returns\nReturns reduce net sales.",
        )
    )

    pages = registry.search("sales", types={"Page"})
    assert [hit.id.text() for hit in pages.hits] == ["p:returns"]
    assert pages.total == 1
    assert registry.search("sales", types=set()) == SearchResults(hits=[], total=0)
    assert registry.search(" ") == SearchResults(hits=[], total=0)


@pytest.mark.parametrize(
    ("rules", "fields"),
    [
        ((Include(field=names.name("revenue")),), {"revenue"}),
        ((Exclude(field=names.name("revenue")),), {"customer", "refunds"}),
        (
            (Include(field=names.name("revenue")), Include(field=names.name("customer"))),
            {"revenue", "customer"},
        ),
        (
            (
                IncludeAll(),
                Exclude(field=names.name("revenue")),
                Exclude(field=names.name("customer")),
            ),
            {"refunds"},
        ),
        (
            (Exclude(field=names.name("revenue")), Exclude(field=names.name("refunds"))),
            {"customer"},
        ),
        # An inclusion means only what's included is imported, less what's excluded.
        ((Include(field=names.name("revenue")), Exclude(field=names.name("refunds"))), {"revenue"}),
        ((Include(field=names.name("revenue")), Exclude(field=names.name("revenue"))), set()),
        ((IncludeAll(), Include(field=names.name("revenue"))), {"revenue", "customer", "refunds"}),
        ((), set()),
    ],
)
def test_constellation_import_rules(rules: tuple[FieldSelector, ...], fields: set[str]) -> None:
    registry = names.registry()
    registry.apply(
        Batch(
            [
                Insert(Constellation(name=names.table("core"))),
                Insert(Role(constellation=names.table("core"), name=names.name("customer"))),
                Insert(
                    Metric(
                        constellation=names.table("core"),
                        name=names.name("revenue"),
                        expr=parse_sql_with_source("x"),
                    )
                ),
                Insert(
                    Metric(
                        constellation=names.table("core"),
                        name=names.name("refunds"),
                        expr=parse_sql_with_source("y"),
                    )
                ),
                Insert(
                    Fact(
                        constellation=names.table("core"),
                        name=names.table("sales"),
                        dataset=names.table("sales"),
                    )
                ),
                Insert(
                    Assignment(
                        constellation=names.table("core"),
                        fact=names.table("sales"),
                        role=names.name("customer"),
                        expr=parse_sql_with_source("c"),
                    )
                ),
                Insert(
                    Constellation(
                        name=names.table("marketing"), imports=[Import(names.table("core"), rules)]
                    )
                ),
            ]
        )
    )
    marketing = registry.get_constellation(names.table("public.marketing"))
    assert marketing is not None
    assert {name.name for name in marketing.column_names()} == fields
    # A role's assignments come with it.
    assert (
        marketing.get_assignment(names.table("public.sales"), names.name("customer")) is not None
    ) == ("customer" in fields)
    assert (set(marketing.fact_names()) == {names.table("sales")}) == ("customer" in fields)


def test_constellation_later_import_overrides_earlier() -> None:
    registry = names.registry()
    registry.apply(
        Batch(
            [
                *(
                    insert
                    for name in (names.table("core"), names.table("finance"))
                    for insert in (
                        Insert(Constellation(name=name)),
                        Insert(Role(constellation=name, name=names.name("customer"))),
                        Insert(
                            Metric(
                                constellation=name,
                                name=names.name("revenue"),
                                expr=parse_sql_with_source("x"),
                            )
                        ),
                        Insert(
                            Fact(
                                constellation=name,
                                name=names.table("sales"),
                                dataset=names.table("sales"),
                            )
                        ),
                        Insert(
                            Assignment(
                                constellation=name,
                                fact=names.table("sales"),
                                role=names.name("customer"),
                                expr=parse_sql_with_source("c"),
                            )
                        ),
                    )
                ),
                Insert(
                    Constellation(
                        name=names.table("marketing"),
                        imports=[
                            Import(names.table("core"), (IncludeAll(),)),
                            Import(names.table("finance"), (IncludeAll(),)),
                        ],
                    )
                ),
            ]
        )
    )
    marketing = registry.get_constellation(names.table("public.marketing"))
    assert marketing is not None
    revenue = marketing.get_column(names.name("revenue"))
    assert revenue is not None
    assert revenue.constellation == names.table("finance")
    assignment = marketing.get_assignment(names.table("public.sales"), names.name("customer"))
    assert assignment is not None
    assert assignment.constellation == names.table("finance")


def _fact(constellation: str, dataset: str, name: str, *roles: str) -> list[Insert]:
    """A fact of `dataset` named `name`, assigning each of `roles`."""
    return [
        Insert(
            Fact(
                constellation=names.table(constellation),
                name=names.table(name),
                dataset=names.table(dataset),
            )
        ),
        *(
            Insert(
                Assignment(
                    constellation=names.table(constellation),
                    fact=names.table(name),
                    role=names.name(role),
                    expr=parse_sql_with_source("x"),
                )
            )
            for role in roles
        ),
    ]


def _core_and_growth(rules: tuple[FieldSelector, ...], *growth: Insert) -> InMemoryRegistry:
    """`core` has facts `visits` and `signups` by `at`, and `pageviews` without roles."""
    registry = names.registry()
    registry.apply(
        Batch(
            [
                Insert(Constellation(name=names.table("core"))),
                Insert(Role(constellation=names.table("core"), name=names.name("at"))),
                *_fact("core", "events", "visits", "at"),
                *_fact("core", "events", "signups", "at"),
                *_fact("core", "pageviews", "pageviews"),
                Insert(
                    Constellation(
                        name=names.table("growth"), imports=[Import(names.table("core"), rules)]
                    )
                ),
                *growth,
            ]
        )
    )
    return registry


def test_constellation_facts_include_imported_ones() -> None:
    registry = _core_and_growth((IncludeAll(),), *_fact("growth", "events", "visits", "by"))
    growth = registry.get_constellation(names.table("public.growth"))
    assert growth is not None
    facts = {name: growth.get_fact(name) for name in growth.fact_names()}
    assert {name: fact.dataset for name, fact in facts.items() if fact is not None} == {
        names.table("visits"): names.table("events"),
        names.table("signups"): names.table("events"),
    }
    # Its own fact wins, and roles are looked up by its name, here in the import.
    visits = growth.get_fact(names.table("visits"))
    assert visits is not None
    assert visits.constellation == names.table("growth")
    assignment = growth.get_assignment(names.table("visits"), names.name("at"))
    assert assignment is not None
    assert assignment.constellation == names.table("core")


def test_constellation_imports_facts_with_the_roles_it_lets_through() -> None:
    """A fact comes with the roles it provides, or the metrics reading it, so a fact without
    roles, which nothing imported reads, doesn't come at all."""
    registry = _core_and_growth((Exclude(field=names.name("at")),))
    growth = registry.get_constellation(names.table("public.growth"))
    assert growth is not None
    assert set(growth.fact_names()) == set()


def test_constellation_imports_the_facts_its_imported_metrics_read() -> None:
    """`growth` imports `signup_rate` alone, which composes `signups`, reading the fact `signups`,
    so it comes without the role `at`."""
    registry = _core_and_growth(
        (Include(field=names.name("signup_rate")),),
    )
    registry.apply(
        Batch(
            [
                Insert(
                    Metric(
                        constellation=names.table("core"),
                        name=names.name(name),
                        expr=parse_sql_with_source(expr),
                    )
                )
                for name, expr in (
                    ("signups", "COUNT(signups.id)"),
                    ("signup_rate", "AGG(signups) / COUNT(pageviews.id)"),
                )
            ]
        )
    )
    growth = registry.get_constellation(names.table("public.growth"))
    assert growth is not None
    assert set(growth.fact_names()) == {names.table("signups"), names.table("pageviews")}
    assert growth.get_assignment(names.table("signups"), names.name("at")) is None


def test_constellation_fact_of_another_dataset_in_an_import() -> None:
    registry = _core_and_growth((IncludeAll(),), *_fact("growth", "sessions", "visits"))
    growth = registry.get_constellation(names.table("public.growth"))
    assert growth is not None
    with pytest.raises(
        SchemaError,
        match=(
            r'Fact "public"."visits" is dataset "public"."sessions" in constellation '
            r'"public"."growth", but "public"."events" in "public"."core"'
        ),
    ):
        growth.fact_names()


def test_constellation_import_cycle() -> None:
    registry = names.registry()
    registry.apply(
        Batch(
            [
                Insert(
                    Constellation(
                        name=names.table("a"),
                        imports=[Import(names.table("b"), (Include(field=names.name("x")),))],
                    )
                ),
                Insert(
                    Constellation(
                        name=names.table("b"),
                        imports=[Import(names.table("a"), (Include(field=names.name("x")),))],
                    )
                ),
            ]
        )
    )
    # A cycle stops: `a` imports `b`, whose import of `a` brings nothing.
    a = registry.get_constellation(names.table("public.a"))
    assert a is not None
    [(_, b)] = a.imports
    assert b.name == names.table("public.b")
    assert b.imports == ()


def test_constellation_import_unknown() -> None:
    registry = names.registry()
    registry.apply(
        Batch(
            [
                Insert(
                    Constellation(
                        name=names.table("a"),
                        imports=[Import(names.table("typo"), (Include(field=names.name("x")),))],
                    )
                )
            ]
        )
    )
    # An import of a constellation that isn't there brings nothing.
    a = registry.get_constellation(names.table("public.a"))
    assert a is not None
    assert a.imports == ()
