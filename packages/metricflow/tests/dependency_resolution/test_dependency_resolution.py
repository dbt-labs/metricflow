from __future__ import annotations

import itertools
from collections import UserDict

from sqlglot import exp

from metricflow_sql.objects.base import BaseObject, Id
from metricflow_sql.objects.dataset import Calculation, Column, Relationship, Table
from metricflow_sql.objects.entity import Attribute, Source
from metricflow_sql.registry.dependency_resolution import DependencyResolver
from metricflow_sql.testing import names
from metricflow_sql.testing.sql import parse_sql_with_source


def test_resolution_resumes_with_loaded_definitions() -> None:
    people = Table(
        name=names.table("people"),
        location=parse_sql_with_source("physical_people", into=exp.Table),
    )
    manager = Relationship(
        dataset=people.name, name=names.name("manager"), target=people.name, key={}
    )
    age = Column(dataset=people.name, name=names.name("age"))
    calculation = Calculation(
        dataset=people.name,
        name=names.name("manager_age"),
        expr=parse_sql_with_source("manager.manager.age"),
    )
    objects = {obj.id: obj for obj in (people, manager, age)}
    expected = {people.id, manager.id, age.id}
    resolver = DependencyResolver([calculation])
    loaded: dict[Id, BaseObject | None] = {}
    while True:
        resolved = resolver.resolve(loaded)
        missing = resolver.required_ids - loaded.keys()
        if not missing:
            break
        loaded.update((object_id, objects.get(object_id)) for object_id in missing)
    assert set(resolved[calculation.id]) == expected
    assert set(DependencyResolver([calculation]).resolve(objects)[calculation.id]) == expected


def test_source_precedence_waits_for_loaded_definitions() -> None:
    entity = names.table("person")
    local = Table(name=names.table("region"), location=names.reference("physical_region"))
    qualified = Table(name=names.table("region.sales"), location=names.reference("physical_sales"))
    local_source = Source(entity=entity, dataset=local.name, on=parse_sql_with_source("TRUE"))
    qualified_source = Source(
        entity=entity, dataset=qualified.name, on=parse_sql_with_source("TRUE")
    )
    sales = Column(dataset=local.name, name=names.name("sales"))
    amount = Column(dataset=qualified.name, name=names.name("amount"))
    attribute = Attribute(
        entity=entity, name=amount.name, expr=parse_sql_with_source("region.sales.amount")
    )
    resolver = DependencyResolver([attribute])
    loaded: dict[Id, BaseObject | None] = {
        obj.id: obj for obj in (qualified_source, qualified, amount)
    }
    # The fallback is available, but the preferred source has not been checked yet.
    assert not resolver.resolve(loaded)[attribute.id]
    assert local_source.id in resolver.required_ids
    loaded.update((obj.id, obj) for obj in (local_source, local, sales))
    assert set(resolver.resolve(loaded)[attribute.id]) == {local_source.id, local.id, sales.id}
    # The fallback checked before loading the preferred source didn't affect the final choice.
    assert set(resolver.lookup_candidates[attribute.id]) == {local_source.id}


def test_long_paths_do_not_revisit_every_prefix_after_each_load() -> None:
    depth = 128
    reads = 0

    class Definitions(UserDict[Id, BaseObject | None]):
        def __getitem__(self, key: Id) -> BaseObject | None:
            nonlocal reads
            reads += 1
            return super().__getitem__(key)

    tables = [
        Table(name=names.table(f"t{index}"), location=names.reference("physical_table"))
        for index in range(depth + 1)
    ]
    relationships = [
        Relationship(dataset=owner.name, name=names.name("next"), target=target.name, key={})
        for owner, target in itertools.pairwise(tables)
    ]
    amount = Column(dataset=tables[-1].name, name=names.name("amount"))
    calculation = Calculation(
        dataset=tables[0].name,
        name=names.name("value"),
        expr=exp.Dot.build(
            [
                exp.Column(this=names.name("next")),
                *(names.name("next") for _ in range(depth - 1)),
                amount.name,
            ]
        ),
    )
    available = {obj.id: obj for obj in (*tables, *relationships, amount)}
    loaded = Definitions()
    resolver = DependencyResolver([calculation])
    while True:
        resolved = resolver.resolve(loaded)
        missing = resolver.required_ids - loaded.keys()
        if not missing:
            break
        loaded.update((object_id, available.get(object_id)) for object_id in missing)
    assert set(resolved[calculation.id]) == {
        tables[0].id,
        amount.id,
        *(relationship.id for relationship in relationships),
    }
    # Count work, not elapsed time: discovery and propagation should each visit a path step once.
    assert reads < 4 * depth
