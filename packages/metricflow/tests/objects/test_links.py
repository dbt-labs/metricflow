"""Associations objects derive directly from their definitions."""

from __future__ import annotations

import logging

import pytest

from metricflow_sql.objects.base import PARENT_LINK, Link
from metricflow_sql.objects.constellation import Metric
from metricflow_sql.schemas.load import Loader
from metricflow_sql.testing import names
from metricflow_sql.testing.sql import parse_sql_with_source

logger = logging.getLogger(__name__)

FRAGMENT = {
    "schema_version": "v1",
    "bundle": "test",
    "generation_meta": {},
    "dialect": "duckdb",
    "datasets": [
        {
            "name": "orders",
            "source": {"location": "db.main.orders", "columns": [{"name": "user_id"}]},
            "calculations": [{"name": "order_count", "expr": "COUNT(1)"}],
            "relationships": [
                {"name": "user", "target": "user", "key": [{"name": "id", "expr": "user_id"}]}
            ],
        },
        {
            "name": "users",
            "source": {"location": "db.main.users", "columns": [{"name": "user_id"}]},
        },
    ],
    "entities": [
        {
            "name": "user",
            "key": [{"name": "id"}],
            "sources": [{"dataset": "users", "on": "user_id = :id"}],
            "attributes": [{"name": "user_id", "expr": "users.user_id"}],
        },
    ],
    "constellations": [
        {
            "name": "sales",
            "roles": [{"name": "user", "datatype": "REF(user)"}],
            "facts": [{"dataset": "orders", "roles": [{"name": "user", "expr": "user"}]}],
        },
    ],
}

OBJECTS = {obj.id: obj for obj in Loader().load_dict(FRAGMENT)}


def test_associations_exclude_compilation_dependencies() -> None:
    metric = Metric(
        constellation=names.table("sales"),
        name=names.name("revenue_per_order"),
        expr=parse_sql_with_source("AGG(orders.revenue) / AGG(order_count)"),
    )

    assert list(metric.associations()) == [
        Link(target=names.object_id("t:public:sales"), label=PARENT_LINK),
    ]


@pytest.mark.parametrize(
    ("object_id", "parents"),
    [
        # A calculation that reads no columns still belongs to its dataset.
        ("f:public:orders:order_count", ["t:public:orders"]),
        ("f:public:orders:user", ["t:public:orders"]),
        ("f:public:user:user_id", ["t:public:user"]),
        ("s:public:user:public:users", ["t:public:user"]),
        ("f:public:sales:user", ["t:public:sales"]),
        (
            "a:public:sales:user:public:orders",
            ["t:public:sales", "f:public:sales:user"],
        ),
    ],
)
def test_links_to_parents(object_id: str, parents: list[str]) -> None:
    links = OBJECTS[names.object_id(object_id)].associations()

    assert [link.target.text() for link in links if link.label == PARENT_LINK] == parents


def test_entity_role_links_to_its_type() -> None:
    links = OBJECTS[names.object_id("f:public:sales:user")].associations()

    assert Link(target=names.object_id("t:public:user"), label="type") in links
