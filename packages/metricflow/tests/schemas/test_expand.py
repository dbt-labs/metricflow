from __future__ import annotations

import json
import logging
from typing import Any, cast

import msgspec
import pytest

from metricflow_sql.objects.base import BaseObject
from metricflow_sql.objects.constellation import Assignment, Metric, Role
from metricflow_sql.objects.entity import Attribute
from metricflow_sql.schemas.bundle import Bundle, load_bundle
from metricflow_sql.schemas.load import Loader

logger = logging.getLogger(__name__)


def _fragment(**sections: Any) -> dict[str, Any]:
    return {
        "schema_version": "v1",
        "bundle": "test",
        "dialect": "duckdb",
        "generation_meta": {},
        **sections,
    }


def _by_id(objects: list[BaseObject]) -> dict[str, BaseObject]:
    return {obj.id.text(): obj for obj in objects}


ORDERS = {
    "name": "orders",
    "source": {
        "location": "db.orders",
        "columns": [
            {"name": "id", "label": "Order ID"},
            {
                "name": "amount",
                "label": "Amount",
                "description": "In dollars.",
                "meta": {"format": "usd", "team": "sales"},
            },
            {"name": "status"},
            {"name": "ssn", "permissions": [{"groups": ["pii"]}]},
        ],
    },
    "calculations": [{"name": "big", "expr": "amount > 100", "label": "Big order"}],
    "relationships": [
        {
            "name": "customer",
            "target": "customer",
            "key": [{"name": "id", "expr": "id"}],
            "label": "Customer",
        }
    ],
}

CUSTOMERS = {
    "name": "customers",
    "source": {
        "location": "db.customers",
        "columns": [{"name": "id"}, {"name": "ltv", "label": "Lifetime value"}],
    },
}


def _entity(*attributes: Any, sources: list[str] | None = None) -> dict[str, Any]:
    return {
        "name": "order",
        "key": [{"name": "id"}],
        "sources": [{"dataset": source, "on": "id = :id"} for source in sources or ["orders"]],
        "attributes": list(attributes),
    }


def _attributes(objects: list[BaseObject]) -> list[Attribute]:
    return [obj for obj in objects if isinstance(obj, Attribute)]


def test_star_reads_each_column_and_calculation() -> None:
    """`*` leaves out the relationship `customer`. `ssn`'s attribute inherits its permissions."""
    short = _fragment(datasets=[ORDERS], entities=[_entity("*")])
    long = _fragment(
        datasets=[ORDERS],
        entities=[
            _entity(
                {"name": "id", "expr": "orders.id"},
                {"name": "amount", "expr": "orders.amount"},
                {"name": "status", "expr": "orders.status"},
                {"name": "ssn", "expr": "orders.ssn"},
                {"name": "big", "expr": "orders.big"},
            )
        ],
    )

    objects = Loader().load_dict(short)

    assert objects == Loader().load_dict(long)
    # Each expression keeps its text, as a fragment's own do.
    assert [attribute.expr.meta["sql"] for attribute in _attributes(objects)] == [
        '"orders"."id"',
        '"orders"."amount"',
        '"orders"."status"',
        '"orders"."ssn"',
        '"orders"."big"',
    ]


@pytest.mark.parametrize("rules", [["*", "!status", "!big"], ["!status", "!big"]])
def test_exclusions_leave_fields_out_of_star(rules: list[str]) -> None:
    """Only exclusions imply `*`, as in an import."""
    objects = Loader().load_dict(_fragment(datasets=[ORDERS], entities=[_entity(*rules)]))

    assert [attribute.name.name for attribute in _attributes(objects)] == ["id", "amount", "ssn"]


def test_names_read_fields_of_the_source() -> None:
    """A name reads any field of the source, a relationship included."""
    short = _fragment(datasets=[ORDERS], entities=[_entity("ssn", "customer")])
    long = _fragment(
        datasets=[ORDERS],
        entities=[
            _entity(
                {"name": "ssn", "expr": "orders.ssn"},
                {"name": "customer", "expr": "orders.customer"},
            )
        ],
    )

    assert Loader().load_dict(short) == Loader().load_dict(long)


def test_star_stands_where_the_rules_list_it() -> None:
    objects = Loader().load_dict(
        _fragment(
            datasets=[ORDERS],
            entities=[
                _entity({"name": "total", "expr": "orders.amount * 2"}, "!amount", "*", "ssn")
            ],
        )
    )

    assert [attribute.name.name for attribute in _attributes(objects)] == [
        "total",
        "id",
        "status",
        "big",
        "ssn",
    ]


@pytest.mark.parametrize("star_first", [True, False])
def test_a_declared_attribute_replaces_the_one_star_adds(star_first: bool) -> None:
    declared = {"name": "amount", "expr": "orders.amount * 100", "label": "Cents"}
    attributes = ["*", declared] if star_first else [declared, "*"]

    objects = Loader().load_dict(_fragment(datasets=[ORDERS], entities=[_entity(*attributes)]))

    amounts = [attribute for attribute in _attributes(objects) if attribute.name.name == "amount"]
    assert [(attribute.expr.meta["sql"], attribute.label) for attribute in amounts] == [
        ("orders.amount * 100", "Cents")
    ]


def test_star_reads_fields_another_fragment_declares() -> None:
    """In a bundle, `*` expands once every fragment is loaded and merged."""
    bundle = Bundle(
        {
            "datasets.json": json.dumps(_fragment(datasets=[ORDERS])).encode(),
            "entities.json": json.dumps(_fragment(entities=[_entity("*")])).encode(),
        }
    )

    assert load_bundle(bundle) == Loader().load_dict(
        _fragment(datasets=[ORDERS], entities=[_entity("*")])
    )


@pytest.mark.parametrize(
    ("entity", "message"),
    [
        (
            _entity("*", sources=["orders", "customers"]),
            "`entities.order.attributes` reads fields by name, so it needs one source",
        ),
        (
            {"name": "order", "attributes": ["*"]},
            "`entities.order.attributes` reads fields by name, so it needs one source",
        ),
        (_entity("*", "*"), "`entities.order.attributes` has '\\*' twice"),
        (
            _entity("amount", {"name": "amount", "expr": "orders.amount"}),
            "`entities.order.attributes` has 'amount' twice",
        ),
    ],
)
def test_loader_rejects_attribute_rules_it_cant_read(entity: dict[str, Any], message: str) -> None:
    with pytest.raises(msgspec.ValidationError, match=message):
        Loader().load_dict(_fragment(datasets=[ORDERS], entities=[entity]))


@pytest.mark.parametrize(
    ("entity", "message"),
    [
        (
            {**_entity("*"), "permissions": [{"groups": ["*"]}]},
            "`t:public:order` has `\\*` among its attributes and permissions of its own",
        ),
        (
            _entity("*", "!emial", "!stats"),
            "`t:public:order` leaves `emial`, `stats` out of `\\*`, but `t:public:orders` has no "
            "such column or calculation",
        ),
        (
            _entity("*", sources=["returns"]),
            "`t:public:returns` declares no columns or calculations",
        ),
        (_entity("amout"), "`f:public:order:amout` reads `f:public:orders:amout`, which isn't"),
    ],
)
def test_loader_rejects_attribute_rules_naming_no_field(
    entity: dict[str, Any], message: str
) -> None:
    returns = {"name": "returns", "source": {"location": "db.returns"}}

    with pytest.raises(ValueError, match=message):
        Loader().load_dict(_fragment(datasets=[ORDERS, returns], entities=[entity]))


def _constellation(*facts: dict[str, Any], **sections: Any) -> dict[str, Any]:
    return {"name": "sales", "facts": list(facts), **sections}


def test_a_role_by_name_assigns_the_field_of_that_name() -> None:
    """The role it implies follows the roles the constellation declares."""
    short = _fragment(
        datasets=[ORDERS],
        constellations=[
            _constellation(
                {"dataset": "orders", "roles": ["status", {"name": "region", "expr": "id"}]},
                roles=[{"name": "region"}],
            )
        ],
    )
    long = _fragment(
        datasets=[ORDERS],
        constellations=[
            _constellation(
                {
                    "dataset": "orders",
                    "roles": [
                        {"name": "status", "expr": "status"},
                        {"name": "region", "expr": "id"},
                    ],
                },
                roles=[{"name": "region"}, {"name": "status"}],
            )
        ],
    )

    assert Loader().load_dict(short) == Loader().load_dict(long)


def test_a_declared_role_replaces_the_one_a_name_implies() -> None:
    bundle = Bundle(
        {
            "facts.json": json.dumps(
                _fragment(
                    datasets=[ORDERS],
                    constellations=[_constellation({"dataset": "orders", "roles": ["amount"]})],
                )
            ).encode(),
            "roles.json": json.dumps(
                _fragment(
                    constellations=[_constellation(roles=[{"name": "amount", "label": "Total"}])]
                )
            ).encode(),
        }
    )

    roles = [obj for obj in load_bundle(bundle) if isinstance(obj, Role)]

    assert [(role.name.name, role.label) for role in roles] == [("amount", "Total")]


def test_members_reading_one_field_take_its_docs() -> None:
    """A member's own label and description win, and its `meta` wins key by key."""
    objects = _by_id(
        Loader().load_dict(
            _fragment(
                datasets=[ORDERS],
                entities=[
                    _entity(
                        "id",
                        {"name": "amount", "expr": "orders.amount", "meta": {"team": "finance"}},
                        {"name": "big", "expr": "orders.big", "label": "Large"},
                        {"name": "double", "expr": "orders.amount * 2"},
                    )
                ],
            )
        )
    )

    docs = {
        name: (attribute.label, attribute.description, attribute.meta)
        for name, attribute in objects.items()
        if isinstance(attribute, Attribute)
    }
    assert docs == {
        "f:public:order:id": ("Order ID", None, {}),
        "f:public:order:amount": ("Amount", "In dollars.", {"format": "usd", "team": "finance"}),
        "f:public:order:big": ("Large", None, {}),
        "f:public:order:double": (None, None, {}),
    }


def test_an_attribute_takes_the_docs_of_a_source_in_another_namespace() -> None:
    entity = {**_entity("amount"), "sources": [{"dataset": "finance.orders", "on": "id = :id"}]}
    objects = _by_id(
        Loader().load_dict(
            _fragment(datasets=[{**ORDERS, "name": "finance.orders"}], entities=[entity])
        )
    )

    assert cast(Attribute, objects["f:public:order:amount"]).label == "Amount"


@pytest.mark.parametrize(
    ("first", "label"),
    [
        ({"dataset": "refunds", "roles": ["amount"]}, "Refund"),
        # The first fact assigning the role a column of its own name.
        ({"dataset": "refunds", "roles": [{"name": "amount", "expr": "-amount"}]}, "Amount"),
        # The first whose dataset declares it.
        ({"dataset": "returns", "roles": ["amount"]}, "Amount"),
    ],
)
def test_a_role_takes_the_docs_of_the_first_field_assigned_by_name(
    first: dict[str, Any], label: str
) -> None:
    refunds = {
        "name": "refunds",
        "source": {"location": "db.refunds", "columns": [{"name": "amount", "label": "Refund"}]},
    }
    returns = {"name": "returns", "source": {"location": "db.returns"}}
    objects = _by_id(
        Loader().load_dict(
            _fragment(
                datasets=[ORDERS, refunds, returns],
                constellations=[_constellation(first, {"dataset": "orders", "roles": ["amount"]})],
            )
        )
    )

    assert cast(Role, objects["f:public:sales:amount"]).label == label
    assert cast(Assignment, objects["a:public:sales:amount:public:orders"]).label is None


def test_a_role_takes_the_docs_of_a_relationship_of_its_name() -> None:
    objects = _by_id(
        Loader().load_dict(
            _fragment(
                datasets=[ORDERS],
                constellations=[_constellation({"dataset": "orders", "roles": ["customer"]})],
            )
        )
    )

    assert cast(Role, objects["f:public:sales:customer"]).label == "Customer"


@pytest.mark.parametrize(
    ("expr", "label"),
    [
        ("AGG(orders.big)", "Big order"),
        # Through a relationship to an entity's attribute, which takes its docs first.
        ("AGG(orders.customer.ltv)", "Lifetime value"),
        ("AGG(orders.big) FILTER (WHERE orders.status = 'open')", None),
        ("AGG(orders.big) + 1", None),
    ],
)
def test_a_metric_takes_the_docs_of_the_field_it_aggregates(expr: str, label: str | None) -> None:
    customer = {
        "name": "customer",
        "key": [{"name": "id"}],
        "sources": [{"dataset": "customers", "on": "id = :id"}],
        "attributes": ["ltv"],
    }
    objects = _by_id(
        Loader().load_dict(
            _fragment(
                datasets=[ORDERS, CUSTOMERS],
                entities=[customer],
                constellations=[
                    _constellation(
                        {"dataset": "orders"}, metrics=[{"name": "measure", "expr": expr}]
                    )
                ],
            )
        )
    )

    assert cast(Metric, objects["f:public:sales:measure"]).label == label


def test_a_metric_takes_the_docs_of_a_fact_in_another_namespace() -> None:
    objects = _by_id(
        Loader().load_dict(
            _fragment(
                datasets=[{**ORDERS, "name": "web.orders"}],
                constellations=[
                    {
                        "name": "finance.sales",
                        "facts": [{"dataset": "web.orders"}],
                        "metrics": [{"name": "total", "expr": "AGG(web.orders.amount)"}],
                    }
                ],
            )
        )
    )

    assert cast(Metric, objects["f:finance:sales:total"]).label == "Amount"
