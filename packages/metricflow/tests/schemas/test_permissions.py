from __future__ import annotations

import json
import logging
from typing import Any, cast

import msgspec
import pytest

from metricflow_sql.objects.base import BaseObject, Permission
from metricflow_sql.objects.dataset import Column, Table
from metricflow_sql.schemas.bundle import Bundle, load_bundle
from metricflow_sql.testing.sql import parse_sql_with_source

logger = logging.getLogger(__name__)


def _fragment(**sections: Any) -> dict[str, Any]:
    return {"schema_version": "v1", "bundle": "test", "dialect": "duckdb", **sections}


def _load(*fragments: dict[str, Any]) -> dict[str, BaseObject]:
    bundle = Bundle({f"{i}.json": json.dumps(f).encode() for i, f in enumerate(fragments)})
    return {obj.id.text(): obj for obj in load_bundle(bundle)}


ORDERS: dict[str, Any] = {
    "name": "raw_orders",
    "source": {
        "location": "shop.orders",
        "columns": [{"name": "region"}, {"name": "customer_email"}],
    },
}


def test_permissions_and_policies_load_onto_objects_and_fields() -> None:
    """A policy defined in one fragment is used in another."""
    policies = _fragment(
        policies=[
            {
                "name": "pii",
                "permissions": [
                    {"groups": ["finance_team"]},
                    {"groups": ["sales_team"], "mask": "'***'"},
                ],
            }
        ]
    )
    orders = {
        **ORDERS,
        "permissions": [
            {"groups": ["finance_team"]},
            {"groups": ["sales_team"], "where": "region = 'NA'"},
        ],
        "source": {
            **ORDERS["source"],
            "columns": [{"name": "region"}, {"name": "customer_email", "policy": "pii"}],
        },
    }

    objects = _load(policies, _fragment(datasets=[orders]))

    assert cast(Table, objects["t:public:raw_orders"]).permissions == (
        Permission(groups=("finance_team",)),
        Permission(groups=("sales_team",), where=parse_sql_with_source("region = 'NA'")),
    )
    assert cast(Column, objects["f:public:raw_orders:customer_email"]).permissions == (
        Permission(groups=("finance_team",)),
        Permission(groups=("sales_team",), mask=parse_sql_with_source("'***'")),
    )
    assert cast(Column, objects["f:public:raw_orders:region"]).permissions == ()


@pytest.mark.parametrize(
    ("fragments", "message"),
    [
        (
            [_fragment(datasets=[{**ORDERS, "policy": "pii", "permissions": [{"groups": ["a"]}]}])],
            "can't have both `policy` and `permissions`",
        ),
        ([_fragment(datasets=[{**ORDERS, "policy": "pii"}])], "Unknown policy 'pii'"),
        (
            [
                _fragment(policies=[{"name": "pii", "permissions": [{"groups": ["a"]}]}]),
                _fragment(policies=[{"name": "pii", "permissions": [{"groups": ["b"]}]}]),
            ],
            "Policy 'pii' is defined by `0.json` and `1.json`",
        ),
        (
            [_fragment(datasets=[{**ORDERS, "permissions": [{"groups": ["a"], "mask": "'*'"}]}])],
            "`mask` is only for fields other than relationships",
        ),
        (
            [
                _fragment(
                    datasets=[
                        {
                            **ORDERS,
                            "relationships": [
                                {
                                    "name": "customer",
                                    "target": "customer",
                                    "key": [{"name": "email", "expr": "customer_email"}],
                                    "permissions": [{"groups": ["a"], "mask": "'*'"}],
                                }
                            ],
                        }
                    ]
                )
            ],
            "`mask` is only for fields other than relationships",
        ),
        (
            [
                _fragment(
                    datasets=[
                        {
                            **ORDERS,
                            "source": {
                                "location": "shop.orders",
                                "columns": [
                                    {
                                        "name": "region",
                                        "permissions": [
                                            {"groups": ["a"], "where": "region = 'NA'"}
                                        ],
                                    }
                                ],
                            },
                        }
                    ]
                )
            ],
            "`where` is only for datasets, entities and constellations",
        ),
        (
            [
                _fragment(
                    constellations=[
                        {
                            "name": "sales",
                            "metrics": [
                                {
                                    "name": "orders",
                                    "expr": "AGG(raw_orders.count)",
                                    "permissions": [{"groups": ["a"], "having": "orders > 1"}],
                                }
                            ],
                        }
                    ]
                )
            ],
            "`having` is only for datasets, entities and constellations",
        ),
        (
            [
                _fragment(
                    entities=[
                        {
                            "name": "customer",
                            "attributes": [
                                {"name": "region", "expr": "raw_orders.region"},
                                {
                                    "name": "email",
                                    "expr": "raw_orders.customer_email",
                                    "permissions": [{"groups": ["a"], "mask": "region"}],
                                },
                            ],
                        }
                    ]
                )
            ],
            "A mask can only read its own field",
        ),
        (
            [
                _fragment(
                    entities=[
                        {
                            "name": "customer",
                            "attributes": [
                                {
                                    "name": "email",
                                    "expr": "raw_orders.customer_email",
                                    "permissions": [
                                        {"groups": ["a"], "mask": "LEFT(raw_orders.region, 1)"}
                                    ],
                                }
                            ],
                        }
                    ]
                )
            ],
            "A mask can only read its own field",
        ),
        (
            [
                _fragment(
                    constellations=[
                        {
                            "name": "sales",
                            "roles": [
                                {
                                    "name": "customer",
                                    "datatype": "REF(customer)",
                                    "permissions": [{"groups": ["a"], "mask": "customer"}],
                                }
                            ],
                        }
                    ]
                )
            ],
            "`mask` is only for fields other than relationships",
        ),
        (
            [_fragment(datasets=[{**ORDERS, "permissions": [{"groups": []}]}])],
            "Expected `array` of length >= 1",
        ),
    ],
)
def test_invalid_permissions_fail_to_publish(fragments: list[dict[str, Any]], message: str) -> None:
    with pytest.raises((ValueError, msgspec.ValidationError), match=message):
        _load(*fragments)
