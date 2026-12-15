from __future__ import annotations

import json
import logging

import pytest
from sqlglot import exp

from metricflow_sql.objects.base import BaseObject
from metricflow_sql.objects.constellation import Constellation, Import, Metric
from metricflow_sql.objects.dataset import Table
from metricflow_sql.objects.field_selector import Exclude, Include, IncludeAll
from metricflow_sql.registry.operation import Insert
from metricflow_sql.server.serde import object_to_json
from metricflow_sql.testing import names
from metricflow_sql.testing.registries.catalogs import BATCHES
from metricflow_sql.testing.sql import parse_sql_with_source

logger = logging.getLogger(__name__)

# Every test registry's.
OBJECTS = {
    f"{catalog}/{op.object.id.text()}": op.object
    for catalog, batch in BATCHES.items()
    for op in batch.ops
    if type(op) is Insert
}


@pytest.mark.parametrize("obj", list(OBJECTS.values()), ids=list(OBJECTS))
def test_every_object_serializes_to_json(obj: BaseObject) -> None:
    payload = object_to_json(obj, names.DIALECT)

    # Plain JSON throughout, e.g. no AST left in a value.
    assert json.loads(json.dumps(payload)) == payload
    assert payload["id"] == obj.id.text()
    assert payload["type"] == type(obj).__name__


def test_expressions_serialize_as_source_text() -> None:
    metric = Metric(
        constellation=names.table("sales"),
        name=names.name("revenue"),
        expr=parse_sql_with_source("SUM( store_sales.amount )"),
        datatype=parse_sql_with_source("DECIMAL(10, 2)", into=exp.DataType),
    )

    payload = object_to_json(metric, names.DIALECT)

    assert payload["spec"] == {
        "constellation": '"public"."sales"',
        "name": '"revenue"',
        "expr": "SUM( store_sales.amount )",
        "datatype": "DECIMAL(10, 2)",
    }


def test_expressions_without_source_text_serialize_as_generated_sql() -> None:
    table = Table(name=names.table("orders"), location=exp.to_table("db.orders"))

    assert object_to_json(table, names.DIALECT)["spec"]["location"] == "db.orders"


def test_import_rules_serialize_as_fragment_spelling() -> None:
    constellation = Constellation(
        name=names.table("sales"),
        imports=[
            Import(constellation=names.table("a"), fields=(IncludeAll(),)),
            Import(constellation=names.table("b"), fields=(Include(field=names.name("units")),)),
            Import(
                constellation=names.table("c"),
                fields=(IncludeAll(), Exclude(field=names.name("amount"))),
            ),
        ],
    )

    assert object_to_json(constellation, names.DIALECT)["spec"]["imports"] == [
        {"constellation": '"public"."a"', "fields": ["*"]},
        {"constellation": '"public"."b"', "fields": ['"units"']},
        {"constellation": '"public"."c"', "fields": ["*", '!"amount"']},
    ]
