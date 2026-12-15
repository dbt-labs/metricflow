from __future__ import annotations

import logging
from typing import Any, cast

import msgspec
import pytest
from jinja2 import UndefinedError
from sqlglot import exp
from sqlglot.dialects.dialect import NormalizationStrategy
from sqlglot.errors import ParseError

from metricflow_sql.objects.constellation import (
    Assignment,
    Constellation,
    Fact,
    Import,
    Metric,
    Role,
)
from metricflow_sql.objects.dataset import (
    Calculation,
    Cardinality,
    Column,
    DatasetKey,
    KeyCondition,
    KeyParameter,
    Relationship,
    Table,
)
from metricflow_sql.objects.entity import Attribute, Entity, Source
from metricflow_sql.objects.field_selector import Exclude, Include, IncludeAll
from metricflow_sql.objects.wiki import Page
from metricflow_sql.schemas.load import Loader
from metricflow_sql.testing import names
from metricflow_sql.testing.sql import parse_sql_with_source

logger = logging.getLogger(__name__)


def test_loader_preserves_every_sql_source() -> None:
    """Keep source text before dialect parsing can normalize types or expressions."""
    objects = Loader().load_dict(
        {
            "schema_version": "v1",
            "bundle": "test",
            "dialect": "duckdb",
            "generation_meta": {},
            "datasets": [
                {
                    "name": "events",
                    "source": {
                        "location": '"physical_events"',
                        "columns": [{"name": "id", "datatype": "VARCHAR(16)"}],
                    },
                    "calculations": [
                        {"name": "bucket", "expr": " 7 // 2 /* bucket */ ", "datatype": "INTEGER"}
                    ],
                    "relationships": [
                        {
                            "name": "event",
                            "target": "event",
                            "key": [{"name": "id", "expr": " id "}],
                        }
                    ],
                }
            ],
            "entities": [
                {
                    "name": "event",
                    "key": [{"name": "id", "datatype": "VARCHAR(16)"}],
                    "sources": [{"dataset": "events", "on": " id = :id "}],
                    "attributes": [
                        {"name": "name", "expr": " events.id ", "datatype": "VARCHAR(16)"}
                    ],
                }
            ],
            "constellations": [
                {
                    "name": "activity",
                    "roles": [{"name": "event", "datatype": "REF(event)"}],
                    "metrics": [
                        {"name": "count", "expr": " count(events.id) ", "datatype": "BIGINT"}
                    ],
                    "facts": [
                        {"dataset": "events", "roles": [{"name": "event", "expr": " event "}]}
                    ],
                }
            ],
        }
    )
    sources: dict[str, tuple[exp.Expr | None, ...]] = {}
    for obj in objects:
        match obj:
            case Table():
                sources["table"] = (obj.location,)
            case Column():
                sources["column"] = (obj.datatype,)
                assert obj.datatype == exp.DataType.build("TEXT")
            case Calculation():
                sources["calculation"] = (obj.expr, obj.datatype)
            case Relationship():
                sources["relationship"] = (obj.key[names.name("id")],)
            case Entity():
                sources["entity"] = (obj.key[names.name("id")].datatype,)
            case Source():
                sources["source"] = (obj.on,)
            case Attribute():
                sources["attribute"] = (obj.expr, obj.datatype)
            case Role():
                sources["role"] = (obj.datatype,)
            case Metric():
                sources["metric"] = (obj.expr, obj.datatype)
            case Assignment():
                sources["assignment"] = (obj.expr,)

    expected = {
        "table": ('"physical_events"',),
        "column": ("VARCHAR(16)",),
        "calculation": (" 7 // 2 /* bucket */ ", "INTEGER"),
        "relationship": (" id ",),
        "entity": ("VARCHAR(16)",),
        "source": (" id = :id ",),
        "attribute": (" events.id ", "VARCHAR(16)"),
        "role": ("REF(event)",),
        "metric": (" count(events.id) ", "BIGINT"),
        "assignment": (" event ",),
    }
    assert sources.keys() == expected.keys()
    for name, expressions in sources.items():
        for expression, sql in zip(expressions, expected[name], strict=True):
            assert expression is not None
            assert expression.meta["sql"] == sql
            # As written, so it can be parsed again with another normalization strategy.
            assert expression.meta["dialect"] == "duckdb"


@pytest.mark.parametrize(
    ("source", "message"),
    [
        ({"location": "t", "sql": "SELECT 1"}, "requires `location` and no `sql`"),
        ({"type": "sql", "location": "t"}, "requires `sql` and no `location`"),
    ],
)
def test_loader_rejects_a_source_that_does_not_match_its_type(
    source: dict[str, str], message: str
) -> None:
    fragment = {
        "schema_version": "v1",
        "bundle": "test",
        "dialect": "duckdb",
        "generation_meta": {},
        "datasets": [{"name": "events", "source": source}],
    }
    with pytest.raises(ValueError, match=message):
        Loader().load_dict(fragment)


def test_loader_keeps_a_datasets_label_and_description() -> None:
    objects = Loader().load_dict(
        {
            "schema_version": "v1",
            "bundle": "test",
            "dialect": "duckdb",
            "generation_meta": {},
            "datasets": [
                {
                    "name": "events",
                    "label": "Events",
                    "description": "One row per event.",
                    "source": {"type": "sql", "sql": "SELECT 1 AS id"},
                }
            ],
        }
    )
    (dataset,) = objects
    assert (dataset.label, dataset.description) == ("Events", "One row per event.")


def test_loader_makes_a_fact_of_each_assignment() -> None:
    """A fact is named by its alias, in the constellation's namespace, else by its dataset."""
    objects = Loader().load_dict(
        {
            "schema_version": "v1",
            "bundle": "test",
            "dialect": "duckdb",
            "constellations": [
                {
                    "name": "crm.growth",
                    "facts": [
                        {
                            "dataset": "web.events",
                            "alias": "Visits",
                            "roles": [{"name": "at", "expr": "visited_at"}],
                        },
                        {
                            "dataset": "web.events",
                            "alias": "signups",
                            "roles": [{"name": "at", "expr": "signed_up_at"}],
                        },
                        {"dataset": "web.events", "roles": [{"name": "at", "expr": "seen_at"}]},
                        {"dataset": "web.pageviews"},
                    ],
                }
            ],
        }
    )

    # Each assignment entry is a fact, even without roles.
    facts = [obj for obj in objects if isinstance(obj, Fact)]
    assert [(fact.name, fact.dataset) for fact in facts] == [
        (names.table("crm.visits"), names.table("web.events")),
        (names.table("crm.signups"), names.table("web.events")),
        (names.table("web.events"), names.table("web.events")),
        (names.table("web.pageviews"), names.table("web.pageviews")),
    ]
    assignments = [obj for obj in objects if isinstance(obj, Assignment)]
    assert [assignment.fact for assignment in assignments] == [fact.name for fact in facts[:3]]


def test_loader_keeps_every_objects_meta() -> None:
    """A fragment's free-form `meta`, e.g. a retrieval policy, reaches the object it's on."""
    objects = Loader().load_dict(
        {
            "schema_version": "v1",
            "bundle": "test",
            "dialect": "duckdb",
            "generation_meta": {},
            "datasets": [
                {
                    "name": "events",
                    "meta": {"retrieval": {"themes": ["title"]}},
                    "source": {
                        "location": "t",
                        "columns": [{"name": "id", "meta": {"preview_chars": 600}}],
                    },
                    "calculations": [{"name": "n", "expr": "COUNT(id)", "meta": {"k": "calc"}}],
                    "relationships": [
                        {
                            "name": "e",
                            "target": "event",
                            "key": [{"name": "id", "expr": "id"}],
                            "meta": {"k": "rel"},
                        }
                    ],
                }
            ],
            "entities": [
                {
                    "name": "event",
                    "label": "Event",
                    "description": "Something that happened.",
                    "meta": {"k": "entity"},
                    "key": [{"name": "id"}],
                    "sources": [{"dataset": "events", "on": "id = :id", "meta": {"k": "source"}}],
                    "attributes": [{"name": "a", "expr": "events.id", "meta": {"k": "attr"}}],
                }
            ],
            "constellations": [
                {
                    "name": "c",
                    "meta": {"k": "constellation"},
                    "roles": [{"name": "r", "meta": {"k": "role"}}],
                    "metrics": [{"name": "m", "expr": "AGG(events.n)", "meta": {"k": "metric"}}],
                    "facts": [
                        {
                            "dataset": "events",
                            "meta": {"k": "fact"},
                            "roles": [
                                {"name": "r", "expr": "id", "label": "R", "meta": {"k": "assign"}}
                            ],
                        }
                    ],
                }
            ],
        }
    )
    metas = {type(obj).__name__: obj.meta for obj in objects}
    assert metas == {
        "Table": {"retrieval": {"themes": ["title"]}},
        "Column": {"preview_chars": 600},
        "Calculation": {"k": "calc"},
        "Relationship": {"k": "rel"},
        "Entity": {"k": "entity"},
        "Source": {"k": "source"},
        # And the keys of its column's it doesn't set, as it reads only that column.
        "Attribute": {"preview_chars": 600, "k": "attr"},
        "Constellation": {"k": "constellation"},
        "Role": {"k": "role"},
        "Metric": {"k": "metric"},
        "Fact": {"k": "fact"},
        "Assignment": {"k": "assign"},
    }
    entity = next(obj for obj in objects if isinstance(obj, Entity))
    assert (entity.label, entity.description) == ("Event", "Something that happened.")
    assignment = next(obj for obj in objects if isinstance(obj, Assignment))
    assert assignment.label == "R"


def test_loader_reads_import_fields_as_a_rule_or_a_list() -> None:
    objects = Loader().load_dict(
        {
            "schema_version": "v1",
            "bundle": "test",
            "dialect": "duckdb",
            "generation_meta": {},
            "constellations": [
                {"name": "core"},
                {
                    "name": "marketing",
                    "imports": [
                        {"constellation": "core", "fields": "revenue"},
                        {"constellation": "core", "fields": ["*", "!refunds"]},
                    ],
                },
            ],
        }
    )

    assert objects[-1] == Constellation(
        name=names.table("marketing"),
        imports=[
            Import(
                constellation=names.table("core"), fields=(Include(field=names.name("revenue")),)
            ),
            Import(
                constellation=names.table("core"),
                fields=(IncludeAll(), Exclude(field=names.name("refunds"))),
            ),
        ],
    )


def test_loader_rejects_empty_import_fields() -> None:
    fragment = {
        "schema_version": "v1",
        "bundle": "test",
        "dialect": "duckdb",
        "generation_meta": {},
        "constellations": [
            {"name": "core"},
            {"name": "marketing", "imports": [{"constellation": "core", "fields": []}]},
        ],
    }

    with pytest.raises(msgspec.ValidationError, match="length >= 1"):
        Loader().load_dict(fragment)


@pytest.mark.parametrize(
    ("sql", "error"),
    [
        ("SELECT {{ undeclared }} AS id", UndefinedError),  # every variable must be a parameter
        ("SELECT {{ limit }} AS id FROM", ParseError),  # rendered with defaults, it must parse
    ],
)
def test_loader_validates_a_template_with_its_defaults(sql: str, error: type[Exception]) -> None:
    fragment = {
        "schema_version": "v1",
        "bundle": "test",
        "dialect": "duckdb",
        "generation_meta": {},
        "datasets": [
            {
                "name": "events",
                "parameters": [{"name": "limit", "datatype": "INT", "default": "10"}],
                "source": {"type": "sql", "sql": sql},
            }
        ],
    }
    with pytest.raises(error):
        Loader().load_dict(fragment)


def test_loader_loads_inline_pages() -> None:
    objects = Loader().load_dict(
        {
            "schema_version": "v1",
            "bundle": "test",
            "dialect": "duckdb",
            "generation_meta": {},
            "pages": [
                {
                    "name": "guides/sales",
                    "label": "Sales",
                    "description": "How we sell",
                    "content": "# Sales\n[revenue](metric:sales:revenue)",
                }
            ],
        }
    )

    assert objects == [
        Page(
            dialect=names.DIALECT,
            normalization_strategy=names.STRATEGY,
            name="guides/sales",
            label="Sales",
            description="How we sell",
            content="# Sales\n[revenue](metric:sales:revenue)",
        )
    ]


def test_loader_requires_page_paths_to_be_resolved() -> None:
    fragment = {
        "schema_version": "v1",
        "bundle": "test",
        "dialect": "duckdb",
        "generation_meta": {},
        "pages": [{"name": "sales", "path": "sales.md"}],
    }

    with pytest.raises(ValueError, match="load it through a `Bundle`"):
        Loader().load_dict(fragment)


def test_loader_skips_a_dataset_without_a_source() -> None:
    """A dataset without a source only extends one another fragment defines."""
    objects = Loader().load_dict(
        {
            "schema_version": "v1",
            "bundle": "test",
            "dialect": "duckdb",
            "generation_meta": {},
            "datasets": [
                {"name": "orders", "calculations": [{"name": "order_count", "expr": "COUNT(1)"}]}
            ],
        }
    )

    assert [obj.id.text() for obj in objects] == ["f:public:orders:order_count"]


def test_loader_rejects_parameters_without_a_source() -> None:
    fragment = {
        "schema_version": "v1",
        "bundle": "test",
        "dialect": "duckdb",
        "generation_meta": {},
        "datasets": [{"name": "orders", "parameters": [{"name": "since", "datatype": "DATE"}]}],
    }

    with pytest.raises(ValueError, match="parameters but no source"):
        Loader().load_dict(fragment)


def test_loader_defaults_generation_meta() -> None:
    """Hand-written fragments, e.g. one small file per team, can omit `generation_meta`."""
    objects = Loader().load_dict(
        {
            "schema_version": "v1",
            "bundle": "test",
            "dialect": "duckdb",
            "datasets": [{"name": "orders", "source": {"location": "db.orders"}}],
        }
    )

    assert [obj.id.text() for obj in objects] == ["t:public:orders"]


@pytest.mark.parametrize(
    ("sections", "message"),
    [
        (
            {"datasets": [{"name": "orders"}, {"name": "orders"}]},
            "`datasets` has 'orders' twice",
        ),
        (
            {
                "datasets": [
                    {
                        "name": "orders",
                        "calculations": [
                            {"name": "revenue", "expr": "SUM(amount)"},
                            {"name": "revenue", "expr": "SUM(price)"},
                        ],
                    }
                ]
            },
            "`datasets.orders.calculations` has 'revenue' twice",
        ),
        (
            {
                "entities": [
                    {
                        "name": "customer",
                        "sources": [
                            {"dataset": "customers", "on": "id = :id"},
                            {"dataset": "customers", "on": "customer_id = :id"},
                        ],
                    }
                ]
            },
            "`entities.customer.sources` has 'customers' twice",
        ),
        (
            {
                "constellations": [
                    {
                        "name": "sales",
                        "facts": [
                            {"dataset": "orders", "roles": [{"name": "customer", "expr": "a"}]},
                            {"dataset": "orders", "roles": [{"name": "region", "expr": "b"}]},
                        ],
                    }
                ]
            },
            "`constellations.sales.facts` has 'orders' twice",
        ),
        (
            {
                "constellations": [
                    {
                        "name": "sales",
                        "facts": [
                            {"dataset": "events", "alias": "visits", "roles": []},
                            {"dataset": "orders", "alias": "visits", "roles": []},
                        ],
                    }
                ]
            },
            "`constellations.sales.facts` has 'visits' twice",
        ),
        (
            {
                "constellations": [
                    {
                        "name": "sales",
                        "facts": [
                            {"dataset": "orders", "roles": []},
                            {"dataset": "events", "alias": "orders", "roles": []},
                        ],
                    }
                ]
            },
            "`constellations.sales.facts` has 'orders' twice",
        ),
    ],
)
def test_loader_rejects_a_name_used_twice(sections: dict[str, Any], message: str) -> None:
    fragment = {"schema_version": "v1", "bundle": "test", "dialect": "duckdb", **sections}

    with pytest.raises(msgspec.ValidationError, match=message):
        Loader().load_dict(fragment)


@pytest.mark.parametrize(
    ("sections", "message"),
    [
        (
            {"entities": [{"name": "customer", "key": [{"name": "id"}, {"name": "id"}]}]},
            "`entities.customer.key` has 'id' twice",
        ),
        (
            {
                "datasets": [
                    {
                        "name": "orders",
                        "relationships": [
                            {
                                "name": "customer",
                                "target": "customer",
                                "key": [
                                    {"name": "id", "expr": "customer_id"},
                                    {"name": "id", "expr": "buyer_id"},
                                ],
                            }
                        ],
                    }
                ]
            },
            "`relationships.customer.key` has 'id' twice",
        ),
    ],
)
def test_loader_rejects_a_key_column_named_twice(sections: dict[str, Any], message: str) -> None:
    fragment = {"schema_version": "v1", "bundle": "test", "dialect": "duckdb", **sections}

    with pytest.raises(msgspec.ValidationError, match=message):
        Loader().load_dict(fragment)


@pytest.mark.parametrize(
    ("dialect", "strategy", "ids"),
    [
        ("postgres", None, ["t:public:orders", "f:public:orders:Amount"]),
        ("snowflake", None, ["t:PUBLIC:ORDERS", "f:PUBLIC:ORDERS:Amount"]),
        ("clickhouse", None, ["t:public:Orders", "f:public:Orders:Amount"]),
        ("duckdb", None, ["t:public:orders", "f:public:orders:amount"]),
        # The registry's strategy, rather than the fragment dialect's.
        (
            "snowflake",
            NormalizationStrategy.LOWERCASE,
            ["t:public:orders", "f:public:orders:Amount"],
        ),
    ],
)
def test_loader_normalizes_names(
    dialect: str, strategy: NormalizationStrategy | None, ids: list[str]
) -> None:
    objects = Loader(strategy).load_dict(
        {
            "schema_version": "v1",
            "bundle": "test",
            "dialect": dialect,
            "datasets": [
                {"name": "Orders", "source": {"location": "t", "columns": [{"name": '"Amount"'}]}}
            ],
        }
    )

    assert [obj.id.text() for obj in objects] == ids


def _versions_fragment(key: list[Any], **dataset: Any) -> dict[str, Any]:
    """A fragment of one dataset of versioned rows, with `key`."""
    return {
        "schema_version": "v1",
        "bundle": "test",
        "dialect": "duckdb",
        "datasets": [
            {
                "name": "versions",
                "source": {
                    "location": "db.versions",
                    "columns": [{"name": "user_id"}, {"name": "valid_from"}, {"name": "valid_to"}],
                },
                "key": key,
                **dataset,
            }
        ],
    }


def test_loader_builds_a_dataset_key_of_fields_and_conditions() -> None:
    on = ":as_of >= valid_from AND :as_of < valid_to"
    fragment = _versions_fragment(
        [
            "user_id",
            {"params": [{"name": "as_of", "datatype": "TIMESTAMP"}], "on": on},
            {"on": ":region = 'us'"},
        ]
    )

    (dataset, *_) = Loader().load_dict(fragment)

    assert dataset == Table(
        name=names.table("versions"),
        location=parse_sql_with_source("db.versions", into=exp.Table),
        primary_key=DatasetKey(
            parts=(
                names.name("user_id"),
                KeyCondition(
                    on=parse_sql_with_source(on),
                    parameters={
                        names.name("as_of"): KeyParameter(
                            datatype=exp.DataType.build("TIMESTAMP", dialect="duckdb")
                        )
                    },
                ),
                KeyCondition(
                    on=parse_sql_with_source(":region = 'us'"),
                    parameters={names.name("region"): KeyParameter()},
                ),
            )
        ),
    )
    assert isinstance(dataset, Table)
    assert dataset.primary_key is not None
    assert dataset.primary_key.names() == tuple(map(names.name, ("user_id", "as_of", "region")))


def test_loader_builds_a_relationship_to_its_target() -> None:
    fragment = _versions_fragment(
        ["user_id"],
        relationships=[
            {
                "name": "user",
                "target": "users",
                "key": [{"name": "id", "expr": "user_id"}],
                "cardinality": "many_to_one",
                "always_matches": True,
            }
        ],
    )

    *_, relationship = Loader().load_dict(fragment)

    assert relationship == Relationship(
        dataset=names.table("versions"),
        name=names.name("user"),
        target=names.table("users"),
        key={names.name("id"): parse_sql_with_source("user_id")},
        cardinality=Cardinality.MANY_TO_ONE,
        always_matches=True,
    )


def test_loader_rejects_a_key_without_a_source() -> None:
    fragment = {
        "schema_version": "v1",
        "bundle": "test",
        "dialect": "duckdb",
        "datasets": [{"name": "orders", "key": ["order_id"]}],
    }

    with pytest.raises(ValueError, match="key but no source"):
        Loader().load_dict(fragment)


def test_loader_normalizes_dataset_key_names() -> None:
    """Unquoted names are upper case in snowflake, placeholders and parameters too."""
    fragment = {
        **_versions_fragment(
            [
                "user_id",
                {"params": [{"name": "as_of"}], "on": ":as_of >= valid_from"},
                {"on": ":Region = 'us'"},
            ]
        ),
        "dialect": "snowflake",
    }

    (dataset, *_) = Loader().load_dict(fragment)

    key = cast(Table, dataset).primary_key
    assert key is not None
    assert [name.name for name in key.names()] == ["USER_ID", "AS_OF", "REGION"]
