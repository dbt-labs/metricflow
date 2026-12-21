from __future__ import annotations

import logging
import re
import shutil
from collections.abc import Iterator
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb
import lkml
import msgspec
import pytest
import sqlglot
import yaml
from sqlglot import exp

from metricflow_sql import __version__
from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.compiler.compiler import Compiler
from metricflow_sql.converters.lookml import (
    Conversion,
    _regular_midnight,
    _regular_midnights,
    convert,
    dbt_yaml,
    write_dbt_yaml,
)
from metricflow_sql.registry.operation import Batch, Insert
from metricflow_sql.schemas.bundle import Bundle, load_bundle
from metricflow_sql.schemas.load import Fragment, Loader
from metricflow_sql.testing import names

logger = logging.getLogger(__name__)

MODEL = Path(__file__).parent / "lookml" / "shop.model.lkml"
DASHBOARD = MODEL.parent / "shop.dashboard.lookml"


# Every explore, so each reads views the others share, e.g. `customers` reads `accounts`. The
# dashboard's custom measures keep `annual_revenue` and `free_customers` Looker's.
@pytest.fixture(scope="module")
def conversion() -> Conversion:
    return convert(
        MODEL,
        [],
        user_attributes={"schema": "analytics"},
        connection="metricflow",
        dashboards=(DASHBOARD,),
    )


def _custom_measures(tmp_path: Path, *based_on: str) -> tuple[Path]:
    """A dashboard with a custom measure built on each of `based_on`, e.g. `orders.amount`."""
    measures = [
        {"category": "measure", "based_on": field, "measure": f"custom_{i}", "type": "sum"}
        for i, field in enumerate(based_on)
    ]
    dashboard = tmp_path / "custom.dashboard.lookml"
    dashboard.write_text(
        yaml.safe_dump(
            [{"dashboard": "custom", "elements": [{"model": "shop", "dynamic_fields": measures}]}]
        )
    )
    return (dashboard,)


@pytest.fixture(scope="module")
def warehouse() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duckdb.connect()
    # Looker's symmetric aggregates read a hash's hex digits with Trino's FROM_BASE, which DuckDB
    # lacks.
    connection.execute("CREATE MACRO from_base(digits, radix) AS CAST('0x' || digits AS UBIGINT)")
    connection.execute("ATTACH ':memory:' AS shop")
    connection.execute("CREATE SCHEMA shop.analytics")
    connection.execute(
        """
        CREATE TABLE shop.analytics.revenue AS SELECT * FROM (VALUES
          ('a', DATE '2025-01-01', DATE '2025-01-01', 100, true, 'Pro', 'x', [{'hierarchy_email': 'x'}, {'hierarchy_email': 'm1'}]),
          ('a', DATE '2025-02-01', DATE '2025-01-01', 0, true, 'Pro', 'x', [{'hierarchy_email': 'x'}, {'hierarchy_email': 'm1'}]),
          ('b', DATE '2025-01-01', DATE '2024-06-01', 50, false, 'Free_trial', 'y', [{'hierarchy_email': 'y'}, {'hierarchy_email': 'm1'}]),
          ('b', DATE '2025-02-01', DATE '2024-06-01', 70, false, 'free_x', 'y', [{'hierarchy_email': 'y'}, {'hierarchy_email': 'm1'}]),
          ('c', DATE '2025-02-01', DATE '2025-02-01', 30, false, 'Enterprise', 'z', [{'hierarchy_email': 'z'}, {'hierarchy_email': 'm2'}]),
          ('c', DATE '2025-01-01', DATE '2025-02-01', NULL, false, NULL, 'z', [{'hierarchy_email': 'z'}, {'hierarchy_email': 'm2'}])
        ) AS t(account_id, month, first_started_month, revenue, is_cbp, tier, owner, managers)
        """
    )
    connection.execute(
        """
        CREATE TABLE shop.analytics.accounts AS SELECT * FROM (VALUES
          ('a', 'ca', 'EU', 10), ('b', 'cb', 'US', 500), ('c', 'cc', 'US', 50)
        ) AS t(account_id, composite_id, region, employees)
        """
    )
    connection.execute(
        """
        CREATE TABLE shop.analytics.account_facts AS SELECT * FROM (VALUES
          ('ca', TIMESTAMP '2024-12-01', 'gold'),
          ('cb', TIMESTAMP '2024-12-15', 'silver'),
          ('cc', TIMESTAMP '2025-01-01', 'silver')
        ) AS t(composite_id, onboarded_at, tier)
        """
    )
    connection.execute(
        """
        CREATE TABLE shop.analytics.region_history AS SELECT * FROM (VALUES
          ('a', TIMESTAMP '2025-12-31', 'FY26-H1', 'EMEA'),
          ('a', TIMESTAMP '2025-12-31', 'FY25-H2', 'OLD'),
          ('b', TIMESTAMP '2025-12-31', 'FY26-H1', 'AMER')
        ) AS t(account_id, aligned_at, period, history_region)
        """
    )
    yield connection
    connection.close()


def _member(collection: list[dict[str, Any]], name: str) -> dict[str, Any]:
    """The member of a fragment's named collection named `name`."""
    (member,) = (member for member in collection if member["name"] == name)
    return member


def _shape(member: Any) -> Any:
    """`member`, or a list of them, without the docs the converter carries over: `label`,
    `description` and `meta`, which `test_conversion_carries_labels_descriptions_and_origins`
    checks."""
    if isinstance(member, list):
        return [_shape(m) for m in member]
    return {k: v for k, v in member.items() if k not in ("label", "description", "meta")}


def _names(collection: list[dict[str, Any]]) -> list[str]:
    return [member["name"] for member in collection]


def _compiler(conversion: Conversion, dialect: str) -> Compiler:
    registry = names.registry()
    registry.apply(Batch([Insert(o) for o in Loader().load_dict(conversion.fragment)]))
    return Compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}),
        catalog="metrics",
        db="public",
        input_dialect="trino",
        output_dialect=dialect,
    )


def test_converted_explore_reads_its_view_name(warehouse: duckdb.DuckDBPyConnection) -> None:
    conversion = convert(
        MODEL, ["customers"], user_attributes={"schema": "analytics"}, connection="metricflow"
    )
    sql = """
        SELECT accounts.region AS "accounts.region",
          AGG(accounts.large_account_count) AS "accounts.large_account_count"
        FROM metrics.public.accounts(min_employees => 100) AS accounts
        GROUP BY 1
        ORDER BY 1
    """
    assert warehouse.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall() == [
        ("EU", 0),
        ("US", 1),
    ]


def test_conversion_reports_what_it_skips(conversion: Conversion) -> None:
    assert conversion.skipped == {
        "Liquid": ["revenue.owner_label", "accounts.region_label"],
        "references a skipped field": ["revenue.owner_label_upper"],
        "case without else": ["revenue.tier_group"],
        "filter on a date": ["revenue.recent_rows"],
        "filter on a string": ["revenue.not_null_text_rows", "revenue.empty_tier_rows"],
    }


def test_conversion_reads_a_column_named_like_a_keyword(tmp_path: Path) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: finished { sql: ${TABLE}.end ;; }
          dimension: status { sql: ${TABLE}.status ;; }
          dimension: region { type: string }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    orders = _member(conversion.fragment["datasets"], "orders")
    # A dimension that's its column is the column, not a calculation.
    assert _shape(orders["calculations"]) == [{"name": "finished", "expr": "`end`"}]
    # Without SQL, a dimension is Looker's default, its view's column of its name.
    assert _names(orders["source"]["columns"]) == ["end", "status", "region"]
    assert conversion.skipped == {}


@pytest.mark.parametrize(
    "field_only_join",
    [
        "join: helpers {}",
        "join: helpers { sql_on: ;; }",
        "join: helpers { sql: ;; relationship: one_to_one view_label: Helpers }",
    ],
)
def test_source_less_field_only_join_is_skipped_with_its_valid_sibling(
    tmp_path: Path, field_only_join: str
) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes }
        }
        """
    )
    (tmp_path / "items.view.lkml").write_text(
        """
        view: items {
          sql_table_name: shop.items ;;
          dimension: order_id {}
        }
        """
    )
    (tmp_path / "helpers.view.lkml").write_text(
        """
        view: helpers {
          dimension: has_order { type: yesno sql: ${orders.id} > 0 ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          FIELD_ONLY_JOIN
          fields: [orders.id, helpers.has_order, items.order_id]
          join: items { sql_on: ${orders.id} = ${items.order_id} ;; }
        }
        """.replace("FIELD_ONLY_JOIN", field_only_join)
    )

    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )

    assert _names(conversion.fragment["datasets"]) == ["orders", "items"]
    relationships = _member(conversion.fragment["datasets"], "orders")["relationships"]
    assert [relationship["target"] for relationship in relationships] == ["items"]
    explore = _member(lkml.load(conversion.lookml["shop.model.lkml"])["explores"], "orders")
    assert explore["fields"] == ["orders.id", "items.order_id"]
    assert [join["name"] for join in explore["joins"]] == ["items"]
    assert conversion.skipped == {"source-less join without a predicate": ["helpers"]}


@pytest.mark.parametrize("dependency", ["always_join: [helpers]", "required_joins: [helpers]"])
def test_required_field_only_join_without_a_predicate_is_an_error(
    tmp_path: Path, dependency: str
) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        "view: orders { sql_table_name: shop.orders ;; dimension: id { primary_key: yes } }"
    )
    (tmp_path / "helpers.view.lkml").write_text(
        "view: helpers { dimension: has_order { type: yesno sql: ${orders.id} > 0 ;; } }"
    )
    if dependency.startswith("always_join"):
        explore = f"{dependency} join: helpers {{}}"
    else:
        explore = (
            "join: helpers {} join: items { sql_on: ${orders.id} = ${items.order_id} ;; "
            f"{dependency} }}"
        )
        (tmp_path / "items.view.lkml").write_text(
            "view: items { sql_table_name: shop.items ;; dimension: order_id {} }"
        )
    (tmp_path / "shop.model.lkml").write_text(f'include: "*.view"\nexplore: orders {{ {explore} }}')

    with pytest.raises(ValueError, match=r"orders's join helpers: no convertible predicate"):
        convert(tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow")


@pytest.mark.parametrize("dependency", ["always_join: [helpers]", "required_joins: [helpers]"])
@pytest.mark.parametrize("relationship", ["one_to_many", "cross"])
def test_required_keyless_one_to_many_join_without_a_predicate_is_an_error(
    tmp_path: Path, dependency: str, relationship: str
) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        "view: orders { sql_table_name: shop.orders ;; dimension: id { primary_key: yes } }"
    )
    (tmp_path / "helpers.view.lkml").write_text(
        "view: helpers { dimension: has_order { type: yesno sql: ${orders.id} > 0 ;; } }"
    )
    if dependency.startswith("always_join"):
        explore = f"{dependency} join: helpers {{ relationship: {relationship} }}"
    else:
        (tmp_path / "items.view.lkml").write_text(
            "view: items { sql_table_name: shop.items ;; dimension: order_id {} }"
        )
        explore = (
            f"join: helpers {{ relationship: {relationship} }} "
            "join: items { sql_on: ${orders.id} = ${items.order_id} ;; "
            f"{dependency} }}"
        )
    (tmp_path / "shop.model.lkml").write_text(f'include: "*.view"\nexplore: orders {{ {explore} }}')

    with pytest.raises(ValueError, match=r"orders's join helpers: no convertible predicate"):
        convert(tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow")


def test_keyless_one_to_many_join_without_a_predicate_keeps_its_skip_diagnostic(
    tmp_path: Path,
) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        "view: orders { sql_table_name: shop.orders ;; dimension: id { primary_key: yes } }"
    )
    (tmp_path / "helpers.view.lkml").write_text(
        "view: helpers { dimension: has_order { type: yesno sql: ${orders.id} > 0 ;; } }"
    )
    (tmp_path / "shop.model.lkml").write_text(
        """include: "*.view"
explore: orders {
  join: helpers {
    sql: LEFT JOIN shop.helpers ;;
    relationship: one_to_many
  }
}"""
    )

    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )

    assert _names(conversion.fragment["datasets"]) == ["orders"]
    assert conversion.skipped == {"one_to_many join without a primary key": ["helpers"]}


@pytest.mark.parametrize(
    ("field_entry", "join"),
    [
        ("helpers.has_order", "join: helpers {}"),
        ("-helpers.has_order", "join: helpers {}"),
        ("helper_alias.has_order", "join: helper_alias { from: helpers }"),
    ],
)
def test_field_only_join_pruning_does_not_change_a_shared_view_definition(
    tmp_path: Path, field_entry: str, join: str
) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes }
          measure: orders_count { type: count drill_fields: [id, helpers.has_order] }
        }
        """
    )
    (tmp_path / "helpers.view.lkml").write_text(
        "view: helpers { dimension: has_order { type: yesno sql: ${orders.id} > 0 ;; } }"
    )
    (tmp_path / "accounts.view.lkml").write_text(
        "view: accounts { sql_table_name: shop.accounts ;; dimension: id { primary_key: yes } }"
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          fields: [orders.orders_count, FIELD_ENTRY]
          JOIN_DECLARATION
        }
        explore: accounts {
          join: orders { sql_on: ${accounts.id} = ${orders.id} ;; }
        }
        """.replace("FIELD_ENTRY", field_entry).replace("JOIN_DECLARATION", join)
    )

    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )

    parsed_views = lkml.load(conversion.lookml["orders.view.lkml"])["views"]
    (orders,) = parsed_views
    assert orders["measures"][0]["drill_fields"] == ["id", "helpers.has_order"]
    explores = lkml.load(conversion.lookml["shop.model.lkml"])["explores"]
    by_name = {explore["name"]: explore for explore in explores}
    assert by_name["orders"]["fields"] == ["orders.orders_count"]
    assert [join["name"] for join in by_name["accounts"]["joins"]] == ["orders"]


@pytest.mark.parametrize(
    "declaration",
    [
        "foreign_key: id",
        "sql_foreign_key: ${orders.id} ;;",
        "type: inner",
        "sql_where: ${orders.id} > 0 ;;",
        "sql: LEFT JOIN shop.other ;;",
    ],
)
def test_source_less_join_with_declared_semantics_is_an_error(
    tmp_path: Path, declaration: str
) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        "view: orders { sql_table_name: shop.orders ;; dimension: id { primary_key: yes } }"
    )
    (tmp_path / "helpers.view.lkml").write_text(
        "view: helpers { dimension: has_order { type: yesno sql: ${orders.id} > 0 ;; } }"
    )
    (tmp_path / "shop.model.lkml").write_text(
        f"""include: "*.view"
explore: orders {{
  join: helpers {{ {declaration} }}
}}
"""
    )

    with pytest.raises(ValueError, match=r"orders.*join helpers.*predicate"):
        convert(tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow")


@pytest.mark.parametrize("source", ["sql_table_name: shop.helpers ;;", ""])
def test_physical_join_without_a_predicate_has_an_explore_error(
    tmp_path: Path, source: str
) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        "view: orders { sql_table_name: shop.orders ;; dimension: id { primary_key: yes } }"
    )
    (tmp_path / "helpers.view.lkml").write_text(f"view: helpers {{ {source} dimension: id {{}} }}")
    (tmp_path / "shop.model.lkml").write_text(
        'include: "*.view"\nexplore: orders { join: helpers {} }'
    )

    with pytest.raises(ValueError, match=r"orders.*join helpers.*predicate"):
        convert(tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow")


def test_unquoted_parameter_substitution_skips_only_the_unsupported_field(tmp_path: Path) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          parameter: grain {
            type: unquoted
            default_value: month
            allowed_value: { label: "Month" value: "month" }
          }
          dimension: id { sql: ${TABLE}.id ;; }
          dimension: grain_selected {
            type: yesno
            sql: {% if grain._parameter_value == 'month' %}1{% else %}0{% endif %} ;;
          }
          dimension: selected_grain { sql: {% parameter grain %} ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')

    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )

    orders = _member(conversion.fragment["datasets"], "orders")
    assert _names(orders["source"]["columns"]) == ["id"]
    assert _shape(orders["calculations"]) == [
        {"name": "grain_selected", "expr": "CASE WHEN :grain_is_month THEN 1 ELSE 0 END"}
    ]
    assert _member(orders["parameters"], "grain_is_month") == {
        "name": "grain_is_month",
        "datatype": "BOOL",
        "default": "TRUE",
    }
    assert "grain" not in _names(orders["parameters"])
    (view,) = lkml.load(conversion.lookml["orders.view.lkml"])["views"]
    assert {parameter["name"] for parameter in view["parameters"]} == {"grain"}
    assert conversion.skipped == {"unquoted parameter substitution": ["orders.selected_grain"]}


def test_derived_table_rejects_an_unquoted_parameter_substitution(tmp_path: Path) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          parameter: grain { type: unquoted default_value: month }
          derived_table: {
            sql: SELECT {% parameter grain %} AS period ;;
          }
          dimension: period { sql: ${TABLE}.period ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')

    with pytest.raises(
        ValueError,
        match=r"orders's derived_table uses unquoted parameter grain, which can't be bound in source SQL",
    ):
        convert(tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow")


def test_a_field_named_with_capitals_is_its_column_as_the_fragment_s_dialect_names_it(
    tmp_path: Path,
) -> None:
    # Looker's names are case-sensitive, while BigQuery's `qualify_for_X_day_policy` and
    # `qualify_for_x_day_policy` are one column, as are `is_BDR` and `is_bdr`.
    (tmp_path / "issues.view.lkml").write_text(
        """
        view: issues {
          sql_table_name: shop.issues ;;
          dimension: id { primary_key: yes }
          dimension: qualify_for_X_day_policy {
            type: yesno
            description: "Whether the issue falls under the policy."
            sql: ${TABLE}.qualify_for_X_day_policy ;;
          }
          dimension: is_BDR { type: yesno description: "Whether a BDR owns it." sql: ${TABLE}.is_bdr ;; }
          measure: qualifying { type: count filters: [qualify_for_X_day_policy: "yes"] }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: issues {}')
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    issues = _member(conversion.fragment["datasets"], "issues")
    assert _member(issues["source"]["columns"], "qualify_for_x_day_policy") == {
        "name": "qualify_for_x_day_policy",
        "description": "Whether the issue falls under the policy.",
    }
    assert _member(issues["source"]["columns"], "is_bdr")["description"] == "Whether a BDR owns it."
    assert _names(issues["calculations"]) == ["qualifying"]
    (view,) = lkml.load(conversion.lookml["issues.view.lkml"])["views"]
    assert {d["name"]: d["sql"] for d in view["dimensions"]} == {
        "id": "issues.id",
        "qualify_for_X_day_policy": "issues.qualify_for_x_day_policy",
        "is_BDR": "issues.is_bdr",
    }
    assert conversion.skipped == {}


def test_conversion_ignores_a_number_measure_s_filters(tmp_path: Path) -> None:
    # Looker only filters the measures that aggregate.
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { sql: ${TABLE}.id ;; }
          dimension: paid { type: yesno sql: ${TABLE}.paid ;; }
          measure: count { type: count }
          measure: doubled {
            type: number
            sql: ${count} * 2 ;;
            filters: [paid: "yes"]
            drill_fields: [id]
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    calculations = _member(conversion.fragment["datasets"], "orders")["calculations"]
    assert _shape(_member(calculations, "doubled")) == {"name": "doubled", "expr": "count * 2"}
    (orders,) = lkml.load(conversion.lookml["orders.view.lkml"])["views"]
    assert "html" not in {m["name"]: m for m in orders["measures"]}["doubled"]


def test_converted_join_keys_keep_their_references_precedence(tmp_path: Path) -> None:
    # Join keys read columns, so a reference expands to its SQL, which keeps its grouping.
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: net { sql: ${TABLE}.gross - ${TABLE}.fee ;; }
          dimension: doubled { sql: ${net} * 2 ;; }
          dimension: either { sql: ${TABLE}.a OR ${TABLE}.b ;; }
          dimension: both { sql: ${either} AND ${TABLE}.c ;; }
        }
        view: refunds {
          sql_table_name: shop.refunds ;;
          dimension: amount { sql: ${TABLE}.amount ;; }
          dimension: valid { sql: ${TABLE}.valid ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: refunds {
            sql_on: ${orders.doubled} = ${refunds.amount} AND ${orders.both} = ${refunds.valid} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    orders = _member(conversion.fragment["datasets"], "orders")
    relationship = _member(orders["relationships"], "refunds")
    assert relationship["key"] == [
        {"name": "amount", "expr": "(gross - fee) * 2"},
        {"name": "valid", "expr": "(a OR b) AND c"},
    ]


def test_converted_join_reads_the_joined_view_a_key_s_field_reads(tmp_path: Path) -> None:
    # `orders.activity` reads `ads`, which a key, reading only `orders`, can't: the join's `on`
    # compares it instead, reading `orders`' columns as keys.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: campaign_id { sql: ${TABLE}.campaign_id ;; }
          dimension_group: activity {
            type: time
            timeframes: [date]
            sql: coalesce(${TABLE}.ts, timestamp(${ads.day})) ;;
          }
        }
        view: ads {
          sql_table_name: shop.ads ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: campaign_id { sql: ${TABLE}.campaign_id ;; }
          dimension: day { type: date sql: ${TABLE}.day ;; }
          measure: total_clicks { type: sum sql: ${TABLE}.clicks ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: ads {
            sql_on: ${orders.campaign_id} = ${ads.campaign_id}
              AND ${orders.activity_date} = ${ads.day} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    orders = _member(conversion.fragment["datasets"], "orders")
    relationship = _member(orders["relationships"], "ads")
    assert relationship["key"] == [
        {"name": "campaign_id", "expr": "campaign_id"},
        {"name": "orders__ts", "expr": "ts"},
    ]
    ads = _member(conversion.fragment["datasets"], "ads")
    assert ads["unique_keys"] == [
        [
            "campaign_id",
            {
                "on": "DATE(CAST(coalesce(:orders__ts, timestamp(DATE(day))) AS DATETIME)) = DATE(day)"
            },
        ]
    ]

    # Order 2 has no time, so it reads each of its campaign's days, as Looker's join does.
    warehouse = duckdb.connect()
    warehouse.execute("CREATE SCHEMA shop")
    warehouse.execute(
        "CREATE TABLE shop.orders AS SELECT * FROM (VALUES (1, 10, TIMESTAMP '2025-01-01 09:00'),"
        " (2, 10, NULL), (3, 20, TIMESTAMP '2025-01-01 09:00')) AS t(id, campaign_id, ts)"
    )
    warehouse.execute(
        "CREATE TABLE shop.ads AS SELECT * FROM (VALUES (1, 10, DATE '2025-01-01', 5),"
        " (2, 10, DATE '2025-01-03', 7)) AS t(id, campaign_id, day, clicks)"
    )
    sql = """
        SELECT orders.id AS id, AGG(ads.total_clicks) AS clicks
        FROM metrics.public.orders AS orders GROUP BY 1 ORDER BY 1
    """
    plan = _compiler(conversion, "duckdb").compile(sql)
    assert warehouse.execute(plan.out_sql).fetchall() == [(1, 5), (2, 12), (3, 0)]


def test_converted_join_keys_its_parent_s_columns_and_parameters_apart(tmp_path: Path) -> None:
    # The field `day` and the column `day` are both keys, so they're named apart, and `:since`,
    # the parent's parameter, is a key too, as the joined dataset can't read it.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          parameter: since { type: date }
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: day { sql: date(${TABLE}.ts) ;; }
          dimension: activity_day { sql: coalesce(${TABLE}.day, ${ads.day}, {% parameter since %}) ;; }
        }
        view: ads {
          sql_table_name: shop.ads ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: day { sql: ${TABLE}.day ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: ads {
            sql_on: ${orders.day} = ${ads.day} AND ${orders.activity_day} = ${ads.day} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    orders = _member(conversion.fragment["datasets"], "orders")
    relationship = _member(orders["relationships"], "ads")
    assert relationship["key"] == [
        {"name": "day", "expr": "date(ts)"},
        {"name": "orders__day_2", "expr": "day"},
        {"name": "orders__since", "expr": ":since"},
    ]
    ads = _member(conversion.fragment["datasets"], "ads")
    assert ads["unique_keys"] == [
        ["day", {"on": "coalesce(:orders__day_2, day, :orders__since) = day"}]
    ]
    assert _compiler(conversion, "duckdb").compile(
        "SELECT ads.id AS id FROM metrics.public.orders(since => DATE '2025-01-01')"
        " AS orders GROUP BY 1"
    )


def test_conversion_reads_a_struct_s_field(tmp_path: Path) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: payload { sql: ${TABLE}.payload ;; }
          dimension: amount { sql: ${TABLE}.payload.amount ;; }
          dimension: currency { sql: ${payload}.currency ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert _shape(_member(conversion.fragment["datasets"], "orders")["calculations"]) == [
        {"name": "amount", "expr": "payload.amount"},
        {"name": "currency", "expr": "payload.currency"},
    ]


def test_conversion_reads_liquid_s_conditions_right_to_left(tmp_path: Path) -> None:
    # Liquid has no precedence: `a and b or c` is `a and (b or c)`.
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: a { sql: ${TABLE}.a ;; }
          dimension: b { sql: ${TABLE}.b ;; }
          dimension: c { sql: ${TABLE}.c ;; }
          dimension: picked {
            sql: {% if orders.a._in_query and orders.b._in_query or orders.c._in_query %}1{% else %}2{% endif %} ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    calculations = _member(conversion.fragment["datasets"], "orders")["calculations"]
    assert _shape(_member(calculations, "picked")) == {
        "name": "picked",
        "expr": "CASE WHEN :a_in_query AND (:b_in_query OR :c_in_query) THEN 1 ELSE 2 END",
    }


def test_conversion_preserves_filter_only_field_without_sql(tmp_path: Path) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: region { sql: ${TABLE}.region ;; }
          filter: region_input { type: string default_value: "emea" }
          filter: selected_region {
            type: string
            sql: {% condition region_input %} ${region} {% endcondition %} ;;
          }
          dimension: region_label {
            sql: CASE WHEN {% condition region_input %} ${region} {% endcondition %}
                 THEN 'selected' ELSE 'other' END ;;
          }
        }
        """
    )
    model = tmp_path / "shop.model.lkml"
    model.write_text('include: "*.view"\nexplore: orders {}')

    conversion = convert(model, [], user_attributes={}, connection="metricflow")

    view = _member(lkml.load(conversion.lookml["orders.view.lkml"])["views"], "orders")
    assert _member(view["filters"], "region_input") == {
        "name": "region_input",
        "type": "string",
        "default_value": "emea",
    }
    assert _member(view["filters"], "selected_region")["sql"] == (
        "{% condition region_input %} orders.region {% endcondition %}"
    )
    assert _names(view["dimensions"]) == ["region"]
    assert conversion.skipped == {"Liquid": ["orders.region_label"]}


def test_conversion_reads_a_liquid_condition_on_a_parameter_s_value(
    tmp_path: Path, shop: duckdb.DuckDBPyConnection
) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          parameter: refunds {
            type: unquoted
            default_value: "include"
            allowed_value: { value: "include" }
            allowed_value: { value: "exclude" }
          }
          measure: total_amount {
            type: sum
            sql: {% if refunds._parameter_value == 'include' %} ${TABLE}.amount {% else %} 0 {% endif %} ;;
          }
          dimension: refunds_label {
            sql: {% if refunds._parameter_value == 'in-full' %} 'full' {% else %} 'none' {% endif %} ;;
          }
          parameter: region { type: string default_value: "emea" }
          dimension: in_emea {
            sql: {% if region._parameter_value == 'emea' %} 'yes' {% else %} 'no' {% endif %} ;;
          }
          filter: refunded {
            sql: {% if refunds._parameter_value == 'only' %} ${TABLE}.amount < 0 {% endif %} ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    # A flag's name reads the value, and `in-full` would read like `in_full`.
    assert conversion.skipped == {"Liquid": ["orders.refunds_label"]}
    # Looker renders the conditions, so the converted LookML passes them as flags, but a filter's
    # it renders itself.
    explore = _member(lkml.load(conversion.lookml["shop.model.lkml"])["explores"], "orders")
    assert explore["sql_table_name"] == (
        "metrics.public.orders(region_is_emea => "
        "{% if orders.region._parameter_value == 'emea' %}TRUE{% else %}NULL{% endif %}, "
        "refunds_is_include => "
        "{% if orders.refunds._parameter_value == 'include' %}TRUE{% else %}NULL{% endif %})"
    )
    # Other clients leave the flags out, so an unquoted parameter's default is TRUE. Looker quotes
    # a string parameter's value, e.g. `'emea'`, so its condition is never true.
    assert _member(conversion.fragment["datasets"], "orders")["parameters"] == [
        {"name": "region_is_emea", "datatype": "BOOL", "default": None},
        {"name": "refunds_is_include", "datatype": "BOOL", "default": "TRUE"},
    ]

    def total(flag: str) -> list[tuple[Any, ...]]:
        sql = (
            "SELECT AGG(orders.total_amount)"
            f" FROM metrics.public.orders(refunds_is_include => {flag}) AS orders"
        )
        return shop.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    assert total("TRUE") == [(180,)]
    assert total("NULL") == [(0,)]
    # Other clients get the parameter's default.
    sql = "SELECT AGG(orders.total_amount) FROM metrics.public.orders AS orders"
    assert shop.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall() == [(180,)]


def test_converted_lookml_keeps_a_custom_measure_s_measure_s_type_and_filters(
    conversion: Conversion,
) -> None:
    # Looker filters a custom measure only on a measure it aggregates itself, so one a
    # dashboard's custom measure is built on, here in a merged query, keeps its type: Looker
    # aggregates its hidden value and applies its filters.
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    measures = {measure["name"]: measure for measure in revenue["measures"]}
    free_customers = measures["free_customers"]
    assert free_customers["type"] == "count_distinct"
    assert free_customers["sql"] == "${free_customers_value}"
    assert free_customers["filters__all"] == [[{"revenue.is_cbp": "no"}, {"tier": "Free_%"}]]
    # Looker adds its filters to its drill itself.
    assert "html" not in free_customers
    assert measures["annual_revenue"]["sql"] == "${annual_revenue_value}"
    # Any other is a number over its metric, which applies its filters.
    assert (measures["Revenue"]["type"], measures["Revenue"]["sql"]) == (
        "number",
        # Named apart from its view's `revenue` column.
        "AGG(revenue.revenue_measure)",
    )
    assert "filters__all" not in measures["nonzero_rows"]
    assert measures["arr_per_free_customer"]["sql"] == "AGG(revenue.arr_per_free_customer)"


def test_a_measure_keeps_its_type_only_when_its_value_reads_its_own_view(
    tmp_path: Path,
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: revenue {
          sql_table_name: analytics.revenue ;;
          dimension: id { primary_key: yes }
          dimension: account_id {}
          dimension: amount_usd { type: number sql: ${TABLE}.amount * ${accounts.fx_rate} ;; }
          dimension: net_value { type: number sql: ${TABLE}.list_price ;; }
          measure: total_usd { type: sum sql: ${amount_usd} ;; }
          measure: net { type: sum sql: ${TABLE}.net_amount ;; }
          measure: pipeline { type: sum sql: ${TABLE}.amount ;; }
          measure: pipeline_value { type: sum sql: ${TABLE}.amount * 2 ;; }
          dimension_group: created { type: time timeframes: [date] sql: ${TABLE}.created_at ;; }
          measure: latest { type: max sql: ${created_date} ;; }
          dimension: market {
            case: { when: { sql: ${accounts.fx_rate} = 1 ;; label: "home" } else: "abroad" }
          }
          measure: markets { type: count_distinct sql: ${market} ;; }
        }
        view: accounts {
          sql_table_name: analytics.accounts ;;
          dimension: id { primary_key: yes }
          dimension: fx_rate { type: number }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: revenue {
          join: accounts { sql_on: ${revenue.account_id} = ${accounts.id} ;; relationship: many_to_one }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        dashboards=_custom_measures(
            tmp_path,
            *(
                f"revenue.{name}"
                for name in ("total_usd", "net", "pipeline", "pipeline_value", "latest", "markets")
            ),
        ),
    )

    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    measures = {measure["name"]: measure["sql"] for measure in revenue["measures"]}
    assert measures == {
        # Its value reads accounts through amount_usd.
        "total_usd": "AGG(revenue.total_usd)",
        # net_value is the view's own dimension, and pipeline_value a measure.
        "net": "AGG(revenue.net)",
        "pipeline": "AGG(revenue.pipeline)",
        "pipeline_value": "${pipeline_value_value}",
        # A timeframe reads its dimension group, on the view.
        "latest": "${latest_value}",
        # A case's conditions read accounts.
        "markets": "AGG(revenue.markets)",
    }


def test_a_sum_on_a_view_whose_primary_key_is_skipped_keeps_its_metric(tmp_path: Path) -> None:
    # Looker dedupes the original view's sum on its key, which the converted view lacks, so the
    # metric counts each row once instead. Without a key in the original, Looker doesn't dedupe
    # either, so the sum keeps its type.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: revenue {
          sql_table_name: analytics.revenue ;;
          dimension: id { primary_key: yes }
          dimension: account_id {}
        }
        view: accounts {
          sql_table_name: analytics.accounts ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id +* 1 ;; }
          dimension: account_id {}
          dimension: region {}
          measure: total_employees { type: sum sql: ${TABLE}.employees ;; }
          measure: eu_employees {
            type: sum
            sql: ${TABLE}.employees ;;
            filters: [region: "EU"]
            drill_fields: [account_id]
          }
          measure: weird { type: sum sql: ${TABLE}.employees +* 2 ;; }
        }
        view: targets {
          sql_table_name: analytics.targets ;;
          dimension: account_id {}
          measure: goal { type: sum sql: ${TABLE}.goal ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: revenue {
          join: accounts {
            sql_on: ${revenue.account_id} = ${accounts.account_id} ;;
            relationship: many_to_one
          }
          join: targets {
            sql_on: ${revenue.account_id} = ${targets.account_id} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        dashboards=_custom_measures(
            tmp_path, "accounts.total_employees", "accounts.eu_employees", "targets.goal"
        ),
    )

    (accounts,) = lkml.load(conversion.lookml["accounts.view.lkml"])["views"]
    measures = {measure["name"]: measure for measure in accounts["measures"]}
    assert measures["total_employees"]["sql"] == "AGG(accounts.total_employees)"
    # Looker adds an aggregate measure's filters to its drill, so a number's link carries them.
    assert measures["eu_employees"]["type"] == "number"
    assert (
        "{% unless accounts.region._is_filtered %}&f[accounts.region]=EU"
        in (measures["eu_employees"]["html"])
    )
    (targets,) = lkml.load(conversion.lookml["targets.view.lkml"])["views"]
    assert _member(targets["measures"], "goal")["sql"] == "${goal_value}"
    # A measure its SQL skips is reported once, not again for its hidden value.
    assert conversion.skipped == {"SQL it can't parse": ["accounts.id", "accounts.weird"]}


def test_conversion_reads_the_views_the_model_includes(conversion: Conversion) -> None:
    # `excluded/accounts.view.lkml` is also `view: accounts`, but the model doesn't include it.
    accounts = _member(conversion.fragment["datasets"], "accounts")["source"]["columns"]
    assert _names(accounts) == ["account_id", "composite_id", "region", "employees"]


def test_explores_share_the_datasets_of_the_views_they_read(conversion: Conversion) -> None:
    # `revenue` joins `accounts`, which `customers` reads on its own.
    fragment = conversion.fragment
    assert _names(fragment["datasets"]) == [
        "revenue",
        "accounts",
        "account_facts",
        "region_history",
    ]
    assert fragment["entities"] == []
    assert fragment["constellations"] == []
    assert _member(fragment["datasets"], "revenue")["relationships"][0]["target"] == "accounts"
    assert Loader().load_dict(fragment)
    # So are their LookML views.
    customers = convert(
        MODEL, ["customers"], user_attributes={"schema": "analytics"}, connection="metricflow"
    )
    assert lkml.load(conversion.lookml["accounts.view.lkml"]) == lkml.load(
        customers.lookml["accounts.view.lkml"]
    )


def test_explores_joining_a_view_on_different_keys_each_join_it_their_own_way(
    tmp_path: Path,
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: buyer_id { sql: ${TABLE}.buyer_id ;; }
          dimension: seller_id { sql: ${TABLE}.seller_id ;; }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { sql: ${TABLE}.id ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: purchases {
          view_name: orders
          join: users { sql_on: ${orders.buyer_id} = ${users.id} ;; }
        }
        explore: sales {
          view_name: orders
          join: users { sql_on: ${orders.seller_id} = ${users.id} ;; }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert _names(conversion.fragment["datasets"]) == ["orders", "users"]
    compiler = _compiler(conversion, "duckdb")
    for explore, key, other in (
        ("users", "buyer_id", "seller_id"),
        ("sales__users", "seller_id", "buyer_id"),
    ):
        sql = compiler.compile(
            f"SELECT {explore}.id AS id FROM metrics.public.orders AS orders GROUP BY 1"
        ).out_sql
        assert f'"orders"."{key}"' in sql
        assert other not in sql
    relationships = _member(conversion.fragment["datasets"], "orders")["relationships"]
    assert [(r["target"], r["key"]) for r in relationships] == [
        ("users", [{"name": "id", "expr": "buyer_id"}]),
        ("users", [{"name": "id", "expr": "seller_id"}]),
    ]


def test_explores_joining_others_to_a_view_join_it_apart(tmp_path: Path) -> None:
    # `deliveries` joins `countries` to `users`, so its `users` has that relationship too.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: buyer_id { sql: ${TABLE}.buyer_id ;; }
          dimension: seller_id { sql: ${TABLE}.seller_id ;; }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { sql: ${TABLE}.id ;; }
          dimension: country_id { sql: ${TABLE}.country_id ;; }
        }
        view: countries {
          sql_table_name: shop.countries ;;
          dimension: id { sql: ${TABLE}.id ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: purchases {
          view_name: orders
          join: users { sql_on: ${orders.buyer_id} = ${users.id} ;; }
        }
        explore: deliveries {
          view_name: orders
          join: users { sql_on: ${orders.seller_id} = ${users.id} ;; }
          join: countries { sql_on: ${users.country_id} = ${countries.id} ;; }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    datasets = conversion.fragment["datasets"]
    relationships = _member(datasets, "orders")["relationships"]
    assert [r["target"] for r in relationships] == ["users", "users"]
    assert _names(_member(datasets, "users")["relationships"]) == ["countries"]
    assert Loader().load_dict(conversion.fragment)


def test_explore_joining_another_explore_s_base_view(tmp_path: Path) -> None:
    # Customers counts users by id, while orders joins them by user_id.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: user_id { sql: ${TABLE}.user_id ;; }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          measure: count { type: count }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: users { sql_on: ${orders.user_id} = ${users.id} ;; }
        }
        explore: customers { view_name: users }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert Loader().load_dict(conversion.fragment)


def test_explore_extends_another(tmp_path: Path) -> None:
    # `orders` keeps the base's `users` join, which only re-reads the view's table, and adds one.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: user_id { sql: ${TABLE}.user_id ;; }
          dimension: store_id { sql: ${TABLE}.store_id ;; }
        }
        view: users {
          sql_table_name: {{ _user_attributes['schema'] }}.users ;;
          dimension: id { sql: ${TABLE}.id ;; }
        }
        view: stores {
          sql_table_name: shop.stores ;;
          dimension: id { sql: ${TABLE}.id ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders_base {
          extension: required
          view_name: orders
          join: users { sql_on: ${orders.user_id} = ${users.id} ;; }
        }
        explore: orders {
          extends: [orders_base]
          join: users { sql_table_name: shop.users ;; }
          join: stores { sql_on: ${orders.store_id} = ${stores.id} ;; }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={"schema": "shop"},
        connection="metricflow",
    )
    assert _names(lkml.load(conversion.lookml["shop.model.lkml"])["explores"]) == ["orders"]
    sql = (
        _compiler(conversion, "duckdb")
        .compile(
            "SELECT users.id AS u, stores.id AS s FROM metrics.public.orders AS orders"
            " GROUP BY 1, 2"
        )
        .out_sql
    )
    assert '"orders"."user_id"' in sql
    assert '"orders"."store_id"' in sql


def test_min_and_max_measures_convert(tmp_path: Path) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          measure: smallest { type: min sql: ${TABLE}.amount ;; }
          measure: largest { type: max sql: ${TABLE}.amount ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped == {}
    calculations = {
        calculation["name"]: calculation["expr"]
        for calculation in _member(conversion.fragment["datasets"], "orders")["calculations"]
    }
    assert calculations == {
        "smallest": "MIN(amount)",
        "largest": "MAX(amount)",
        "smallest_value": "amount",
        "largest_value": "amount",
    }


def test_distinct_measures_convert(tmp_path: Path) -> None:
    # Each dataset aggregates at its key's grain, so a distinct measure on the primary key is its
    # plain one; another `sql_distinct_key` takes one value per key.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: user_id { sql: ${TABLE}.user_id ;; }
          measure: median_amount { type: median sql: ${TABLE}.amount ;; }
          measure: total { type: sum_distinct sql: ${TABLE}.amount ;; }
          measure: average_amount {
            type: average_distinct sql_distinct_key: ${id} ;; sql: ${TABLE}.amount ;;
          }
          measure: median_distinct_amount {
            type: median_distinct sql_distinct_key: ${TABLE}.id ;; sql: ${TABLE}.amount ;;
          }
          measure: user_total {
            type: sum_distinct sql_distinct_key: ${user_id} ;; sql: ${TABLE}.amount ;;
          }
        }
        view: events {
          sql_table_name: shop.events ;;
          measure: total { type: sum_distinct sql: ${TABLE}.amount ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {}
        explore: events {}
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        dashboards=_custom_measures(
            tmp_path,
            "orders.median_amount",
            "orders.total",
            "orders.average_amount",
            "orders.median_distinct_amount",
            "orders.user_total",
        ),
    )
    assert conversion.skipped == {"sum_distinct without a primary key": ["events.total"]}
    calculations = {
        calculation["name"]: calculation["expr"]
        for calculation in _member(conversion.fragment["datasets"], "orders")["calculations"]
    }
    assert calculations == {
        "median_amount": "APPROX_QUANTILES(amount, 2)[OFFSET(1)]",
        "total": "COALESCE(SUM(amount), 0)",
        "average_amount": "AVG(amount)",
        "median_distinct_amount": "APPROX_QUANTILES(amount, 2)[OFFSET(1)]",
        "user_total": "COALESCE(SUM(MAX(amount) PER (user_id)), 0)",
        "total_value": "amount",
        "average_amount_value": "amount",
    }
    # The converted view has the primary key, so Looker dedupes a value keyed on it as the
    # original does.
    (orders,) = lkml.load(conversion.lookml["orders.view.lkml"])["views"]
    measures = {
        measure["name"]: (measure["type"], measure["sql"], measure.get("sql_distinct_key"))
        for measure in orders["measures"]
    }
    assert measures == {
        "median_amount": ("number", "AGG(orders.median_amount)", None),
        "total": ("sum_distinct", "${total_value}", None),
        "average_amount": ("average_distinct", "${average_amount_value}", "${id}"),
        "median_distinct_amount": ("number", "AGG(orders.median_distinct_amount)", "${TABLE}.id"),
        "user_total": ("number", "AGG(orders.user_total)", "${user_id}"),
    }
    sql = (
        _compiler(conversion, "bigquery")
        .compile("SELECT AGG(orders.median_amount) FROM metrics.public.orders")
        .out_sql
    )
    assert "APPROX_QUANTILES(" in sql


def test_calls_of_an_explore_s_sql_preamble_functions_inline(
    tmp_path: Path, shop: duckdb.DuckDBPyConnection
) -> None:
    # Looker runs the explore's `sql_preamble` before each of its queries, and the semantic layer
    # doesn't, so a call of a temporary function it defines is the function's body. `median` is
    # the preamble's, not a MEDIAN of sqlglot's.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes }
          dimension: amount_band { sql: band(${TABLE}.amount) ;; }
          measure: median_amount {
            type: number
            sql: median(array_agg(${TABLE}.amount ignore nulls order by ${TABLE}.amount)) ;;
          }
          measure: double_median_amount {
            type: number
            sql: double_median(array_agg(${TABLE}.amount ignore nulls order by ${TABLE}.amount)) ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          sql_preamble:
            CREATE TEMP FUNCTION band(x INT64) RETURNS STRING AS (IF(x >= 50, 'big', 'small'));
            CREATE TEMP FUNCTION MEDIAN(a ARRAY<INT64>)
            AS (a[SAFE_OFFSET(CAST(FLOOR((ARRAY_LENGTH(a) - 1) / 2) AS INT64))]);
            CREATE TEMP FUNCTION double_median(a ANY TYPE) AS (2 * MEDIAN(a));
          ;;
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped == {}
    calculations = _member(conversion.fragment["datasets"], "orders")["calculations"]
    amounts = "CAST(array_agg(amount IGNORE NULLS ORDER BY amount) AS ARRAY<INT64>)"
    median = f"({amounts}[SAFE_OFFSET(CAST(FLOOR((ARRAY_LENGTH({amounts}) - 1) / 2) AS INT64))])"
    assert {c["name"]: c["expr"] for c in calculations} == {
        "amount_band": "CAST((IF(CAST(amount AS INT64) >= 50, 'big', 'small')) AS STRING)",
        "median_amount": median,
        "double_median_amount": f"(2 * {median})",
    }
    sql = _compiler(conversion, "duckdb").compile(
        "SELECT amount_band, AGG(orders.median_amount), AGG(orders.double_median_amount)"
        " FROM metrics.public.orders GROUP BY 1 ORDER BY 1"
    )
    assert shop.execute(sql.out_sql).fetchall() == [("big", 50, 100), ("small", 30, 60)]


def test_calls_of_sql_preamble_functions_that_can_t_inline_are_skipped(tmp_path: Path) -> None:
    # BigQuery reads no aggregate in a subquery, while a call aggregates its argument first, so a
    # body can read only a column there.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes }
          dimension: doubled { sql: js_double(${TABLE}.amount) ;; }
          dimension: largest { sql: largest([${TABLE}.amount, 75]) ;; }
          dimension: shadowed { sql: shadowed([${TABLE}.amount, 75]) ;; }
          dimension: tier { sql: tier(STRUCT(${TABLE}.amount AS v)) ;; }
          dimension: looped { sql: looped(${TABLE}.amount) ;; }
          measure: mean_amount { type: number sql: largest(array_agg(${TABLE}.amount)) ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          sql_preamble:
            CREATE TEMP FUNCTION js_double(x FLOAT64) RETURNS FLOAT64 LANGUAGE js
            AS r\"\"\"return x * 2;\"\"\";
            CREATE TEMP FUNCTION largest(a ARRAY<INT64>) AS ((SELECT MAX(x) FROM UNNEST(a) AS x));
            CREATE TEMP FUNCTION shadowed(x ARRAY<INT64>) AS ((SELECT MAX(x) FROM UNNEST(x) AS x));
            CREATE TEMP FUNCTION tier(s STRUCT<v INT64>) AS (s.v * 2);
            CREATE TEMP FUNCTION looped(x INT64) AS (looped(x));
          ;;
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped == {
        "calls js_double, a js function in its explore's sql_preamble": ["orders.doubled"],
        "calls largest, whose body reads an aggregate in a subquery": ["orders.mean_amount"],
        # A call's arguments replace only the parameters' own names.
        "calls shadowed, whose body names a table like a parameter": ["orders.shadowed"],
        "calls tier, whose body names a table like a parameter": ["orders.tier"],
        "calls looped, which calls itself": ["orders.looped"],
    }
    calculations = _member(conversion.fragment["datasets"], "orders")["calculations"]
    assert {c["name"]: c["expr"] for c in calculations} == {
        "largest": "((SELECT MAX(x) FROM UNNEST(ARRAY<INT64>[amount, 75]) AS x))"
    }


def test_distinct_measures_count_each_key_s_value_once(tmp_path: Path) -> None:
    # Each user's credit repeats on each of their orders.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: user_id { sql: ${TABLE}.user_id ;; }
          dimension: store { sql: ${TABLE}.store ;; }
          measure: credit {
            type: sum_distinct sql_distinct_key: ${user_id} ;; sql: ${TABLE}.user_credit ;;
          }
          measure: average_credit {
            type: average_distinct sql_distinct_key: ${TABLE}.user_id ;; sql: ${TABLE}.user_credit ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    shop = duckdb.connect()
    shop.execute("CREATE SCHEMA shop")
    shop.execute(
        "CREATE TABLE shop.orders AS SELECT * FROM (VALUES"
        " (1, 'u1', 'a', 10), (2, 'u1', 'b', 10), (3, 'u1', 'a', 10), (4, 'u2', 'a', 30))"
        " AS t(id, user_id, store, user_credit)"
    )

    def rows(sql: str) -> list[tuple[Any, ...]]:
        return shop.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    query = "SELECT {} AGG(orders.credit), AGG(orders.average_credit) FROM metrics.public.orders"
    assert rows(query.format("")) == [(40, 20)]
    assert rows(query.format("store,") + " GROUP BY 1 ORDER BY 1") == [("a", 40, 20), ("b", 10, 10)]


def test_primary_key_is_the_dataset_s_key(tmp_path: Path) -> None:
    # `orders` joins `users` by email and `customers` counts them by id, so without a key the
    # compiler can't tell which of the two identifies a `users` row.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: user_email { sql: ${TABLE}.user_email ;; }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: email { sql: ${TABLE}.email ;; }
          dimension: region_id { sql: ${TABLE}.region_id ;; }
          measure: count { type: count }
        }
        view: regions {
          sql_table_name: shop.regions ;;
          dimension: id { sql: ${TABLE}.id ;; }
          measure: count { type: count }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: users { sql_on: ${orders.user_email} = ${users.email} ;; }
        }
        explore: customers {
          view_name: users
          join: regions { sql_on: ${users.region_id} = ${regions.id} ;; }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    _compiler(conversion, "duckdb").compile(
        "SELECT AGG(users.count), AGG(regions.count) FROM metrics.public.users"
    )
    users = _member(conversion.fragment["datasets"], "users")
    assert users["primary_key"] == ["id"]
    assert users["unique_keys"] == [["email"]]


def test_explore_s_field_named_like_a_view_it_joins_is_renamed(tmp_path: Path) -> None:
    # The explore would name both `users`, so the field is renamed, and the
    # relationship too, as `orders` also has a column `users`.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: user_id { sql: ${TABLE}.user_id ;; }
          dimension: users { sql: ${TABLE}.users ;; }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { sql: ${TABLE}.id ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: users { sql_on: ${orders.user_id} = ${users.id} ;; }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    orders = lkml.load(conversion.lookml["orders.view.lkml"])["views"][0]
    assert _member(orders["dimensions"], "users")["sql"] == "orders.orders__users"
    sql = (
        _compiler(conversion, "duckdb")
        .compile(
            "SELECT orders.orders__users AS names, rel_users.id AS id "
            "FROM metrics.public.orders AS orders GROUP BY 1, 2"
        )
        .out_sql
    )
    assert '"orders"."users"' in sql
    assert load_bundle(Bundle.from_fragment(msgspec.convert(conversion.fragment, Fragment)))


_ONE_TO_MANY_VIEWS = """
    view: orders {
      sql_table_name: shop.orders ;;
      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
      dimension: user_id { sql: ${TABLE}.user_id ;; }
      measure: count { type: count }
      measure: total_amount { type: sum sql: ${TABLE}.amount ;; }
    }
    view: items {
      sql_table_name: shop.items ;;
      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
      dimension: order_id { sql: ${TABLE}.order_id ;; }
      dimension: product_id { sql: ${TABLE}.product_id ;; }
      measure: total_quantity { type: sum sql: ${TABLE}.quantity ;; }
    }
    view: products {
      sql_table_name: shop.products ;;
      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
      dimension: name { sql: ${TABLE}.name ;; }
    }
    view: notes {
      sql_table_name: shop.notes ;;
      dimension: order_id { sql: ${TABLE}.order_id ;; }
    }
"""


@pytest.fixture
def one_to_many(tmp_path: Path) -> Conversion:
    (tmp_path / "shop.view.lkml").write_text(_ONE_TO_MANY_VIEWS)
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items { sql_on: ${orders.id} = ${items.order_id} ;; relationship: one_to_many }
          join: products { sql_on: ${items.product_id} = ${products.id} ;; }
          join: notes { sql_on: ${orders.id} = ${notes.order_id} ;; relationship: one_to_many }
        }
        """
    )
    return convert(tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow")


@pytest.fixture
def shop() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duckdb.connect()
    connection.execute("CREATE SCHEMA shop")
    # Order 1 has two items, so a plain join would count its amount twice.
    connection.execute(
        "CREATE TABLE shop.orders AS SELECT * FROM (VALUES (1, 'u1', 100), (2, 'u1', 50), (3, 'u2', 30))"
        " AS t(id, user_id, amount)"
    )
    connection.execute(
        "CREATE TABLE shop.items AS SELECT * FROM (VALUES"
        " (10, 1, 'p', 2), (11, 1, 'i', 1), (12, 2, 'p', 5), (13, 3, 'i', 1), (14, 3, 'd', 4))"
        " AS t(id, order_id, product_id, quantity)"
    )
    connection.execute(
        "CREATE TABLE shop.products AS SELECT * FROM (VALUES ('p', 'pen'), ('i', 'ink'), ('d', 'pad'))"
        " AS t(id, name)"
    )
    yield connection
    connection.close()


def test_another_explores_lookup_key_preserves_fanout(
    tmp_path: Path, shop: duckdb.DuckDBPyConnection
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        _ONE_TO_MANY_VIEWS
        + """
        view: single_order {
          sql_table_name: shop.single_order ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
        }
        """
    )
    shop.execute("CREATE VIEW shop.single_order AS SELECT * FROM shop.orders WHERE id = 2")
    model = tmp_path / "shop.model.lkml"
    model.write_text("""include: "*.view"
        explore: orders {
          join: items { sql_on: ${orders.id} = ${items.order_id} ;; relationship: one_to_many }
        }
        explore: single_order {
          join: items { sql_on: ${single_order.id} = ${items.order_id} ;; relationship: many_to_one }
        }
    """)
    conversion = convert(model, [], user_attributes={}, connection="metricflow")
    compiler = _compiler(conversion, "duckdb")
    lookup = compiler.compile("SELECT items.product_id FROM single_order").out_sql
    assert shop.execute(lookup).fetchall() == [("p",)]
    orders = compiler.compile(
        "SELECT AGG(orders.total_amount) FROM orders WHERE items.product_id != 'x'"
    ).out_sql
    assert shop.execute(orders).fetchall() == [(180,)]
    for parent, cardinality in [("orders", "one_to_many"), ("single_order", "many_to_one")]:
        (rel,) = _member(conversion.fragment["datasets"], parent)["relationships"]
        assert rel["cardinality"] == cardinality


@pytest.mark.parametrize(
    ("lookup", "copied"),
    [
        ("${item_keys.id} = ${items.id}", [["id"]]),
        (
            "${item_keys.id} = ${items.id} AND ${item_keys.order_id} = ${items.order_id}",
            [["id", "order_id"]],
        ),
        ("${item_keys.id} = ABS(${items.id})", [[{"on": ":item_keys__id = ABS(id)"}]]),
    ],
)
def test_keyless_view_groups_measures_by_the_joined_lookup(
    tmp_path: Path,
    shop: duckdb.DuckDBPyConnection,
    caplog: pytest.LogCaptureFixture,
    lookup: str,
    copied: list[list[Any]],
) -> None:
    shop.execute("CREATE VIEW shop.single_order AS SELECT id FROM shop.orders WHERE id = 2")
    shop.execute("CREATE VIEW shop.item_keys AS SELECT id, order_id FROM shop.items")
    shop.execute(
        "UPDATE shop.items SET quantity = CASE order_id WHEN 1 THEN 2 WHEN 2 THEN 5 ELSE 3 END"
    )
    (tmp_path / "shop.view.lkml").write_text("""
        view: single_order { sql_table_name: shop.single_order ;; dimension: id { primary_key: yes } }
        view: item_keys {
          sql_table_name: shop.item_keys ;;
          dimension: id { primary_key: yes }
          dimension: order_id {}
        }
        view: items {
          sql_table_name: shop.items ;;
          dimension: id {}
          dimension: order_id {}
          measure: total_quantity { type: sum sql: ${TABLE}.quantity ;; }
        }
    """)
    model = tmp_path / "shop.model.lkml"
    model.write_text(
        """include: "*.view"
        explore: single_order {
          join: items { sql_on: ${single_order.id} = ${items.order_id} ;; relationship: many_to_one }
        }
        explore: item_keys {
          join: items { sql_on: LOOKUP ;; relationship: many_to_one }
        }
    """.replace("LOOKUP", lookup)
    )
    conversion = convert(model, [], user_attributes={}, connection="metricflow")
    # Each lookup reads its own copy of `items`, as `order_id` isn't unique across explores.
    datasets = conversion.fragment["datasets"]
    assert _member(datasets, "items")["unique_keys"] == [["order_id"]]
    assert _member(datasets, "items__item_keys")["unique_keys"] == copied
    assert _member(datasets, "item_keys")["relationships"][0]["target"] == "items__item_keys"
    assert "items has no primary key" in caplog.text
    compiler = _compiler(conversion, "duckdb")
    sql = compiler.compile("SELECT AGG(items.total_quantity) FROM single_order").out_sql
    assert shop.execute(sql).fetchall() == [(5,)]
    query = "SELECT AGG(items.total_quantity) FROM item_keys"
    if any(isinstance(part, dict) for part in copied[0]):
        # A key with a condition doesn't identify the rows it reaches, so the measure fails
        # rather than counting them by `order_id`.
        with pytest.raises(ValueError, match="Cannot determine the grain"):
            compiler.compile(query)
    else:
        assert shop.execute(compiler.compile(query).out_sql).fetchall() == [(15,)]


def test_conversion_skips_a_one_to_many_join_without_a_primary_key(one_to_many: Conversion) -> None:
    # Without a key, the compiler can't tell the joined rows apart to keep from double counting.
    assert one_to_many.skipped == {"one_to_many join without a primary key": ["notes"]}
    assert _names(one_to_many.fragment["datasets"]) == ["orders", "items", "products"]


def test_one_to_many_join_counts_each_row_once(
    one_to_many: Conversion, shop: duckdb.DuckDBPyConnection
) -> None:
    def rows(sql: str) -> list[tuple[Any, ...]]:
        return shop.execute(_compiler(one_to_many, "duckdb").compile(sql).out_sql).fetchall()

    # By an order's field: each order's amount once, and each item's quantity once.
    assert rows(
        "SELECT user_id, AGG(orders.count), AGG(orders.total_amount), AGG(items.total_quantity)"
        " FROM metrics.public.orders AS orders GROUP BY 1 ORDER BY 1"
    ) == [("u1", 2, 150, 8), ("u2", 1, 30, 5)]
    # By a field of a view joined through the one-to-many join: each order once per product.
    assert rows(
        "SELECT items.products.name, AGG(orders.count), AGG(orders.total_amount),"
        " AGG(items.total_quantity)"
        " FROM metrics.public.orders AS orders GROUP BY 1 ORDER BY 1"
    ) == [("ink", 2, 130, 2), ("pad", 1, 30, 4), ("pen", 2, 150, 7)]


def test_a_count_s_metric_counts_what_looker_s_count_of_the_primary_key_does(
    one_to_many: Conversion, shop: duckdb.DuckDBPyConnection
) -> None:
    # A native count is Looker's COUNT(DISTINCT key), and the converted one its metric, so both
    # must agree across the one-to-many join, grouped by either side.
    for group in ("user_id", "items.products.name"):
        sql = (
            f"SELECT {group}, AGG(orders.count), COUNT(DISTINCT orders.id)"
            " FROM metrics.public.orders AS orders GROUP BY 1 ORDER BY 1"
        )
        rows = shop.execute(_compiler(one_to_many, "duckdb").compile(sql).out_sql).fetchall()
        assert rows
        assert all(metric == looker for _, metric, looker in rows)


def test_one_to_many_join_on_a_condition_keeps_non_key_terms(
    tmp_path: Path, shop: duckdb.DuckDBPyConnection
) -> None:
    (tmp_path / "shop.view.lkml").write_text(_ONE_TO_MANY_VIEWS)
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: pen_items {
            from: items
            sql_on: ${orders.id} = ${pen_items.order_id} and ${pen_items.product_id} = 'p' ;;
            relationship: one_to_many
          }
          join: ink_items {
            from: items
            sql_on: ${orders.id} = ${ink_items.order_id} and ${ink_items.product_id} = 'i' ;;
            relationship: one_to_many
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    compiler = _compiler(conversion, "duckdb")
    out_sql = compiler.compile(
        "SELECT id, AGG(orders.total_amount), AGG(pen_items.total_quantity),"
        " AGG(ink_items.total_quantity)"
        " FROM metrics.public.orders AS orders GROUP BY 1 ORDER BY 1"
    ).out_sql
    parsed = sqlglot.parse_one(out_sql, read="duckdb")
    ons = [
        join.args["on"].sql("duckdb") for join in parsed.find_all(exp.Join) if join.args.get("on")
    ]
    assert any('"pen_items"."product_id" = \'p\'' in on for on in ons), out_sql
    assert any('"ink_items"."product_id" = \'i\'' in on for on in ons), out_sql
    # Give order 1 two pens and two inks with equal quantities to catch fan-out multiplication.
    shop.execute("INSERT INTO shop.items VALUES (15, 1, 'p', 2), (16, 1, 'i', 1)")
    assert shop.execute(out_sql).fetchall() == [(1, 100, 4, 2), (2, 50, 5, 0), (3, 30, 0, 1)]


def test_one_to_many_join_keeps_its_condition_on_a_shared_dataset(
    tmp_path: Path, shop: duckdb.DuckDBPyConnection
) -> None:
    (tmp_path / "shop.view.lkml").write_text(_ONE_TO_MANY_VIEWS)
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items {
            sql_on: ${orders.id} = ${items.order_id} AND ${items.product_id} = 'p' ;;
            relationship: one_to_many
          }
        }
        explore: more_orders {
          view_name: orders
          extends: [orders]
        }
        explore: products {
          join: items {
            sql_on: (${products.id} = ${items.product_id}) ;;
            relationship: one_to_many
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped == {}
    items = _member(conversion.fragment["datasets"], "items")
    assert items["primary_key"] == ["id"]
    assert items["unique_keys"] == [
        [{"on": ":orders__id = order_id AND product_id = 'p'"}, "id"],
    ]
    explores = lkml.load(conversion.lookml["shop.model.lkml"])["explores"]
    assert (
        _member(explores, "more_orders")["sql_table_name"]
        == _member(explores, "orders")["sql_table_name"]
    )
    for parent in ("orders", "products"):
        (relationship,) = _member(conversion.fragment["datasets"], parent)["relationships"]
        assert relationship["target"] == "items"
    compiler = _compiler(conversion, "duckdb")
    orders_sql = compiler.compile(
        "SELECT AGG(items.total_quantity) FROM metrics.public.orders AS orders"
    ).out_sql
    products_sql = compiler.compile(
        "SELECT AGG(items.total_quantity) FROM metrics.public.products AS products"
    ).out_sql
    assert shop.execute(orders_sql).fetchall() == [(7,)]
    assert shop.execute(products_sql).fetchall() == [(13,)]


def test_view_joined_off_the_base_reads_the_base_through_a_relationship_back_to_it(
    tmp_path: Path, shop: duckdb.DuckDBPyConnection
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: user_id { sql: ${TABLE}.user_id ;; }
          dimension: amount { sql: ${TABLE}.amount ;; }
        }
        view: items {
          sql_table_name: shop.items ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: order_id { sql: ${TABLE}.order_id ;; }
          dimension: product_id { sql: ${TABLE}.product_id ;; }
          dimension: order_user_id { sql: ${orders.user_id} ;; }
          measure: u1_quantity {
            type: sum
            sql: ${TABLE}.quantity ;;
            filters: [orders.user_id: "u1"]
          }
          measure: ordered_amount {
            type: sum_distinct
            sql_distinct_key: ${orders.id} ;;
            sql: ${orders.amount} ;;
          }
        }
        view: products {
          sql_table_name: shop.products ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: name { sql: ${TABLE}.name ;; }
          dimension: first_user_id { sql: ${orders.user_id} ;; }
        }
        """
    )
    # The `items` explore joins `orders` as the relationship back to it does.
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items { sql_on: ${orders.id} = ${items.order_id} ;; relationship: one_to_many }
          join: products { sql_on: ${items.product_id} = ${products.id} ;; }
        }
        explore: items {
          join: orders { sql_on: ${items.order_id} = ${orders.id} ;; }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    # Each item has one order, so it reads the order's fields; a product, joined off an item, has
    # many orders.
    assert conversion.skipped == {"references a view it doesn't join": ["products.first_user_id"]}
    assert _member(
        _member(conversion.fragment["datasets"], "items")["relationships"], "orders"
    ) == {
        "name": "orders",
        "target": "orders",
        "cardinality": "many_to_one",
        "key": [{"name": "id", "expr": "order_id"}],
    }

    def rows(sql: str) -> list[tuple[Any, ...]]:
        return shop.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    assert rows(
        "SELECT items.products.name, AGG(items.u1_quantity)"
        " FROM metrics.public.orders AS orders GROUP BY 1 ORDER BY 1"
    ) == [("ink", 1), ("pad", 0), ("pen", 7)]
    # Order 1 has two items, and its amount counts once.
    assert rows(
        "SELECT items.order_user_id, AGG(items.ordered_amount)"
        " FROM metrics.public.orders AS orders GROUP BY 1 ORDER BY 1"
    ) == [("u1", 150), ("u2", 30)]


def test_view_reads_the_base_through_a_measure_filter(
    tmp_path: Path, shop: duckdb.DuckDBPyConnection
) -> None:
    # The filter is the view's only read of `orders`.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: user_id { sql: ${TABLE}.user_id ;; }
        }
        view: items {
          sql_table_name: shop.items ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: order_id { sql: ${TABLE}.order_id ;; }
          measure: u1_quantity {
            type: sum
            sql: ${TABLE}.quantity ;;
            filters: [orders.user_id: "u1"]
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items { sql_on: ${orders.id} = ${items.order_id} ;; relationship: one_to_many }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped == {}
    sql = _compiler(conversion, "duckdb").compile(
        "SELECT orders.user_id, AGG(items.u1_quantity)"
        " FROM metrics.public.orders AS orders GROUP BY 1 ORDER BY 1"
    )
    assert shop.execute(sql.out_sql).fetchall() == [("u1", 8), ("u2", 0)]


def test_distinct_measure_keyed_on_another_view_s_key_counts_each_of_its_values_once(
    tmp_path: Path, shop: duckdb.DuckDBPyConnection
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: amount { sql: ${TABLE}.amount ;; }
        }
        view: items {
          sql_table_name: shop.items ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: order_id { sql: ${TABLE}.order_id ;; }
          dimension: order_key { sql: ${orders.id} ;; }
          measure: ordered_amount {
            type: sum_distinct
            sql_distinct_key: ${orders.id} ;;
            sql: ${orders.amount} ;;
          }
          measure: ordered_amount_by_order_key {
            type: sum_distinct
            sql_distinct_key: ${order_key} ;;
            sql: ${orders.amount} ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: items { join: orders { sql_on: ${items.order_id} = ${orders.id} ;; } }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    # Both keys read the order's `id`, not the item's, though the columns share the name.
    assert shop.execute(
        _compiler(conversion, "duckdb")
        .compile(
            "SELECT AGG(items.ordered_amount), AGG(items.ordered_amount_by_order_key)"
            " FROM metrics.public.items AS items"
        )
        .out_sql
    ).fetchall() == [(180, 180)]


_READS_THE_BASE = """
    view: orders {
      sql_table_name: shop.orders ;;
      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
      dimension: user_id { sql: ${TABLE}.user_id ;; }
      measure: total_amount { type: sum sql: ${TABLE}.amount ;; }
    }
    view: items {
      sql_table_name: shop.items ;;
      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
      dimension: order_id { sql: ${TABLE}.order_id ;; }
      dimension: order_user_id { sql: ${orders.user_id} ;; }
      measure: orders_total { type: number sql: ${orders.total_amount} ;; }
    }
"""


def test_view_reads_a_base_measure_only_through_its_explore(tmp_path: Path) -> None:
    (tmp_path / "shop.view.lkml").write_text(_READS_THE_BASE)
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items { sql_on: ${orders.id} = ${items.order_id} ;; relationship: one_to_many }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    # Read for each item, an order's total would count once per item: 310, not 180.
    assert conversion.skipped == {"references a view it doesn't join": ["items.orders_total"]}


@pytest.mark.parametrize(
    ("items_id", "explore", "skipped"),
    [
        # Another explore reads `orders` from `items` through a join of its own, on another key, so
        # the `orders` explore doesn't read it back.
        (
            "${TABLE}.id",
            "explore: items { join: orders { sql_on: ${items.id} = ${orders.id} ;; } }",
            ["items.order_user_id", "items.orders_total"],
        ),
        # `items`' primary key doesn't convert, which a relationship to `orders` doesn't need.
        ("{% if x %}${TABLE}.id{% endif %}", "", ["items.orders_total"]),
    ],
)
def test_relationship_back_to_the_base_converts_alongside(
    tmp_path: Path, items_id: str, explore: str, skipped: list[str]
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        _READS_THE_BASE.replace(
            "primary_key: yes sql: ${TABLE}.id ;; }\n      dimension: order_id",
            f"primary_key: yes sql: {items_id} ;; }}\n      dimension: order_id",
        )
    )
    (tmp_path / "shop.model.lkml").write_text(
        f"""
        include: "*.view"
        explore: orders {{ join: items {{ sql_on: ${{orders.id}} = ${{items.order_id}} ;; }} }}
        {explore}
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped.get("references a view it doesn't join") == skipped


def _symmetric_sum(value: str, key: str) -> str:
    """Looker's SUM of `value` counting each `key` once, as it writes it across a fan-out."""
    digits = "CAST(FROM_BASE(SUBSTR(TO_HEX(MD5(CAST(CAST({key} AS VARCHAR) AS VARBINARY))), {start}, {length}), 16) AS DECIMAL(38, 0))"
    hashed = (
        f"({digits.format(key=key, start=1, length=14)} * CAST(10000000000 AS DECIMAL(38, 0))"
        f" + {digits.format(key=key, start=17, length=10)})"
    )
    scaled = (
        f"CAST(FLOOR(COALESCE(CAST({value} AS DOUBLE), 0) * (1000000 * 1.0)) AS DECIMAL(38, 0))"
    )
    return (
        f"COALESCE(CAST((SUM(DISTINCT {scaled} + {hashed}) - SUM(DISTINCT {hashed})) AS DOUBLE)"
        " / CAST((1000000 * 1.0) AS DOUBLE), 0)"
    )


def test_converted_lookml_s_symmetric_sums_across_a_one_to_many_join_count_each_row_once(
    one_to_many: Conversion, shop: duckdb.DuckDBPyConnection
) -> None:
    # Looker's symmetric aggregates read a hash's hex digits with Trino's FROM_BASE, which DuckDB
    # lacks.
    shop.execute("CREATE MACRO from_base(digits, radix) AS CAST('0x' || digits AS UBIGINT)")
    # Order 1 has two items. Looker dedupes each order's amount on the order's key, and the
    # compiler dedupes it across the join too, so it still counts once.
    sql = (
        f"SELECT user_id, {_symmetric_sum('orders.amount', 'orders.id')},"
        " SUM(items.quantity), COUNT(DISTINCT items.id)"
        " FROM metrics.public.orders AS orders GROUP BY 1 ORDER BY 1"
    )
    out_sql = _compiler(one_to_many, "duckdb").compile(sql).out_sql
    assert shop.execute(out_sql).fetchall() == [("u1", 150, 8, 3), ("u2", 30, 5, 2)]


_MANY_TO_MANY_VIEWS = """
    view: quotas {
      sql_table_name: shop.quotas ;;
      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
      dimension: rep { sql: ${TABLE}.rep ;; }
      dimension: plan { sql: ${TABLE}.plan ;; }
      dimension: month { sql: ${TABLE}.month ;; }
      measure: total_quota { type: sum sql: ${TABLE}.quota ;; }
    }
    view: credits {
      sql_table_name: shop.credits ;;
      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
      dimension: rep { sql: ${TABLE}.rep ;; }
      dimension: plan { sql: ${TABLE}.plan ;; }
      dimension: sub_plan { sql: ${TABLE}.sub_plan ;; }
      dimension: month { sql: ${TABLE}.month ;; }
      dimension: kind { sql: ${TABLE}.kind ;; }
      dimension: account_id { sql: ${TABLE}.account_id ;; }
      measure: total_credit { type: sum sql: ${TABLE}.amount ;; }
    }
    view: accounts {
      sql_table_name: shop.accounts ;;
      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
      measure: total_arr { type: sum sql: ${TABLE}.arr ;; }
    }
    view: goals {
      sql_table_name: shop.goals ;;
      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
      dimension: month { sql: ${TABLE}.month ;; }
      dimension: name { sql: ${TABLE}.name ;; }
      measure: total_goal { type: sum sql: ${TABLE}.goal ;; }
    }
    view: notes {
      sql_table_name: shop.notes ;;
      dimension: month { sql: ${TABLE}.month ;; }
    }
"""


def _many_to_many(tmp_path: Path, explores: str, views: str = _MANY_TO_MANY_VIEWS) -> Conversion:
    (tmp_path / "shop.view.lkml").write_text(views)
    (tmp_path / "shop.model.lkml").write_text(f'include: "*.view"\n{explores}')
    return convert(tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow")


_CREDITS_JOIN = """
    join: credits {
      sql_on: ${quotas.rep} = ${credits.rep}
        and (${quotas.plan} = ${credits.plan} or ${quotas.plan} = ${credits.sub_plan})
        and ${quotas.month} = ${credits.month} ;;
      relationship: many_to_many
    }
"""


@pytest.fixture
def attainment() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duckdb.connect()
    connection.execute("CREATE MACRO from_base(digits, radix) AS CAST('0x' || digits AS UBIGINT)")
    connection.execute("CREATE SCHEMA shop")
    connection.execute(
        "CREATE TABLE shop.quotas AS SELECT * FROM (VALUES"
        " (1, 'u', 'P', 'm1', 100), (2, 'u', 'S', 'm1', 40), (3, 'v', 'P', 'm1', 50),"
        " (4, 'v', 'P', 'm2', 60)) AS t(id, rep, plan, month, quota)"
    )
    # Credit 10 matches quota 1 on its plan and quota 2 on its sub-plan, so a plain join would count
    # it twice; credit 13 matches no quota.
    connection.execute(
        "CREATE TABLE shop.credits AS SELECT * FROM (VALUES"
        " (10, 'u', 'P', 'S', 'm1', 'bookings', 'a1', 30),"
        " (11, 'u', 'P', NULL, 'm1', 'usage', 'a2', 5),"
        " (12, 'v', 'P', NULL, 'm1', 'bookings', 'a2', 7),"
        " (13, 'w', 'P', NULL, 'm1', 'bookings', 'a3', 1000))"
        " AS t(id, rep, plan, sub_plan, month, kind, account_id, amount)"
    )
    connection.execute(
        "CREATE TABLE shop.accounts AS SELECT * FROM (VALUES ('a1', 200), ('a2', 300), ('a3', 999))"
        " AS t(id, arr)"
    )
    # Each month's goals match each of its quotas.
    connection.execute(
        "CREATE TABLE shop.goals AS SELECT * FROM (VALUES"
        " (20, 'm1', 'new', 50), (21, 'm1', 'lost', -8), (22, 'm2', 'new', 60), (23, 'm3', 'new', 70))"
        " AS t(id, month, name, goal)"
    )
    yield connection
    connection.close()


def test_many_to_many_join_counts_each_row_of_both_views_once(
    tmp_path: Path, attainment: duckdb.DuckDBPyConnection
) -> None:
    conversion = _many_to_many(
        tmp_path,
        """
        explore: quotas {
          join: goals { sql_on: ${quotas.month} = ${goals.month} ;; relationship: many_to_many }
        }
        """,
    )

    def rows(sql: str) -> list[tuple[Any, ...]]:
        return attainment.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    assert rows(
        "SELECT rep, AGG(quotas.total_quota), AGG(goals.total_goal)"
        " FROM metrics.public.quotas AS quotas GROUP BY 1 ORDER BY 1"
    ) == [("u", 140, 42), ("v", 110, 102)]
    assert rows(
        "SELECT AGG(quotas.total_quota), AGG(goals.total_goal)"
        " FROM metrics.public.quotas AS quotas WHERE goals.name = 'new'"
    ) == [(250, 110)]


def test_many_to_many_join_on_a_condition_joins_the_view_s_dataset_on_it(
    tmp_path: Path, attainment: duckdb.DuckDBPyConnection
) -> None:
    conversion = _many_to_many(
        tmp_path,
        f"""
        explore: quotas {{
          {_CREDITS_JOIN}
          join: accounts {{ sql_on: ${{credits.account_id}} = ${{accounts.id}} ;; }}
        }}
        """,
    )
    datasets = conversion.fragment["datasets"]
    credits = _member(datasets, "credits")
    assert credits["primary_key"] == ["id"]
    assert credits["unique_keys"] == [
        ["rep", "month", {"on": ":quotas__plan = plan OR :quotas__plan = sub_plan"}, "id"]
    ]

    def rows(sql: str) -> list[tuple[Any, ...]]:
        return attainment.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    assert rows(
        "SELECT credits.kind, AGG(quotas.total_quota), AGG(credits.total_credit)"
        " FROM metrics.public.quotas AS quotas GROUP BY 1 ORDER BY 1 NULLS LAST"
    ) == [("bookings", 190, 37), ("usage", 100, 5), (None, 60, 0)]
    assert rows(
        "SELECT AGG(quotas.total_quota), AGG(credits.total_credit)"
        " FROM metrics.public.quotas AS quotas WHERE credits.kind = 'usage'"
    ) == [(100, 5)]
    # Each account once per rep, though rep u's quotas and credits reach account a1 three times.
    assert rows(
        "SELECT rep, AGG(credits.accounts.total_arr)"
        " FROM metrics.public.quotas AS quotas GROUP BY 1 ORDER BY 1"
    ) == [("u", 500), ("v", 300)]
    # As Looker reads it, deduping each view's sum on its primary key.
    assert rows(
        f"SELECT {_symmetric_sum('quotas.total_quota_value', 'quotas.id')},"
        f" {_symmetric_sum('quotas.credits.total_credit_value', 'quotas.credits.id')}"
        " FROM metrics.public.quotas AS quotas"
    ) == [(250, 42)]


@pytest.mark.parametrize(
    ("explore", "sql", "expected"),
    [
        (
            "explore: credits {}",
            "SELECT AGG(credits.total_credit) FROM metrics.public.credits AS credits",
            [(1042,)],
        ),
        (
            "explore: accounts {"
            " join: credits { sql_on: ${accounts.id} = ${credits.account_id} ;; relationship: one_to_many }"
            " }",
            "SELECT AGG(accounts.total_arr), AGG(credits.total_credit)"
            " FROM metrics.public.accounts AS accounts",
            [(1499, 1042)],
        ),
    ],
)
def test_many_to_many_join_on_a_condition_shares_a_view_another_explore_reads(
    tmp_path: Path,
    attainment: duckdb.DuckDBPyConnection,
    explore: str,
    sql: str,
    expected: list[tuple[Any, ...]],
) -> None:
    conversion = _many_to_many(tmp_path, f"explore: quotas {{ {_CREDITS_JOIN} }}\n{explore}")
    assert conversion.skipped == {}
    assert _member(conversion.fragment["datasets"], "credits")["primary_key"] == ["id"]

    def rows(sql: str) -> list[tuple[Any, ...]]:
        return attainment.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    assert rows(sql) == expected
    assert rows("SELECT AGG(quotas.total_quota) FROM metrics.public.quotas AS quotas") == [(250,)]


def test_conversion_skips_a_many_to_many_join_without_primary_keys(tmp_path: Path) -> None:
    conversion = _many_to_many(
        tmp_path,
        """
        explore: quotas {
          join: notes { sql_on: ${quotas.month} = ${notes.month} ;; relationship: many_to_many }
        }
        explore: notes {
          join: goals { sql_on: ${notes.month} = ${goals.month} ;; relationship: many_to_many }
        }
        """,
    )
    assert conversion.skipped == {"many_to_many join without primary keys": ["notes", "goals"]}


def test_many_to_many_join_on_a_condition_needs_its_primary_key(tmp_path: Path) -> None:
    # Keyed by the condition alone, the dataset would join many-to-one.
    views = _MANY_TO_MANY_VIEWS.replace(
        "shop.credits ;;\n      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }",
        "shop.credits ;;\n      dimension: id { primary_key: yes sql: {% if x %}${TABLE}.id{% endif %} ;; }",
    )
    with pytest.raises(ValueError, match="primary key that doesn't convert"):
        _many_to_many(
            tmp_path,
            """
            explore: quotas {
              join: credits {
                sql_on: ${quotas.plan} = ${credits.plan} or ${quotas.plan} = ${credits.sub_plan} ;;
                relationship: many_to_many
              }
            }
            """,
            views,
        )


def test_column_docs_agree_across_explores_that_rename_its_field(tmp_path: Path) -> None:
    # `items.products` is renamed in the explore that joins a view named like it, but its column is
    # the same everywhere, so both explores document it alike.
    (tmp_path / "shop.view.lkml").write_text(
        _ONE_TO_MANY_VIEWS.replace(
            "dimension: product_id {",
            'dimension: products { description: "The product" sql: ${TABLE}.products ;; }\n'
            "      dimension: product_id {",
        )
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items { sql_on: ${orders.id} = ${items.order_id} ;; relationship: one_to_many }
        }
        explore: items {
          join: products { sql_on: ${items.product_id} = ${products.id} ;; }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    items = _member(conversion.fragment["datasets"], "items")
    assert _member(items["source"]["columns"], "products")["description"] == "The product"


def test_conversion_skips_a_join_on_several_views(tmp_path: Path) -> None:
    (tmp_path / "support.view.lkml").write_text(
        """
        view: issues {
          sql_table_name: support.issues ;;
          dimension: id { sql: ${TABLE}.id ;; }
          dimension: account_id { sql: ${TABLE}.account_id ;; }
        }
        view: mappings {
          sql_table_name: support.mappings ;;
          dimension: issue_id { sql: ${TABLE}.issue_id ;; }
          dimension: account_id { sql: ${TABLE}.account_id ;; }
        }
        view: accounts {
          sql_table_name: support.accounts ;;
          dimension: id { sql: ${TABLE}.id ;; }
        }
        view: regions {
          sql_table_name: support.regions ;;
          dimension: account_id { sql: ${TABLE}.account_id ;; }
        }
        """
    )
    (tmp_path / "support.model.lkml").write_text(
        """
        include: "*.view"
        explore: issues {
          join: mappings { sql_on: ${issues.id} = ${mappings.issue_id} ;; }
          join: accounts {
            sql_on: coalesce(${mappings.account_id}, ${issues.account_id}) = ${accounts.id} ;;
          }
          join: regions { sql_on: ${accounts.id} = ${regions.account_id} ;; }
        }
        """
    )
    conversion = convert(
        tmp_path / "support.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped == {
        "join on several views": ["accounts"],
        "joined through a skipped join": ["regions"],
    }
    assert _names(conversion.fragment["datasets"]) == ["issues", "mappings"]
    assert _compiler(conversion, "duckdb").compile(
        "SELECT mappings.account_id AS account_id FROM metrics.public.issues AS issues GROUP BY 1"
    )


def test_parameter_without_a_type_is_a_string(tmp_path: Path) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          parameter: store_selector {}
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: is_selected { type: yesno sql: ${TABLE}.store = {% parameter store_selector %} ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    orders = _member(conversion.fragment["datasets"], "orders")
    assert orders["parameters"] == [
        {"name": "store_selector", "datatype": "STRING", "default": None}
    ]


_SIBLING_VIEWS = """
        view: accounts {
          sql_table_name: t.accounts ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          measure: count { type: count }
        }
        view: accounts_timeline {
          sql_table_name: t.accounts_timeline ;;
          dimension: pk { primary_key: yes hidden: yes sql: ${TABLE}.account_id || ${TABLE}.day ;; }
          dimension: account_id { sql: ${TABLE}.account_id ;; }
          dimension: day { type: date sql: ${TABLE}.day ;; }
          measure: active_accounts { type: count_distinct sql: ${account_id} ;; }
        }
        view: loyalty_accounts {
          sql_table_name: t.loyalty_accounts ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: account_id { sql: ${TABLE}.account_id ;; }
          dimension: plan { sql: ${TABLE}.plan ;; }
        }
        view: connections_timeline {
          sql_table_name: t.connections_timeline ;;
          dimension: pk { primary_key: yes hidden: yes sql: ${TABLE}.id || ${TABLE}.day ;; }
          dimension: loyalty_account_id { sql: ${TABLE}.loyalty_account_id ;; }
          dimension: day { type: date sql: ${TABLE}.day ;; }
          dimension: is_up { type: yesno sql: ${TABLE}.is_up ;; }
          measure: up { type: count filters: [is_up: "yes"] }
        }
"""


def test_join_on_two_sibling_views_reads_one_through_the_other(tmp_path: Path) -> None:
    (tmp_path / "product.view.lkml").write_text(_SIBLING_VIEWS)
    (tmp_path / "product.model.lkml").write_text(
        """
        include: "*.view"
        explore: timeline {
          view_name: accounts
          join: accounts_timeline {
            sql_on: ${accounts_timeline.account_id} = ${accounts.id} ;;
            relationship: one_to_many
          }
          join: loyalty_accounts {
            sql_on: ${accounts.id} = ${loyalty_accounts.account_id} ;;
            relationship: one_to_many
          }
          join: connections_timeline {
            sql_on: ${accounts_timeline.day} = ${connections_timeline.day}
              AND ${loyalty_accounts.id} = ${connections_timeline.loyalty_account_id} ;;
            relationship: one_to_many
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "product.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped == {}
    # The loyalty accounts move under the timeline, and connections read them through it.
    datasets = conversion.fragment["datasets"]
    assert [r["name"] for r in _member(datasets, "accounts")["relationships"]] == [
        "accounts_timeline"
    ]
    assert _member(datasets, "accounts_timeline")["relationships"] == [
        {
            "name": "loyalty_accounts",
            "target": "loyalty_accounts",
            "cardinality": "one_to_many",
            "key": [{"name": "account_id", "expr": "account_id"}],
        },
        {
            "name": "connections_timeline",
            "target": "connections_timeline",
            "cardinality": "one_to_many",
            "key": [
                {"name": "accounts_timeline__day", "expr": "DATE(day)"},
                {
                    "name": "loyalty_account_id",
                    "expr": "loyalty_accounts.id",
                },
            ],
        },
    ]

    # Acme has two loyalty accounts; Cora has one, and no timeline. Each connection counts on
    # its own day, once, as Looker's join counts it.
    warehouse = duckdb.connect()
    warehouse.execute("CREATE SCHEMA t")
    warehouse.execute(
        "CREATE TABLE t.accounts AS SELECT * FROM (VALUES ('acme'), ('cora')) AS x(id)"
    )
    warehouse.execute(
        "CREATE TABLE t.accounts_timeline AS SELECT * FROM (VALUES"
        " ('acme', DATE '2026-11-01'), ('acme', DATE '2026-11-02')) AS x(account_id, day)"
    )
    warehouse.execute(
        "CREATE TABLE t.loyalty_accounts AS SELECT * FROM (VALUES"
        " ('fa1', 'acme', 'pro'), ('fa2', 'acme', 'free'), ('fc1', 'cora', 'pro'))"
        " AS x(id, account_id, plan)"
    )
    warehouse.execute(
        "CREATE TABLE t.connections_timeline AS SELECT * FROM (VALUES"
        " ('sf', 'fa1', DATE '2026-11-01', true), ('pg', 'fa2', DATE '2026-11-01', true),"
        " ('sf', 'fa1', DATE '2026-11-02', true), ('pg', 'fa2', DATE '2026-11-02', false),"
        " ('x', 'fc1', DATE '2026-11-01', true)) AS x(id, loyalty_account_id, day, is_up)"
    )

    def rows(sql: str) -> list[tuple[Any, ...]]:
        return warehouse.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    assert rows(
        "SELECT accounts_timeline.day AS day, AGG(accounts_timeline.connections_timeline.up) AS up,"
        " AGG(accounts_timeline.active_accounts) AS active"
        " FROM metrics.public.accounts AS accounts"
        " WHERE accounts_timeline.day IS NOT NULL GROUP BY 1 ORDER BY 1"
    ) == [(date(2026, 11, 1), 2, 1), (date(2026, 11, 2), 1, 1)]
    assert rows(
        "SELECT accounts_timeline.loyalty_accounts.plan AS plan, AGG(accounts_timeline.connections_timeline.up) AS up"
        " FROM metrics.public.accounts AS accounts GROUP BY 1 ORDER BY 1"
    ) == [("free", 1), ("pro", 2), (None, 0)]


def test_join_order_preserves_sibling_relationships_and_diagnostics(tmp_path: Path) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
        }
        view: accounts {
          sql_table_name: shop.accounts ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: order_id { sql: ${TABLE}.order_id ;; }
        }
        view: owners {
          sql_table_name: shop.owners ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: order_id { sql: ${TABLE}.order_id ;; }
          dimension: region_id { sql: ${TABLE}.region_id ;; }
        }
        view: regions {
          sql_table_name: shop.regions ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
        }
        view: events {
          sql_table_name: shop.events ;;
          dimension: account_id { sql: ${TABLE}.account_id ;; }
          dimension: owner_id { sql: ${TABLE}.owner_id ;; }
        }
        """
    )
    declarations = [
        """
        join: accounts { sql_on: ${orders.id} = ${accounts.order_id} ;; }
        join: regions { sql_on: ${owners.region_id} = ${regions.id} ;; }
        join: owners { sql_on: ${orders.id} = ${owners.order_id} ;; }
        join: events {
          sql_on: ${accounts.id} = ${events.account_id} AND ${owners.id} = ${events.owner_id} ;;
        }
        """,
        """
        join: accounts { sql_on: ${orders.id} = ${accounts.order_id} ;; }
        join: owners { sql_on: ${orders.id} = ${owners.order_id} ;; }
        join: regions { sql_on: ${owners.region_id} = ${regions.id} ;; }
        join: events {
          sql_on: ${accounts.id} = ${events.account_id} AND ${owners.id} = ${events.owner_id} ;;
        }
        """,
        """
        join: accounts { sql_on: ${orders.id} = ${accounts.order_id} ;; }
        join: events {
          sql_on: ${accounts.id} = ${events.account_id} AND ${owners.id} = ${events.owner_id} ;;
        }
        join: regions { sql_on: ${owners.region_id} = ${regions.id} ;; }
        join: owners { sql_on: ${orders.id} = ${owners.order_id} ;; }
        """,
        """
        join: accounts { sql_on: ${orders.id} = ${accounts.order_id} ;; }
        join: owners { sql_on: ${orders.id} = ${owners.order_id} ;; }
        join: events {
          sql_on: ${accounts.id} = ${events.account_id} AND ${owners.id} = ${events.owner_id} ;;
        }
        join: regions { sql_on: ${owners.region_id} = ${regions.id} ;; }
        """,
    ]
    conversions = []
    for joins in declarations:
        (tmp_path / "shop.model.lkml").write_text(
            f'include: "*.view"\nexplore: orders {{\n{joins}\n}}'
        )
        conversions.append(
            convert(tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow")
        )

    def relationship_graph(conversion: Conversion) -> dict[str, list[tuple[str, str, Any]]]:
        return {
            dataset["name"]: sorted(
                (relationship["name"], relationship["target"], relationship["key"])
                for relationship in dataset.get("relationships", [])
            )
            for dataset in conversion.fragment["datasets"]
        }

    graphs = list(map(relationship_graph, conversions))
    declared_graph = {
        "orders": [
            ("accounts", "accounts", [{"name": "order_id", "expr": "id"}]),
            ("owners", "owners", [{"name": "order_id", "expr": "id"}]),
        ],
        "accounts": [],
        "owners": [("regions", "regions", [{"name": "id", "expr": "region_id"}])],
        "regions": [],
    }
    sibling_graph = {
        "orders": [("accounts", "accounts", [{"name": "order_id", "expr": "id"}])],
        "accounts": [
            (
                "events",
                "events",
                [
                    {"name": "account_id", "expr": "id"},
                    {"name": "owner_id", "expr": "owners.id"},
                ],
            ),
            ("owners", "owners", [{"name": "order_id", "expr": "order_id"}]),
        ],
        "events": [],
        "owners": [("regions", "regions", [{"name": "id", "expr": "region_id"}])],
        "regions": [],
    }
    # Match main's behavior when regions already hangs off owners: it prevents moving that
    # sibling. When events is considered before regions, the converter can safely reparent owners.
    assert graphs == [declared_graph, declared_graph, sibling_graph, sibling_graph]
    assert [conversion.skipped for conversion in conversions] == [
        {"join on several views": ["events"]},
        {"join on several views": ["events"]},
        {},
        {},
    ]


def test_two_parent_join_is_deferred_until_both_siblings_are_joined(tmp_path: Path) -> None:
    (tmp_path / "product.view.lkml").write_text(_SIBLING_VIEWS)
    (tmp_path / "product.model.lkml").write_text(
        """
        include: "*.view"
        explore: timeline {
          view_name: accounts
          join: connections_timeline {
            sql_on: ${accounts_timeline.day} = ${connections_timeline.day}
              AND ${loyalty_accounts.id} = ${connections_timeline.loyalty_account_id} ;;
            relationship: one_to_many
          }
          join: accounts_timeline {
            sql_on: ${accounts_timeline.account_id} = ${accounts.id} ;;
            relationship: one_to_many
          }
          join: loyalty_accounts {
            sql_on: ${accounts.id} = ${loyalty_accounts.account_id} ;;
            relationship: one_to_many
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "product.model.lkml", [], user_attributes={}, connection="metricflow"
    )

    datasets = conversion.fragment["datasets"]
    assert conversion.skipped == {}
    assert [r["name"] for r in _member(datasets, "accounts")["relationships"]] == [
        "accounts_timeline"
    ]
    assert set(_names(_member(datasets, "accounts_timeline")["relationships"])) == {
        "loyalty_accounts",
        "connections_timeline",
    }


def test_join_on_two_sibling_views_reads_the_sibling_as_its_explore_names_it(
    tmp_path: Path,
) -> None:
    (tmp_path / "product.view.lkml").write_text(_SIBLING_VIEWS)
    timeline = "join: accounts_timeline { sql_on: ${accounts_timeline.account_id} = ${accounts.id} ;; relationship: one_to_many }"
    loyalty = "join: loyalty_accounts { sql_on: ${accounts.id} = ${loyalty_accounts.account_id} ;; relationship: %s }"
    connections = (
        "join: connections_timeline { sql_on: ${accounts_timeline.day} = ${connections_timeline.day}"
        " AND ${loyalty_accounts.id} = ${connections_timeline.loyalty_account_id} ;; relationship: one_to_many }"
    )
    explores = [
        ("a", timeline, loyalty % "one_to_many"),
        # Joins the loyalty accounts differently, so their relationship is `b__loyalty_accounts`.
        ("b", timeline, loyalty % "many_to_one"),
        # Joins the loyalty accounts first, so the timeline moves under them.
        ("c", loyalty % "one_to_many", timeline),
    ]
    (tmp_path / "product.model.lkml").write_text(
        'include: "*.view"\n'
        + "".join(
            f"explore: {n} {{ view_name: accounts {x} {y} {connections} }}\n"
            for n, x, y in explores
        )
    )
    conversion = convert(
        tmp_path / "product.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    datasets = conversion.fragment["datasets"]

    def key(dataset: str, relationship: str) -> Any:
        return _member(_member(datasets, dataset)["relationships"], relationship)["key"]

    assert key("accounts_timeline", "connections_timeline")[1]["expr"] == "loyalty_accounts.id"
    assert (
        key("accounts_timeline", "b__connections_timeline")[1]["expr"] == "b__loyalty_accounts.id"
    )
    # The sibling's field as it converts, a date.
    assert (
        key("loyalty_accounts", "connections_timeline")[0]["expr"] == "DATE(accounts_timeline.day)"
    )


def test_conversion_reads_a_join_from_another_view_as_a_copy_of_it(tmp_path: Path) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: buyer_id { sql: ${TABLE}.buyer_id ;; }
          dimension: seller_id { sql: ${TABLE}.seller_id ;; }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { sql: ${TABLE}.id ;; }
          dimension: name { sql: ${TABLE}.name ;; }
          dimension: country_id { sql: ${TABLE}.country_id ;; }
          measure: total_credit { type: sum sql: ${TABLE}.credit ;; }
        }
        view: countries {
          sql_table_name: shop.countries ;;
          dimension: id { sql: ${TABLE}.id ;; }
          dimension: name { sql: ${TABLE}.name ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: users { sql_on: ${orders.buyer_id} = ${users.id} ;; relationship: many_to_one }
          join: seller {
            from: users
            sql_on: ${orders.seller_id} = ${seller.id} ;;
            relationship: many_to_one
          }
          join: countries {
            sql_on: ${seller.country_id} = ${countries.id} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        dashboards=_custom_measures(tmp_path, "seller.total_credit"),
    )
    assert conversion.skipped == {}
    # The copy reads its view's dataset, which has the relationships off the copy too.
    datasets = conversion.fragment["datasets"]
    assert _names(datasets) == ["orders", "users", "countries"]
    assert _names(_member(datasets, "users")["relationships"]) == ["countries"]
    seller = _member(_member(datasets, "orders")["relationships"], "seller")["target"]
    assert seller == "users"
    assert _compiler(conversion, "duckdb").compile(
        "SELECT users.name AS buyer, seller.name AS seller, seller.countries.name AS country"
        " FROM metrics.public.orders AS orders GROUP BY 1, 2, 3"
    )
    # The converted join reads its own copy, whose fields read `seller`, not `users`.
    explore = lkml.load(conversion.lookml["shop.model.lkml"])["explores"][0]
    assert "from" not in _member(explore["joins"], "seller")
    seller = lkml.load(conversion.lookml["seller.view.lkml"])["views"][0]
    assert _member(seller["dimensions"], "name")["sql"] == "seller.name"
    # A dashboard names the copy's measure by the join's name, so only `seller` keeps its type.
    total_credit = _member(seller["measures"], "total_credit")
    assert (total_credit["type"], total_credit["sql"]) == ("sum", "${total_credit_value}")
    users = lkml.load(conversion.lookml["users.view.lkml"])["views"][0]
    total_credit = _member(users["measures"], "total_credit")
    assert (total_credit["type"], total_credit["sql"]) == ("number", "AGG(users.total_credit)")


def test_a_join_from_another_view_whose_fields_differ_reads_its_own_dataset(
    tmp_path: Path,
) -> None:
    # `users.country_name` reads `countries` through `users` in `purchases` and through `seller`
    # in `sales`, relationships named apart, so `seller` can't share `users`' dataset.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: buyer_id { sql: ${TABLE}.buyer_id ;; }
          dimension: seller_id { sql: ${TABLE}.seller_id ;; }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { sql: ${TABLE}.id ;; }
          dimension: country_id { sql: ${TABLE}.country_id ;; }
          dimension: country_name { sql: ${countries.name} ;; }
        }
        view: countries {
          sql_table_name: shop.countries ;;
          dimension: id { sql: ${TABLE}.id ;; }
          dimension: name { sql: ${TABLE}.name ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: purchases {
          view_name: orders
          join: users { sql_on: ${orders.buyer_id} = ${users.id} ;; relationship: many_to_one }
          join: countries {
            sql_on: ${users.country_id} = ${countries.id} ;;
            relationship: many_to_one
          }
        }
        explore: sales {
          view_name: orders
          join: seller {
            from: users
            sql_on: ${orders.seller_id} = ${seller.id} ;;
            relationship: many_to_one
          }
          join: countries {
            sql_on: ${seller.country_id} = ${countries.id} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert _names(conversion.fragment["datasets"]) == ["orders", "users", "countries", "seller"]
    assert Loader().load_dict(conversion.fragment)


def test_converted_lookml_drops_skipped_fields_from_field_lists(conversion: Conversion) -> None:
    explore = _member(lkml.load(conversion.lookml["shop.model.lkml"])["explores"], "revenue")
    joins = {join["name"]: join for join in explore["joins"]}
    assert joins["accounts"]["fields"] == ["accounts.core_fields*", "accounts.account_count"]
    accounts = lkml.load(conversion.lookml["accounts.view.lkml"])["views"][0]
    assert accounts["sets"][0]["fields"] == ["account_id", "region", "account_facts.tier"]


def test_explore_reaching_a_shared_view_another_way_joins_a_copy(conversion: Conversion) -> None:
    explores = lkml.load(conversion.lookml["shop.model.lkml"])["explores"]
    joins = {join["name"]: join for join in _member(explores, "current_regions")["joins"]}
    copy = "region_history__current_regions__region_history"
    assert joins["region_history"]["from"] == copy
    assert "from" not in _member(_member(explores, "revenue")["joins"], "region_history")
    (view,) = lkml.load(conversion.lookml[f"{copy}.view.lkml"])["views"]
    label = _member(view["dimensions"], "history_label")
    assert label["sql"] == "current_regions__region_history.history_label"


def test_converted_lookml_passes_parameters_to_the_base_dataset(conversion: Conversion) -> None:
    explore = _member(lkml.load(conversion.lookml["shop.model.lkml"])["explores"], "revenue")
    assert explore["sql_table_name"] == (
        "metrics.public.revenue(since => {% parameter revenue.since %}, "
        "min_employees => {% parameter accounts.min_employees %}, "
        "period => {% parameter region_history.period %}, "
        "history_region_in_query => "
        "{% if region_history.history_region._in_query %}TRUE{% else %}NULL{% endif %})"
    )


def test_converted_dashboard_reads_the_converted_explores() -> None:
    conversion = convert(
        MODEL,
        ["revenue"],
        user_attributes={"schema": "analytics"},
        connection="metricflow",
        model_name="sandbox",
        group_label="zz_metricflow",
        dashboards=(DASHBOARD,),
    )
    model = lkml.load(conversion.lookml["sandbox.model.lkml"])
    # Only what the conversion writes, so the model can share a project with others.
    assert model["includes"] == [
        "revenue.view.lkml",
        "accounts.view.lkml",
        "account_facts.view.lkml",
        "region_history.view.lkml",
        "shop.dashboard.lookml",
    ]
    assert [explore["group_label"] for explore in model["explores"]] == ["zz_metricflow"]
    # Only the tile, the merged query and the filter on `revenue` read the converted model. An
    # explore that isn't converted, `goals`, stays on its model, so a merged tile mixes the two.
    # Its custom measures become the revenue view's measures, which its tiles read.
    (dashboard,) = yaml.safe_load(DASHBOARD.read_text())
    model_arr, arr_vs_goal = dashboard["elements"]
    del model_arr["dynamic_fields"], arr_vs_goal["merged_queries"][0]["dynamic_fields"]
    model_arr["fields"][2] = "revenue.pro_arr"
    arr_vs_goal["merged_queries"][0]["fields"][1] = "revenue.eu_free_customers"
    for query in (model_arr, arr_vs_goal["merged_queries"][0], dashboard["filters"][0]):
        query["model"] = "sandbox"
    assert yaml.safe_load(conversion.lookml["shop.dashboard.lookml"]) == [dashboard]


def _custom_conversion(
    tmp_path: Path, tile: dict[str, Any], *patches: tuple[str, str, str] | None
) -> tuple[Conversion, dict[str, Any]]:
    """The shop model, with each patch's `patch[1]` made `patch[2]` in its file `patch[0]`,
    converted with a tile reading a custom measure `x` on `revenue.annual_revenue`; and the
    converted tile."""
    shutil.copytree(MODEL.parent, tmp_path, dirs_exist_ok=True)
    for patch in filter(None, patches):
        (tmp_path / patch[0]).write_text((tmp_path / patch[0]).read_text().replace(*patch[1:]))
    custom = {"measure": "x", "based_on": "revenue.annual_revenue", "type": "sum"}
    tile = {"model": "shop", "explore": "revenue", "fields": ["x"], "dynamic_fields": [{}], **tile}
    tile["dynamic_fields"][0] = {**custom, **tile["dynamic_fields"][0]}
    (tmp_path / "shop.dashboard.lookml").write_text(yaml.safe_dump([{"elements": [tile]}]))
    conversion = convert(
        tmp_path / "shop.model.lkml",
        ["revenue", "current_regions"],
        user_attributes={"schema": "analytics"},
        connection="metricflow",
        model_name="sandbox",
        timezone="America/Los_Angeles",
        dashboards=(tmp_path / "shop.dashboard.lookml",),
    )
    (tile,) = yaml.safe_load(conversion.lookml["shop.dashboard.lookml"])[0]["elements"]
    return conversion, tile


_LA = ("account_facts.view.lkml", "convert_tz: no", "convert_tz: yes")
_GRANTED = ("shop.model.lkml", "explore: revenue {", 'access_grant: x { user_attribute: y allowed_values: ["z"] }\nexplore: revenue { required_access_grants: [x]')  # fmt: skip
_LISTED = ("shop.model.lkml", "explore: revenue {", "explore: revenue { fields: [revenue.annual_revenue]")  # fmt: skip
_SENSITIVE = ("shop.model.lkml", "case_sensitive: no", "")
_INNER = (
    "shop.model.lkml",
    "type: left_outer\n    sql_on: ${revenue.account_id}",
    "type: inner\n    sql_on: ${revenue.account_id}",
)
_ACCOUNT_REGION = ("revenue.view.lkml", "  dimension: tier {", "  dimension: account_region { sql: ${accounts.region} ;; }\n  dimension: tier {")  # fmt: skip
_LIQUID_REGION = ("revenue.view.lkml", "  dimension: tier {", "  dimension: account_region { sql: {% if revenue.is_cbp._is_selected %} ${accounts.region} {% else %} 'EU' {% endif %} ;; }\n  dimension: tier {")  # fmt: skip
_RAW = ("account_facts.view.lkml", "dimension_group: onboarded {", "dimension: onboarded_raw { type: date }\n  dimension_group: onboarded {")  # fmt: skip
_ONBOARDED = {"account_facts.onboarded_date": "2025/02/01 to 2025/04/01"}
_WEEKS = ("account_facts.view.lkml", "timeframes: [date]", "timeframes: [date, week]")
_SHADOWED = ("account_facts.view.lkml", "dimension_group: onboarded {", "dimension: onboarded_date { type: date sql: ${TABLE}.other_at ;; }\n  dimension_group: onboarded {")  # fmt: skip
_ONLY_WEEKS = ("account_facts.view.lkml", "timeframes: [date]", "timeframes: [week]")
_MONTHLY = ("account_facts.view.lkml", "timeframes: [date]", "timeframes: [date, month, year]")
_MIDNIGHT = (
    "DATE(CAST(DATE(accounts.account_facts.onboarded_raw) AS TIMESTAMP WITH TIME ZONE), '{zone}')"
)
_MONTHS = "extract_months(${revenue.month_month}) = 4 # Q2\nOR trunc_months(${revenue.month_month}) = trunc_months(now())"
_ITS = "custom measure filter expression it can't translate"
_SUNDAY = ("shop.model.lkml", "case_sensitive: no", "case_sensitive: no\nweek_start_day: sunday")
_CONVERTED = "DATE(accounts.account_facts.onboarded_raw)"
_CALENDAR_CONVERTS = ("revenue.view.lkml", "type: date\n    convert_tz: no", "type: date")
_REQUIRED = ("revenue.view.lkml", "sql: ${annual_revenue} / NULLIF(${free_customers}, 0) ;;", "sql: ${annual_revenue} / NULLIF(${free_customers}, 0) ;;\n    required_fields: [account_id]")  # fmt: skip
_REQUIRES_SKIPPED = (*_REQUIRED[:2], _REQUIRED[2].replace("account_id", "owner_label"))
_REQUIRES_TIMEFRAME = (*_REQUIRED[:2], _REQUIRED[2].replace("account_id", "month_month"))
_NUMBER = "revenue.arr_per_free_customer"
_UNSTRUNG = ("revenue.view.lkml", 'filters: [revenue.is_cbp: "no", tier: "Free_%"]', 'filters: [revenue.is_cbp: "no"]')  # fmt: skip
_UNREQUIRED = "custom measure on a measure whose required fields are skipped"
_NAMED = "custom measure named like another field"
_UNHELD = "custom measure filter on a value LookML's SQL can't hold"
_ZONE = "custom measure filter on a time in another timezone"


# Each custom measure Looker filters as the converted does, and, with a skip's reason, one it
# can't be sure of, which stays on its tile.
_CUSTOM_CASES = [
    ({"filters": {"revenue.tier": '"Free_x",Pro'}}, {}, None, "UPPER(revenue.tier) = UPPER('Free_x') OR UPPER(revenue.tier) = UPPER('Pro')"),
    ({"filters": {"revenue.tier": "Pro%,%_x,Enterprise"}}, {}, None, "UPPER(revenue.tier) LIKE UPPER('Pro%') OR UPPER(revenue.tier) LIKE UPPER('%_x') OR UPPER(revenue.tier) = UPPER('Enterprise')"),
    ({"filters": {"revenue.tier": "%pro%"}}, {}, _SENSITIVE, "revenue.tier LIKE '%pro%'"),
    ({"filters": {"revenue.is_cbp": "yes,"}}, {}, None, "revenue.is_cbp"),
    ({"type": "count_distinct", "filters": {"revenue.tier": "Pro"}}, {}, None, "UPPER(revenue.tier) = UPPER('Pro')"),
    ({"filters": {"revenue.tier": "-Pro"}}, {}, _SENSITIVE, "NOT revenue.tier = 'Pro' OR revenue.tier IS NULL"),
    ({"filters": {"revenue.days_since_onboarded": 0}}, {}, None, "revenue.days_since_onboarded = 0"),
    ({"filters": _ONBOARDED}, {}, _LA, "DATE(accounts.account_facts.onboarded_raw) >= CAST('2025-02-01' AS DATE) AND DATE(accounts.account_facts.onboarded_raw) < CAST('2025-04-01' AS DATE)"),
    ({"filter_expression": 'substring(${revenue.tier},0,1) = "P" #Pro\nOR substring(${revenue.tier},1,1) = "E"'}, {}, None, "SUBSTR(revenue.tier, 1, 1) = 'P' OR SUBSTR(revenue.tier, 1, 1) = 'E'"),
    ({"filter_expression": _MONTHS}, {}, None, "EXTRACT(MONTH FROM DATE(revenue.month_raw)) = 4 OR DATE_TRUNC('MONTH', DATE(revenue.month_raw)) = DATE_TRUNC('MONTH', CURRENT_DATE('UTC'))"),
    ({"filters": _ONBOARDED}, {}, None, "accounts.account_facts.onboarded_raw >= CAST('2025-02-01 00:00:00' AS TIMESTAMP) AND accounts.account_facts.onboarded_raw < CAST('2025-04-01 00:00:00' AS TIMESTAMP)"),
    ({"filters": {"account_facts.onboarded_month": "2025/02/01 to 2025/04/01"}}, {}, _MONTHLY, "accounts.account_facts.onboarded_raw >= CAST('2025-02-01 00:00:00' AS TIMESTAMP) AND accounts.account_facts.onboarded_raw < CAST('2025-04-01 00:00:00' AS TIMESTAMP)"),
    ({"filters": {"account_facts.onboarded_year": "2025/02/01 to 2025/04/01"}}, {}, _MONTHLY, "accounts.account_facts.onboarded_raw >= CAST('2025-02-01 00:00:00' AS TIMESTAMP) AND accounts.account_facts.onboarded_raw < CAST('2025-04-01 00:00:00' AS TIMESTAMP)"),
    ({"filters": {"account_facts.onboarded_month": "2025/02/01 to 2025/04/01"}}, {}, [_LA, _MONTHLY], "custom measure filter on a time it can't read"),
    ({"filters": _ONBOARDED}, {"query_timezone": "user_timezone"}, None, _ZONE),
    ({"filters": _ONBOARDED}, {"query_timezone": "UTC"}, _LA, _ZONE),
    ({"filters": _ONBOARDED}, {}, _RAW, "custom measure filter on a time named like another field"),
    ({"filter_expression": _MONTHS}, {"query_timezone": "user_timezone"}, None, _ITS),
    ({"filter_expression": "extract_months(${revenue.month_year}) = 4"}, {}, None, "custom measure on a field it can't read"),
    ({"filters": {"account_facts.onboarded_date": "this week"}}, {}, _LA, f"DATE_TRUNC('WEEK', {_CONVERTED}) = DATE_TRUNC('WEEK', CURRENT_DATE('America/Los_Angeles'))"),
    ({"filters": {"revenue.month_month": "last month"}}, {}, None, "DATE_TRUNC('MONTH', DATE(revenue.month_raw)) = DATE_ADD('MONTH', -1, DATE_TRUNC('MONTH', CURRENT_DATE('America/Los_Angeles')))"),
    ({"filters": {"revenue.month_month": "1 month ago for 1 month"}}, {}, None, "DATE_TRUNC('MONTH', DATE(revenue.month_raw)) = DATE_ADD('MONTH', -1, DATE_TRUNC('MONTH', CURRENT_DATE('America/Los_Angeles')))"),
    ({"filters": {"account_facts.onboarded_week": "this week"}}, {}, [_LA, _WEEKS], f"DATE_TRUNC('WEEK', {_CONVERTED}) = DATE_TRUNC('WEEK', CURRENT_DATE('America/Los_Angeles'))"),
    ({"filter_expression": "extract_months(${account_facts.onboarded_week}) = 4"}, {}, [_LA, _WEEKS], "custom measure filter on a time it can't read"),
    ({"filter_expression": "diff_days(now(), ${account_facts.onboarded_date}) < 0"}, {}, None, f"DATE_DIFF('DAY', CURRENT_DATE('America/Los_Angeles'), {_MIDNIGHT.format(zone='America/Los_Angeles')}) < 0"),
    ({"filter_expression": "diff_days(${account_facts.onboarded_date}, now()) < 10"}, {"query_timezone": "Europe/Athens"}, None, f"DATE_DIFF('DAY', {_MIDNIGHT.format(zone='Europe/Athens')}, CURRENT_DATE('Europe/Athens')) < 10"),
    ({"filters": {"account_facts.onboarded_week": "this week"}}, {}, [_LA, _ONLY_WEEKS, _SHADOWED], "custom measure filter on a date it can't translate"),
    ({"filter_expression": "diff_days(${account_facts.onboarded_date}, now()) < 10"}, {}, _LA, _ITS),
    ({"filter_expression": "diff_days(now(), now()) < 10"}, {}, None, _ITS),
    ({"filters": {"revenue.month_month": "this month"}}, {"query_timezone": "user_timezone"}, None, "custom measure filter on a date it can't translate"),
    ({"filters": {"revenue.month_month": "this week"}}, {}, _SUNDAY, "custom measure filter on a date it can't translate"),
    ({"filters": {"account_facts.onboarded_date": "null,after 2025/02/01"}}, {}, _LA, f"{_CONVERTED} IS NULL OR {_CONVERTED} >= CAST('2025-02-01' AS DATE)"),
    ({"filters": {"account_facts.onboarded_date": "before 2025/04/01"}}, {}, None, "accounts.account_facts.onboarded_raw < CAST('2025-04-01 00:00:00' AS TIMESTAMP)"),
    ({"filters": {"revenue.tier": "Pro,NULL"}}, {}, None, "UPPER(revenue.tier) = UPPER('Pro') OR revenue.tier IS NULL"),
    ({"filter_expression": 'NOT ${revenue.is_cbp} AND (${revenue.tier} = "Pro" OR ${revenue.tier} != "Free")'}, {}, None, "NOT revenue.is_cbp AND (UPPER(revenue.tier) = UPPER('Pro') OR UPPER(revenue.tier) <> UPPER('Free'))"),
    ({"filter_expression": 'contains(${revenue.tier}, "pro") OR contains(coalesce(${revenue.tier}, ""), "x")'}, {}, None, "UPPER(revenue.tier) LIKE UPPER('%pro%') OR COALESCE(revenue.tier, '') LIKE '%x%'"),
    ({"filter_expression": "${account_facts.onboarded_date} >= date(2025,02,01)"}, {}, _LA, f"{_CONVERTED} >= CAST('2025-02-01' AS DATE)"),
    ({"filter_expression": "${revenue.month_month} < trunc_months(now())"}, {}, None, "DATE_TRUNC('MONTH', DATE(revenue.month_raw)) < DATE_TRUNC('MONTH', CURRENT_DATE('UTC'))"),
    ({"filter_expression": "${account_facts.onboarded_date} >= date(2025,02,01)"}, {}, None, _ITS),
    ({"filter_expression": "${account_facts.onboarded_date} >= date(2025,02,30)"}, {}, _LA, _ITS),
    ({"filter_expression": 'contains(${revenue.tier}, "5%")'}, {}, None, _ITS),
    ({"filter_expression": '${revenue.tier} > "Pro"'}, {}, None, _ITS),
    ({"filter_expression": "${revenue.is_cbp} AND"}, {}, None, _ITS),
    ({"filter_expression": "NOT is_null(${revenue.tier})"}, {}, None, "NOT revenue.tier IS NULL"),
    ({"filters": {"revenue.tier": "-Pro,-NULL"}}, {}, None, "custom measure filter on a string it can't translate"),
    ({"filters": {"revenue.tier": '-"NULL"'}}, {}, _SENSITIVE, "NOT revenue.tier = 'NULL' OR revenue.tier IS NULL"),
    ({"filters": {"revenue.tier": "-null value"}}, {}, _SENSITIVE, "NOT revenue.tier = 'null value' OR revenue.tier IS NULL"),
    ({"based_on": _NUMBER, "filters": {"revenue.tier": "Pro"}}, {}, None, "custom measure on a measure Looker doesn't aggregate"),
    ({"based_on": _NUMBER}, {}, [_REQUIRES_SKIPPED, _UNSTRUNG], _UNREQUIRED),
    ({"based_on": _NUMBER}, {}, [_REQUIRES_TIMEFRAME, _UNSTRUNG], _UNREQUIRED),
    ({"based_on": _NUMBER, "type": "average"}, {}, None, "custom measure on a number reading a measure that filters a string"),
    ({"filters": {"account_facts.onboarded_date": "before 0001/01/01"}}, {"query_timezone": "Asia/Tokyo"}, None, "accounts.account_facts.onboarded_raw < CAST('0001-01-01 00:00:00' AS TIMESTAMP)"),
    ({"filters": {"account_facts.onboarded_date": "before 2025/02/30"}}, {}, _LA, "custom measure filter on a date it can't translate"),
    ({"filter_expression": '${revenue.tier} = "a;;b"'}, {}, None, _UNHELD),
    ({"filter_expression": "not ${revenue.is_cbp}"}, {}, None, _ITS),
    ({"filter_expression": "(" * 200 + "${revenue.is_cbp}" + ")" * 200}, {}, None, _ITS),
    ({"filter_expression": "NOT " * 1500 + "${revenue.is_cbp}"}, {}, None, _ITS),
    ({"filter_expression": "(NOT " * 24 + "NOT " * 49 + "${revenue.is_cbp}" + ")" * 24}, {}, None, _ITS),
    ({"filter_expression": "${account_facts.onboarded_date} >= date(" + "9" * 4301 + ",7,15)"}, {}, _LA, _ITS),
    ({"filter_expression": "${account_facts.onboarded_date} >= date(999999999999,7,15)"}, {}, _LA, _ITS),
    ({"filter_expression": "${account_facts.onboarded_date} >= date(2020,7,15)"}, {"query_timezone": "user_timezone"}, _LA, _ITS),
    ({"filter_expression": "${revenue.calendar_month} < trunc_months(now())"}, {}, _CALENDAR_CONVERTS, "custom measure filter on a time it can't read"),
    ({"filters": {"revenue.tier": "Pro%,-Free"}}, {}, None, "custom measure filter on a string it can't translate"),
    ({"filters": {"revenue.tier": "-%pro%"}}, {}, None, "custom measure filter on a string it can't translate"),
    ({"filters": {"revenue.tier": "%;;%"}}, {}, None, _UNHELD),
    ({"filters": {"revenue.tier": "%{{ 1 }}%"}}, {}, None, _UNHELD),
    ({"filters": {"revenue.tier": "{% if x %}"}}, {}, None, _UNHELD),
    ({"filters": {"revenue.tier": "%${revenue.tier}%"}}, {}, None, _UNHELD),
    ({"filter_expression": 'substring(${revenue.tier},0,1) = ";;"'}, {}, None, _UNHELD),
    ({"filter_expression": 'substring(${revenue.tier},0,1) = "{{ 1 }}"'}, {}, None, _UNHELD),
    ({"filters": {"revenue.is_cbp": "no,"}}, {}, None, "filter on a yesno"),
    ({"type": "count"}, {}, None, "custom measure of another type than its measure's"),
    ({"type": "sum_distinct", "based_on": "revenue.free_customers"}, {}, None, "custom measure of another type than its measure's"),
    ({"filter_expression": "substring(${revenue.tier},0,1) = 6"}, {}, None, _ITS),
    ({"filter_expression": 'substring(__looker_field_2,0,1) = "6"'}, {}, None, _ITS),
    ({}, {}, _GRANTED, "custom measure in a model with access grants"),
    ({}, {}, _LISTED, "custom measure on a view whose fields the explore lists"),
    ({"measure": "tier"}, {}, None, _NAMED),
    ({"measure": "month_month"}, {}, None, _NAMED),
    ({"filters": {"accounts.region": "EU"}}, {}, _INNER, "(UPPER(accounts.region) = UPPER('EU')) AND (${accounts.account_id} IS NOT NULL)"),
    ({"filter_expression": "${revenue.is_cbp} # ${accounts.region}"}, {}, _INNER, "revenue.is_cbp"),
    ({"filter_expression": "is_null(${revenue.account_region})"}, {}, [_INNER, _ACCOUNT_REGION], "(revenue.account_region IS NULL) AND (${accounts.account_id} IS NOT NULL)"),
    ({"filters": {"accounts.region": None, "revenue.tier": "Pro"}}, {}, _INNER, "UPPER(revenue.tier) = UPPER('Pro')"),
    ({"filters": {"accounts.region": "", "revenue.tier": "Pro"}}, {}, _INNER, "UPPER(revenue.tier) = UPPER('Pro')"),
    ({"based_on": "revenue.free_customers", "type": "count_distinct"}, {}, _SENSITIVE, "custom measure on a measure filtered case sensitively"),
    ({"measure": "legacy_month"}, {}, ("revenue.view.lkml", "dimension_group: month {", "dimension_group: month { alias: [legacy]"), _NAMED),
]  # fmt: skip


@pytest.mark.parametrize(("custom", "tile", "patch", "expected"), _CUSTOM_CASES)
def test_custom_measure_converts_only_where_looker_filters_as_its_metric_does(
    tmp_path: Path, custom: dict[str, Any], tile: dict[str, Any], patch: Any, expected: str
) -> None:
    patches = patch if isinstance(patch, list) else [patch]
    conversion, tile = _custom_conversion(tmp_path, {"dynamic_fields": [custom], **tile}, *patches)
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    model = lkml.load(conversion.lookml["sandbox.model.lkml"])
    explores = model["explores"]
    if expected.startswith(("custom measure", "filter on")):
        # Its tile reads the converted model, which declares the grants its explores require.
        grants = {grant["name"] for grant in model.get("access_grants", [])}
        assert grants >= set(explores[0].get("required_access_grants", []))
        assert tile["model"] == "sandbox"
        # It stays on its tile, and no explore hides a field for it.
        name = custom.get("measure", "x")
        assert conversion.skipped[expected] == [f"shop.dashboard.lookml: {name}"]
        assert tile["dynamic_fields"][0]["based_on"] == custom.get(
            "based_on", "revenue.annual_revenue"
        )
        assert not [f for e in explores for f in e.get("fields", []) if f.startswith("-")]
        return
    sql = f"AGG(revenue.annual_revenue) FILTER(WHERE {expected})"
    measure = {"name": "x", "value_format_name": "usd_0", "type": "number", "sql": sql}
    assert measure in revenue["measures"]
    assert (tile["model"], tile["fields"]) == ("sandbox", ["revenue.x"])
    assert "dynamic_fields" not in tile
    # Another explore sharing the view reads its relationships from its own base, so hides it.
    assert [e.get("fields") for e in explores] == [None, ["ALL_FIELDS*", "-revenue.x"]]


_EU = {"filters": {"accounts.region": "EU"}}
_WHERE = ("shop.model.lkml", "relationship: many_to_one\n    fields:", "relationship: many_to_one\n    sql_where: ${accounts.region} != 'OLD' ;;\n    fields:")  # fmt: skip
_UNEQUATED = (*_INNER[:2], f"{_INNER[2]} + 0")
_LIQUID_WHERE = (*_WHERE[:2], _WHERE[2].replace("${accounts.region} != 'OLD'", "{% if revenue.is_cbp._is_selected %} ${accounts.region} != 'OLD' {% else %} ${revenue.is_cbp} {% endif %}"))  # fmt: skip
_FULL_OUTER = (*_INNER[:2], _INNER[2].replace("inner", "full_outer"))
_OWN_WHERE = (*_WHERE[:2], _WHERE[2].replace("${accounts.region} != 'OLD'", "${revenue.is_cbp}"))
_REQUIRES_HISTORY = ("shop.model.lkml", "fields: [accounts.core_fields*, accounts.account_count]", "fields: [accounts.core_fields*, accounts.account_count]\n    required_joins: [region_history]")  # fmt: skip
_INNER_HISTORY = ("shop.model.lkml", "type: left_outer\n    sql_on: ${revenue.account_id} = ${region_history", "type: inner\n    sql_on: ${revenue.account_id} = ${region_history")  # fmt: skip
_HISTORY_ON_REGION = ("shop.model.lkml", "and ${revenue.calendar_month} <= ${region_history.aligned_date} ;;", "and ${revenue.account_region} = ${region_history.history_region} ;;")  # fmt: skip
_HISTORY_WHERE = ("shop.model.lkml", "and ${revenue.calendar_month} <= ${region_history.aligned_date} ;;", "and ${revenue.calendar_month} <= ${region_history.aligned_date} ;;\n    sql_where: ${revenue.is_cbp} ;;")  # fmt: skip


# Looker joins the view a custom measure's filter reads whenever a query uses it, and the join's
# `sql_where`, or an inner join, then drops the query's other rows too. The converted measure's
# filter reads the same `sql_where`, so Looker joins the converted view in the same queries.
@pytest.mark.parametrize(
    ("patches", "where"),
    [
        ([_INNER], "${accounts.account_id} IS NOT NULL"),
        ([_WHERE], "${accounts.region} != 'OLD'"),
        ([_INNER, _WHERE], "(${accounts.region} != 'OLD') AND ${accounts.account_id} IS NOT NULL"),
    ],
)
def test_custom_measure_through_a_join_that_drops_rows_reads_its_sql_where(
    tmp_path: Path, patches: list[tuple[str, str, str]], where: str
) -> None:
    conversion, tile = _custom_conversion(tmp_path, {"dynamic_fields": [_EU]}, *patches)
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    (measure,) = [m for m in revenue["measures"] if m["name"] == "x"]
    condition = "UPPER(accounts.region) = UPPER('EU')"
    assert (
        measure["sql"] == f"AGG(revenue.annual_revenue) FILTER(WHERE ({condition}) AND ({where}))"
    )
    (explore, _) = lkml.load(conversion.lookml["sandbox.model.lkml"])["explores"]
    (join,) = [join for join in explore["joins"] if join["name"] == "accounts"]
    assert join["sql_where"] == where
    assert tile["fields"] == ["revenue.x"]


# Its own view's join, `sql_where` included, joins for it as it does for any of the view's fields,
# with the joins it requires.
@pytest.mark.parametrize(
    "patches",
    [[], [_OWN_WHERE], [_REQUIRES_HISTORY, _HISTORY_WHERE]],
    ids=["listed", "sql_where", "required_join"],
)
def test_custom_measure_on_a_join_listing_its_fields_joins_the_list(
    tmp_path: Path, patches: list[tuple[str, str, str]]
) -> None:
    custom = {"based_on": "accounts.account_count", "type": "count", **_EU}
    conversion, tile = _custom_conversion(tmp_path, {"dynamic_fields": [custom]}, *patches)
    (accounts,) = lkml.load(conversion.lookml["accounts.view.lkml"])["views"]
    sql = "AGG(accounts.account_count) FILTER(WHERE UPPER(accounts.region) = UPPER('EU'))"
    assert {"name": "x", "type": "number", "sql": sql} in accounts["measures"]
    (explore, other) = lkml.load(conversion.lookml["sandbox.model.lkml"])["explores"]
    (join,) = [join for join in explore["joins"] if join["name"] == "accounts"]
    assert join["fields"] == ["accounts.core_fields*", "accounts.account_count", "x"]
    assert other["fields"] == ["ALL_FIELDS*", "-accounts.x"]
    assert tile["fields"] == ["accounts.x"]


# An inner join whose dropped rows no `sql_where` keeps, or a `sql_where` that reads only other
# views, which wouldn't make Looker join the converted view.
@pytest.mark.parametrize(
    ("custom", "patches"),
    [
        (_EU, [_UNEQUATED]),
        (_EU, [_UNEQUATED, _WHERE]),
        (_EU, [_OWN_WHERE]),
        (_EU, [_LIQUID_WHERE]),
        ({"filter_expression": "is_null(${revenue.account_region})"}, [_INNER, _LIQUID_REGION]),
        ({"based_on": "accounts.account_count", "type": "count"}, [_UNEQUATED]),
        ({"based_on": "accounts.account_count", "type": "count", **_EU}, [_FULL_OUTER]),
    ],
)
def test_custom_measure_through_a_join_it_cant_mirror_stays_on_its_tile(
    tmp_path: Path, custom: dict[str, Any], patches: list[tuple[str, str, str]]
) -> None:
    conversion, tile = _custom_conversion(tmp_path, {"dynamic_fields": [custom]}, *patches)
    reason = "custom measure filter on a join that drops rows"
    if _FULL_OUTER in patches:
        reason = "custom measure through a full outer join"
    assert conversion.skipped[reason] == ["shop.dashboard.lookml: x"]
    assert "dynamic_fields" in tile


# Looker joins a join's `required_joins` with it, so an inner one drops rows too.
def test_custom_measure_reads_the_sql_where_of_the_joins_its_join_requires(
    tmp_path: Path,
) -> None:
    patches = (_REQUIRES_HISTORY, _INNER_HISTORY)
    conversion, _ = _custom_conversion(tmp_path, {"dynamic_fields": [_EU]}, *patches)
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    (measure,) = [m for m in revenue["measures"] if m["name"] == "x"]
    (explore, _) = lkml.load(conversion.lookml["sandbox.model.lkml"])["explores"]
    (join,) = [join for join in explore["joins"] if join["name"] == "region_history"]
    assert measure["sql"].endswith(f" AND ({join['sql_where']}))")


# Looker joins the views another join's `sql_on` reads, through its dimensions too.
def test_custom_measure_reads_the_sql_where_of_the_joins_a_join_reads(tmp_path: Path) -> None:
    custom = {"filters": {"region_history.history_region": "EU"}}
    patches = (_INNER, _ACCOUNT_REGION, _HISTORY_ON_REGION)
    conversion, tile = _custom_conversion(tmp_path, {"dynamic_fields": [custom]}, *patches)
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    (measure,) = [m for m in revenue["measures"] if m["name"] == "x"]
    assert " AND (${accounts.account_id} IS NOT NULL)" in measure["sql"]
    assert tile["fields"] == ["revenue.x"]


_INNER_FACTS = ("shop.model.lkml", "join: account_facts {\n    sql_on:", "join: account_facts {\n    type: inner\n    sql_on:")  # fmt: skip
_FACTS_TIER = ("accounts.view.lkml", "  dimension: region {", "  dimension: facts_tier { sql: ${account_facts.tier} ;; }\n  dimension: region {")  # fmt: skip
_FACTS_WHERE = ("shop.model.lkml", "relationship: many_to_one\n    fields:", "relationship: many_to_one\n    sql_where: ${accounts.facts_tier} != 'x' ;;\n    fields:")  # fmt: skip
_LIQUID_FACTS_WHERE = (*_FACTS_WHERE[:2], _FACTS_WHERE[2].replace("${accounts.facts_tier} != 'x'", "{% if revenue.is_cbp._is_selected %} ${accounts.facts_tier} != 'x' {% else %} ${accounts.region} != 'x' {% endif %}"))  # fmt: skip


# Looker joins the views a join's `sql_where` reads with it.
def test_custom_measure_reads_the_sql_where_of_the_joins_a_sql_where_reads(
    tmp_path: Path,
) -> None:
    patches = (_INNER_FACTS, _FACTS_TIER, _FACTS_WHERE)
    conversion, tile = _custom_conversion(tmp_path, {"dynamic_fields": [_EU]}, *patches)
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    (measure,) = [m for m in revenue["measures"] if m["name"] == "x"]
    assert " AND (${accounts.facts_tier} != 'x')" in measure["sql"]
    assert " AND (${account_facts.composite_id} IS NOT NULL)" in measure["sql"]
    assert tile["fields"] == ["revenue.x"]


# Liquid may leave a view a join's `sql_where` reads unread, and its join with it.
def test_custom_measure_through_a_sql_where_reading_a_join_in_liquid_stays_on_its_tile(
    tmp_path: Path,
) -> None:
    custom = {"based_on": "accounts.account_count", "type": "count", **_EU}
    patches = (_INNER_FACTS, _FACTS_TIER, _LIQUID_FACTS_WHERE)
    conversion, tile = _custom_conversion(tmp_path, {"dynamic_fields": [custom]}, *patches)
    reason = "custom measure filter on a join that drops rows"
    assert conversion.skipped[reason] == ["shop.dashboard.lookml: x"]
    assert "dynamic_fields" in tile


# Only an equality the `sql_on` ANDs, of the fields it reads, not of the SQL's own columns,
# proves a field of an unmatched row NULL.
@pytest.mark.parametrize(
    "on",
    [
        "LOWER(${revenue.account_id}) = LOWER(${accounts.account_id}) AND NOT (TRUE AND ${revenue.account_id} = ${accounts.composite_id} AND FALSE)",
        "COALESCE(${accounts.composite_id}, ${accounts.account_id}) = ${revenue.account_id} AND __ref0 = ${revenue.account_id}",
    ],
    ids=["nested_equality", "placeholder_collision"],
)  # fmt: skip
def test_custom_measure_through_an_inner_join_equating_no_field_stays_on_its_tile(
    tmp_path: Path, on: str
) -> None:
    patch = ("shop.model.lkml", "sql_on: ${revenue.account_id} = ${accounts.account_id} ;;", f"sql_on: {on} ;;")  # fmt: skip
    conversion, tile = _custom_conversion(tmp_path, {"dynamic_fields": [_EU]}, _INNER, patch)
    reason = "custom measure filter on a join that drops rows"
    assert conversion.skipped[reason] == ["shop.dashboard.lookml: x"]
    assert "dynamic_fields" in tile


# A join the converted explore skips can't join for it, whether its view or its filter's
# requires it.
@pytest.mark.parametrize(
    "custom", [{"based_on": "accounts.account_count", "type": "count", **_EU}, _EU]
)
def test_custom_measure_requiring_a_skipped_join_stays_on_its_tile(
    tmp_path: Path, custom: dict[str, Any]
) -> None:
    many = ("shop.model.lkml", "and ${revenue.calendar_month} <= ${region_history.aligned_date} ;;", "and ${revenue.calendar_month} <= ${region_history.aligned_date} ;;\n    relationship: one_to_many")  # fmt: skip
    patches = (_REQUIRES_HISTORY, many)
    conversion, tile = _custom_conversion(tmp_path, {"dynamic_fields": [custom]}, *patches)
    reason = "custom measure through a join the explore skips"
    assert conversion.skipped[reason] == ["shop.dashboard.lookml: x"]
    assert "dynamic_fields" in tile


_SIBLING_MODEL = """
    include: "*.view"
    explore: timeline {
      view_name: accounts
      join: accounts_timeline {
        type: inner
        sql_on: ${accounts_timeline.account_id} = ${accounts.id} ;;
        relationship: one_to_many
      }
      join: loyalty_accounts {
        sql_on: ${accounts.id} = ${loyalty_accounts.account_id} ;;
        relationship: one_to_many
      }
      join: connections_timeline {
        sql_on: ${accounts_timeline.day} = ${connections_timeline.day}
          AND ${loyalty_accounts.id} = ${connections_timeline.loyalty_account_id} ;;
        relationship: one_to_many
      }
      join: loyalty_events {
        sql_on: ${loyalty_accounts.id} = ${loyalty_events.loyalty_account_id} ;;
        relationship: one_to_many
      }
    }
"""
_LOYALTY_EVENTS = """
    view: loyalty_events {
      sql_table_name: t.loyalty_events ;;
      dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
      dimension: loyalty_account_id { sql: ${TABLE}.loyalty_account_id ;; }
      dimension: is_up { type: yesno sql: ${TABLE}.is_up ;; }
    }
"""


# The converter moves the loyalty accounts under the timeline for the connections, which read
# both. Looker joins them, and a join reading only them, from the accounts, so a query on Cora,
# with a pro loyalty account and no timeline, counts her where the converted path doesn't. A
# connection's row has her timeline, unless its join can match without it, which no relationship
# holds.
_SIBLING = "custom measure on a view read through a sibling"


@pytest.mark.parametrize(
    ("filters", "patches", "reason"),
    [
        ({"connections_timeline.is_up": "yes"}, [], None),
        (
            {"connections_timeline.is_up": "yes"},
            [("${loyalty_accounts.id} = ${connections_timeline.loyalty_account_id}", "${loyalty_accounts.id} = ${connections_timeline.loyalty_account_id} AND ${loyalty_accounts.plan} != 'OR'")],
            None,
        ),
        (
            {"connections_timeline.is_up": "yes"},
            [("\n          AND", "\n          # OR is unnecessary\n          AND")],
            None,
        ),
        ({"loyalty_accounts.plan": "pro"}, [], _SIBLING),
        ({"loyalty_events.is_up": "yes"}, [], _SIBLING),
        (
            {"loyalty_events.is_up": "yes"},
            [
                ("${loyalty_accounts.id} = ${loyalty_events", "${accounts.id} = ${loyalty_events"),
                ("loyalty_events.loyalty_account_id} ;;", "loyalty_events.loyalty_account_id} ;;\n        sql_where: ${loyalty_events.is_up} AND ${loyalty_accounts.plan} = 'pro' ;;"),
            ],
            _SIBLING,
        ),
        (
            {"loyalty_events.is_up": "yes"},
            [
                ("${loyalty_accounts.id} = ${loyalty_events", "${accounts.id} = ${loyalty_events"),
                ("loyalty_events.loyalty_account_id} ;;", "loyalty_events.loyalty_account_id} ;;\n        required_joins: [loyalty_accounts]"),
            ],
            _SIBLING,
        ),
        (
            {"connections_timeline.is_up": "yes"},
            [("\n          AND", " OR")],
            "custom measure on a field it can't read",
        ),
    ],
    ids=["through_its_join", "quoted_or", "commented_or", "moved", "joined_off_moved", "where_reads_moved", "requires_moved", "or_join"],
)  # fmt: skip
def test_custom_measure_on_a_view_read_through_a_sibling_stays_on_its_tile(
    tmp_path: Path,
    filters: dict[str, str],
    patches: list[tuple[str, str]],
    reason: str | None,
) -> None:
    model = _SIBLING_MODEL
    for patch in patches:
        assert patch[0] in model
        model = model.replace(*patch)
    (tmp_path / "product.view.lkml").write_text(_SIBLING_VIEWS + _LOYALTY_EVENTS)
    (tmp_path / "product.model.lkml").write_text(model)
    custom = {"measure": "x", "based_on": "accounts.count", "type": "count", "filters": filters}
    tile = {"model": "product", "explore": "timeline", "fields": ["accounts.count", "x"]}
    dashboard = tmp_path / "product.dashboard.lookml"
    dashboard.write_text(yaml.safe_dump([{"elements": [{**tile, "dynamic_fields": [custom]}]}]))
    conversion = convert(
        tmp_path / "product.model.lkml",
        ["timeline"],
        user_attributes={},
        connection="metricflow",
        dashboards=(dashboard,),
    )
    skipped = [
        r for r, entries in conversion.skipped.items() if "product.dashboard.lookml: x" in entries
    ]
    assert skipped == ([reason] if reason else [])


def test_converted_custom_measure_renames_its_pivoted_series_and_expressions(
    tmp_path: Path,
) -> None:
    tile = {
        "fields": ["x"],
        "series_labels": {
            "EU - x": "European",
            "Outbound - AE - x": "AE",
            "x": "X",
            "x - revenue.annual_revenue": "Revenue in x",
        },
        "hidden_pivots": {
            "EU": {"measure_names": ["x"]},
            "x": {"is_entire_pivot_hidden": True},
            2025: {"measure_names": ["x"]},
        },
        "pivots": ["revenue.tier"],
        "column_order": ["x", "2026-01_x", "$$$_row_total_$$$_x", "2026-01_revenue.annual_revenue"],
        "filter_expression": '# a ` or " in a comment\n${x} > 0 OR matches_filter(${revenue.tier}, `${x}`)',
    }
    _, converted = _custom_conversion(tmp_path, {"dynamic_fields": [{}], **tile})
    assert converted["series_labels"] == {
        "EU - revenue.x": "European",
        "Outbound - AE - revenue.x": "AE",
        "revenue.x": "X",
        "x - revenue.annual_revenue": "Revenue in x",
    }
    assert converted["hidden_pivots"] == {
        "EU": {"measure_names": ["revenue.x"]},
        "x": {"is_entire_pivot_hidden": True},
        2025: {"measure_names": ["revenue.x"]},
    }
    assert converted["column_order"] == [
        "revenue.x",
        "2026-01_revenue.x",
        "$$$_row_total_$$$_revenue.x",
        "2026-01_revenue.annual_revenue",
    ]
    expression = (
        '# a ` or " in a comment\n${revenue.x} > 0 OR matches_filter(${revenue.tier}, `${x}`)'
    )
    assert converted["filter_expression"] == expression


_ORDERED = ["EU_revenue.annual_revenue", "revenue.annual_revenue", "EU_revenue"]
_NATIVE = ["revenue.annual_revenue"]
_REVENUE = {"measure": "revenue", "based_on": "revenue.annual_revenue", "type": "sum"}


@pytest.mark.parametrize(
    ("tile", "skipped"),
    [
        # `EU_revenue.annual_revenue` ends in both `revenue` and `revenue.annual_revenue`.
        (
            {
                "fields": ["revenue", *_NATIVE],
                "dynamic_fields": [_REVENUE],
                "pivots": ["revenue.tier"],
                "column_order": _ORDERED,
            },
            ["revenue"],
        ),
        # A merged tile's columns name the fields of all its queries.
        (
            {
                "fields": _NATIVE,
                "pivots": ["revenue.tier"],
                "column_order": _ORDERED,
                "merged_queries": [
                    {
                        "model": "shop",
                        "explore": "revenue",
                        "fields": ["revenue"],
                        "dynamic_fields": [_REVENUE],
                    }
                ],
            },
            ["revenue"],
        ),
        # `EU_y_x` ends in both `x` and `y_x`.
        (
            {
                "fields": ["x", "y_x"],
                "dynamic_fields": [{}, {**_REVENUE, "measure": "y_x"}],
                "pivots": ["revenue.tier"],
                "column_order": ["EU_y_x", "EU_x"],
            },
            ["x", "y_x"],
        ),
        # `eu_x` is the tile's unselected `eu_x` or its `x` pivoted on `eu`.
        (
            {
                "fields": ["x"],
                "dynamic_fields": [{}, {**_REVENUE, "measure": "eu_x", "is_disabled": True}],
                "pivots": ["revenue.tier"],
                "column_order": ["eu_x"],
            },
            ["x"],
        ),
        (
            {
                "fields": ["x"],
                "dynamic_fields": [{}, {**_REVENUE, "measure": "eu_x"}],
                "pivots": ["revenue.tier"],
                "column_order": ["eu_x"],
            },
            ["x", "eu_x"],
        ),
        # A merged query's own columns name its fields.
        (
            {
                "fields": _NATIVE,
                "merged_queries": [
                    {
                        "model": "shop",
                        "explore": "revenue",
                        "fields": ["z", "y_z"],
                        "dynamic_fields": [
                            {**_REVENUE, "measure": "z"},
                            {**_REVENUE, "measure": "y_z"},
                        ],
                        "pivots": ["revenue.tier"],
                        "column_order": ["EU_y_z", "EU_z"],
                    }
                ],
            },
            ["z", "y_z"],
        ),
    ],
)
def test_custom_measure_in_a_pivoted_column_another_name_ends_stays_skipped(
    tmp_path: Path, tile: dict[str, Any], skipped: list[str]
) -> None:
    conversion, converted = _custom_conversion(tmp_path, tile)
    for query, original in zip(
        [converted, *converted.get("merged_queries", [])],
        [tile, *tile.get("merged_queries", [])],
        strict=True,
    ):
        assert query.get("column_order") == original.get("column_order")
    assert conversion.skipped["custom measure in a pivoted column it can't rename"] == [
        f"shop.dashboard.lookml: {name}" for name in skipped
    ]


def test_custom_measure_in_an_unpivoted_tiles_columns_converts(tmp_path: Path) -> None:
    tile = {
        "fields": ["x", "y_x"],
        "dynamic_fields": [{}, {**_REVENUE, "measure": "y_x"}],
        "column_order": ["y_x", "x"],
    }
    _, converted = _custom_conversion(tmp_path, tile)
    assert converted["column_order"] == ["revenue.y_x", "revenue.x"]


def _dashboards_conversion(
    tmp_path: Path, dashboards: dict[str, list[dict[str, Any]]]
) -> tuple[Conversion, dict[str, list[dict[str, Any]]]]:
    """The shop model converted with each dashboard's tiles, each reading its custom measure on
    `revenue.annual_revenue`, named by its `element` if it has one; and the converted tiles by
    dashboard."""
    shutil.copytree(MODEL.parent, tmp_path, dirs_exist_ok=True)
    paths = []
    for name, customs in dashboards.items():
        tiles = [
            {
                **({"name": custom.pop("element")} if "element" in custom else {}),
                "model": "shop",
                "explore": "revenue",
                "fields": [custom["measure"]],
                "dynamic_fields": [
                    {"based_on": "revenue.annual_revenue", "type": "sum", "label": "X", **custom}
                ],
            }
            for custom in customs
        ]
        paths.append(tmp_path / name)
        paths[-1].write_text(yaml.safe_dump([{"elements": tiles}]))
    conversion = convert(
        tmp_path / "shop.model.lkml",
        ["revenue", "current_regions"],
        user_attributes={"schema": "analytics"},
        connection="metricflow",
        model_name="sandbox",
        timezone="America/Los_Angeles",
        dashboards=tuple(paths),
    )
    converted = {
        name: yaml.safe_load(conversion.lookml[name])[0]["elements"] for name in dashboards
    }
    return conversion, converted


_PRO = {"measure": "x", "filters": {"revenue.tier": "Pro"}}
_FREE = {"measure": "x", "filters": {"revenue.tier": "Free"}}


def test_custom_measure_named_like_another_takes_its_dashboards_id(tmp_path: Path) -> None:
    conversion, tiles = _dashboards_conversion(
        tmp_path,
        {
            # Another dashboard defines `x` differently, so each takes its dashboard's id.
            "1.dashboard.lookml": [_PRO, _PRO],
            "2.dashboard.lookml": [_FREE],
            # A field's name takes the id too, which a name that isn't one can't.
            "3.dashboard.lookml": [{"measure": "tier"}],
            "my-shop.dashboard.lookml": [{"measure": "tier"}],
        },
    )
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    names = [measure["name"] for measure in revenue["measures"]]
    assert {"x_1", "x_2", "tier_3"} <= set(names)
    assert "x" not in names
    assert [t["fields"] for t in tiles["1.dashboard.lookml"]] == [["revenue.x_1"]] * 2
    assert tiles["3.dashboard.lookml"][0]["fields"] == ["revenue.tier_3"]
    assert conversion.skipped[_NAMED] == ["my-shop.dashboard.lookml: tier"]


def test_custom_measure_named_like_another_of_its_dashboard_takes_its_tiles_name(
    tmp_path: Path,
) -> None:
    customs = [
        {**_PRO, "element": "Pro ARR (FY27)"},
        {**_FREE, "element": "Free ARR"},
        {**_PRO, "element": "Pro ARR (FY28)"},
        # A tile whose name spells no identifier, or that has none, stays skipped.
        {**_FREE, "element": "€"},
        _FREE,
    ]
    conversion, tiles = _dashboards_conversion(tmp_path, {"1.dashboard.lookml": customs})
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    names = [m["name"] for m in revenue["measures"] if m["name"].startswith("x")]
    assert names == ["x_1_pro_arr_fy27", "x_1_free_arr", "x_1_pro_arr_fy28"]
    assert [t["fields"] for t in tiles["1.dashboard.lookml"]] == [
        ["revenue.x_1_pro_arr_fy27"],
        ["revenue.x_1_free_arr"],
        ["revenue.x_1_pro_arr_fy28"],
        ["x"],
        ["x"],
    ]
    assert conversion.skipped[_NAMED] == ["1.dashboard.lookml: x"] * 2


@pytest.mark.parametrize("custom_type", ["sum", "average", "count_distinct"])
def test_custom_measure_on_a_number_is_that_measure_whatever_its_type(
    tmp_path: Path, custom_type: str
) -> None:
    custom = {"based_on": "revenue.arr_per_free_customer", "type": custom_type, "label": "Target"}
    conversion, tile = _custom_conversion(
        tmp_path, {"dynamic_fields": [custom]}, _REQUIRED, _UNSTRUNG
    )
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    measure = {
        "name": "x",
        "label": "Target",
        "type": "number",
        "sql": "AGG(revenue.arr_per_free_customer)",
        "required_fields": ["account_id"],
    }
    assert measure in revenue["measures"]
    assert tile["fields"] == ["revenue.x"]


def test_regular_midnights_leave_out_zones_whose_clocks_change_at_midnight() -> None:
    assert _regular_midnights("America/Los_Angeles")
    assert not _regular_midnights("America/Asuncion")
    assert not _regular_midnight(date(2017, 10, 1), "America/Asuncion")


_ROW_COUNTS = ("revenue.view.lkml", "measure: Revenue {", 'measure: row_count { type: count }\n  measure: cbp_rows { type: count filters: [is_cbp: "yes"] }\n  measure: pro_rows { type: count filters: [tier: "Pro"] }\n  measure: Revenue {')  # fmt: skip


_CBP = {"revenue.is_cbp": "yes"}


@pytest.mark.parametrize(
    ("custom", "tile", "reads"),
    [
        ({"based_on": "revenue.row_count", "filters": _CBP}, {}, True),
        ({"based_on": "revenue.row_count", "filters": {"revenue.is_cbp": "no"}}, {}, False),
        ({"based_on": "revenue.row_count"}, {}, False),
        # The measure it's built on stays Looker's own aggregate, not its metric.
        ({"based_on": "revenue.cbp_rows"}, {}, False),
        # Its metric matches a string unlike Looker's custom measure, e.g. regardless of case.
        (
            {
                "measure": "pro_rows",
                "based_on": "revenue.row_count",
                "filters": {"revenue.tier": "Pro"},
            },
            {},
            False,
        ),
        # Looker ignores a filter without a value.
        (
            {"based_on": "revenue.row_count", "filters": {**_CBP, "revenue.tier": None}},
            {},
            True,
        ),
        # The measure would show another label or format, where its tile shows it.
        ({"based_on": "revenue.row_count", "filters": _CBP, "label": "CBP"}, {}, False),
        (
            {"based_on": "revenue.row_count", "filters": _CBP, "value_format_name": "percent_2"},
            {},
            False,
        ),
        (
            {"based_on": "revenue.row_count", "filters": _CBP, "label": "CBP"},
            {"fields": ["revenue.cbp_rows"]},
            True,
        ),
        # Its tile would lose a filter, or a column, where it reads both.
        (
            {"based_on": "revenue.row_count", "filters": _CBP},
            {"filters": {"cbp_rows": ">10", "revenue.cbp_rows": "<20"}},
            False,
        ),
        (
            {"based_on": "revenue.row_count", "filters": _CBP},
            {"filters": {"cbp_rows": ">10", "revenue.cbp_rows": ">10"}},
            True,
        ),
        (
            {"based_on": "revenue.row_count", "filters": _CBP},
            {"fields": ["cbp_rows", "revenue.cbp_rows"]},
            False,
        ),
    ],
)
def test_custom_measure_reads_the_measure_of_its_name_only_where_it_counts_the_same(
    tmp_path: Path, custom: dict[str, Any], tile: dict[str, Any], reads: bool
) -> None:
    custom = {"measure": "cbp_rows", "type": "count", **custom}
    name = custom["measure"]
    fields = tile.get("fields", [name])
    conversion, tile = _custom_conversion(
        tmp_path, {"fields": fields, "dynamic_fields": [custom], **tile}, _ROW_COUNTS
    )
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    (measure,) = (m for m in revenue["measures"] if m["name"] == name)
    if custom["based_on"] != f"revenue.{name}":
        assert measure == {"type": "number", "sql": f"AGG(revenue.{name})", "name": name}
    if reads:
        assert (tile["fields"], "dynamic_fields" in tile) == ([f"revenue.{name}"], False)
        assert _NAMED not in conversion.skipped
    elif custom.get("label"):
        # It takes its dashboard's name, keeping its label as its column title.
        renamed = f"{name}_shop"
        assert {"name": renamed, "label": custom["label"]}.items() <= next(
            m for m in revenue["measures"] if m["name"] == renamed
        ).items()
        assert f"revenue.{renamed}" in tile["fields"]
        assert "dynamic_fields" not in tile
        assert _NAMED not in conversion.skipped
    else:
        assert (tile["fields"], tile["dynamic_fields"]) == (fields, [custom])
        assert conversion.skipped[_NAMED] == [f"shop.dashboard.lookml: {name}"]


@pytest.mark.parametrize(
    "patch",
    [
        # The measure shows something else than its count, or links it.
        ("revenue.view.lkml", 'filters: [is_cbp: "yes"] }', 'filters: [is_cbp: "yes"] html: x ;; }'),
        ("revenue.view.lkml", 'filters: [is_cbp: "yes"] }', 'filters: [is_cbp: "yes"] drill_fields: [tier] }'),
        # The converted tile can't read a measure its explore leaves out.
        ("shop.model.lkml", "explore: revenue {", "explore: revenue { fields: [ALL_FIELDS*, -revenue.cbp_rows]"),
    ],
)  # fmt: skip
def test_custom_measure_reads_no_measure_shown_otherwise_or_left_out(
    tmp_path: Path, patch: tuple[str, str, str]
) -> None:
    custom = {
        "measure": "cbp_rows",
        "type": "count",
        "based_on": "revenue.row_count",
        "filters": _CBP,
    }
    conversion, tile = _custom_conversion(
        tmp_path, {"fields": ["cbp_rows"], "dynamic_fields": [custom]}, _ROW_COUNTS, patch
    )
    assert (tile["fields"], tile["dynamic_fields"]) == (["cbp_rows"], [custom])
    assert conversion.skipped[_NAMED] == ["shop.dashboard.lookml: cbp_rows"]


_AGGREGATES = ("revenue.view.lkml", "measure: Revenue {", "measure: row_count { type: count }\n  measure: distinct_revenue { type: average_distinct sql: ${TABLE}.revenue ;; }\n  measure: Revenue {")  # fmt: skip


@pytest.mark.parametrize(
    ("custom_type", "based_on"),
    [
        ("sum_distinct", "annual_revenue"),
        ("count_distinct", "row_count"),
        ("count_distinct", "distinct_revenue"),
    ],
)
def test_custom_measure_of_another_type_aggregates_as_its_measure(
    tmp_path: Path, custom_type: str, based_on: str
) -> None:
    custom = {"type": custom_type, "based_on": f"revenue.{based_on}"}
    conversion, tile = _custom_conversion(tmp_path, {"dynamic_fields": [custom]}, _AGGREGATES)
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    (measure,) = (m for m in revenue["measures"] if m["name"] == "x")
    assert measure["sql"] == f"AGG(revenue.{based_on})"
    assert (tile["fields"], "dynamic_fields" in tile) == (["revenue.x"], False)


def test_converted_tile_renames_its_custom_measure_only_where_it_names_fields(
    tmp_path: Path,
) -> None:
    calculation = {"table_calculation": "y", "expression": 'concat("${x} ", ${x:total})'}
    unconverted = {"measure": "z", "based_on": "revenue.tier", "expression": None}
    settings = {"sorts": ["x desc 0"], "filters": {"revenue.tier": "x"}, "column_order": [{}]}
    tile = {**settings, "title": "x", "series_colors": {"x": "#000"}}
    _, converted = _custom_conversion(
        tmp_path, {**tile, "dynamic_fields": [{}, calculation, unconverted]}
    )
    renamed = {
        "sorts": ["revenue.x desc 0"],
        "series_colors": {"revenue.x": "#000"},
        "fields": ["revenue.x"],
    }
    calculation["expression"] = 'concat("${x} ", ${revenue.x:total})'
    assert converted == {
        "model": "sandbox",
        "explore": "revenue",
        **tile,
        **renamed,
        "dynamic_fields": [calculation, unconverted],
    }


def test_converted_custom_measure_aggregates_what_looker_s_does(
    conversion: Conversion, warehouse: duckdb.DuckDBPyConnection
) -> None:
    (revenue,) = lkml.load(conversion.lookml["revenue.view.lkml"])["views"]
    (pro_arr,) = (m["sql"] for m in revenue["measures"] if m["name"] == "pro_arr")
    sql = f"SELECT revenue.account_id, {pro_arr} FROM metrics.public.revenue AS revenue GROUP BY 1"
    # Looker's SQL: its filters in a CASE, which keeps the accounts without Pro, and a sum of none
    # is 0.
    looker = """
        SELECT account_id,
          COALESCE(SUM(CASE WHEN revenue > 0 AND LOWER(tier) = 'pro' THEN revenue * 12 END), 0)
        FROM shop.analytics.revenue GROUP BY 1
    """
    rows = warehouse.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()
    assert sorted(rows) == sorted(warehouse.execute(looker).fetchall())


_CONVERTED = "DATETIME(created_date, 'America/Los_Angeles')"
_UTC = "CAST(created_date AS DATETIME)"
_DATE_CONVERTED = "DATE(DATETIME(TIMESTAMP(created_date_raw), 'America/Los_Angeles'))"
_DATE = "DATE(created_date_raw)"


# `accounts.created_date` from the analytics project, varied to `convert_tz: no`, and, which the
# project never has without `convert_tz: no`, to `datatype: date`. Where Looker converts, the
# group stays UTC, and only a time another field reads converts; never a `raw` one.
@pytest.mark.parametrize(
    ("options", "timezone", "looker_converts", "expr", "created_day"),
    [
        ("convert_tz: yes", "America/Los_Angeles", False, _CONVERTED, _DATE),
        ("", "America/Los_Angeles", False, _CONVERTED, _DATE),
        ("convert_tz: no", "America/Los_Angeles", False, _UTC, _DATE),
        ("datatype: date", "America/Los_Angeles", False, _UTC, _DATE),
        ("convert_tz: yes", None, False, _UTC, _DATE),
        ("convert_tz: yes", "America/Los_Angeles", True, _UTC, _DATE_CONVERTED),
        ("", "America/Los_Angeles", True, _UTC, _DATE_CONVERTED),
        ("convert_tz: no", "America/Los_Angeles", True, _UTC, _DATE),
        ("datatype: date", "America/Los_Angeles", True, _UTC, _DATE),
        ("convert_tz: yes", None, True, _UTC, _DATE),
    ],
)
def test_conversion_converts_a_time_dimension_group_to_the_timezone(
    tmp_path: Path,
    options: str,
    timezone: str | None,
    looker_converts: bool,
    expr: str,
    created_day: str,
) -> None:
    (tmp_path / "accounts.view.lkml").write_text(
        f"""
        view: accounts {{
          sql_table_name: shop.accounts ;;
          dimension_group: created_date {{
            type: time
            timeframes: [raw, date, week, month, fiscal_quarter, fiscal_year]
            {options}
            sql: ${{TABLE}}.created_date ;;
          }}
          dimension: created_day {{
            type: string
            sql: ${{created_date_date}} ;;
          }}
          dimension: created_at {{
            type: string
            sql: ${{created_date_raw}} ;;
          }}
        }}
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: accounts {}')
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        timezone=timezone,
        looker_converts=looker_converts,
    )
    calculations = _member(conversion.fragment["datasets"], "accounts")["calculations"]
    assert _member(calculations, "created_date_raw")["expr"] == expr
    assert _member(calculations, "created_day")["expr"] == created_day
    assert _member(calculations, "created_at")["expr"] == "created_date_raw"


def test_when_looker_converts_only_a_time_another_field_reads_converts(tmp_path: Path) -> None:
    # Looker converts the time fields a query reads, but not the SQL of other fields, which runs
    # in the semantic layer: there `created_date_date` is the date in Los Angeles.
    (tmp_path / "accounts.view.lkml").write_text(
        """
        view: accounts {
          sql_table_name: shop.accounts ;;
          dimension_group: created_date {
            type: time
            timeframes: [date, week, month]
            sql: ${TABLE}.created_date ;;
          }
          dimension_group: loaded {
            type: time
            convert_tz: no
            sql: ${TABLE}.loaded ;;
          }
          dimension: days_to_load {
            type: number
            sql: DATE_DIFF(${loaded_date}, ${created_date_date}, DAY) ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: accounts {}')
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        timezone="America/Los_Angeles",
        looker_converts=True,
    )
    accounts = _member(conversion.fragment["datasets"], "accounts")
    calculations = accounts["calculations"]
    assert _member(calculations, "created_date_raw")["expr"] == "CAST(created_date AS DATETIME)"
    assert _member(calculations, "days_to_load")["expr"] == (
        "DATE_DIFF(DATE(loaded_raw), "
        "DATE(DATETIME(TIMESTAMP(created_date_raw), 'America/Los_Angeles')), DAY)"
    )


@pytest.mark.parametrize(
    ("looker_converts", "closed", "closed_on"),
    [
        (False, "DATE(closed_at)", "closed"),
        (
            True,
            "CAST(closed_at AS DATETIME)",
            "DATE(DATETIME(TIMESTAMP(closed), 'America/Los_Angeles'))",
        ),
    ],
)
def test_when_looker_converts_a_date_it_takes_the_date_of_its_time(
    tmp_path: Path, looker_converts: bool, closed: str, closed_on: str
) -> None:
    # The date in the timezone of a UTC time, which a UTC date can't give.
    (tmp_path / "issues.view.lkml").write_text(
        """
        view: issues {
          sql_table_name: shop.issues ;;
          dimension: closed {
            type: date
            convert_tz: yes
            sql: ${TABLE}.closed_at ;;
          }
          dimension: closed_on {
            type: string
            sql: ${closed} ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: issues {}')
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        timezone="America/Los_Angeles",
        looker_converts=looker_converts,
    )
    calculations = _member(conversion.fragment["datasets"], "issues")["calculations"]
    assert _member(calculations, "closed")["expr"] == closed
    assert _member(calculations, "closed_on")["expr"] == closed_on


def test_sql_preamble_functions_inline_in_every_explore_reading_the_view(tmp_path: Path) -> None:
    # A view's fields convert once for every explore, so a call reads every explore's functions.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes }
          dimension: user_id {}
          dimension: amount_band { sql: band(${TABLE}.amount) ;; }
          dimension: amount_tier { sql: tier(${TABLE}.amount) ;; }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { primary_key: yes }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          sql_preamble:
            CREATE TEMP FUNCTION band(x INT64) AS (x + 1);
            CREATE TEMP FUNCTION tier(x INT64) AS (x * 2);
          ;;
        }
        explore: users {
          sql_preamble: CREATE TEMP FUNCTION tier(x INT64) AS (x * 3); ;;
          join: orders {
            relationship: one_to_many
            sql_on: ${orders.user_id} = ${users.id} ;;
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped == {
        "calls tier, which explores' sql_preambles define differently": ["orders.amount_tier"]
    }
    calculations = _member(conversion.fragment["datasets"], "orders")["calculations"]
    assert {c["name"]: c["expr"] for c in calculations} == {
        "amount_band": "(CAST(amount AS INT64) + 1)"
    }


def test_converted_lookml_drops_a_skipped_dimension_group_from_field_lists(
    tmp_path: Path,
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes }
          dimension_group: created {
            type: time
            timeframes: [date]
            sql: {% if x %}${TABLE}.created_at{% endif %} ;;
          }
          set: details { fields: [id, created] }
          measure: n { type: count drill_fields: [created, id] }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped == {"Liquid": ["orders.created"]}
    (orders,) = lkml.load(conversion.lookml["orders.view.lkml"])["views"]
    assert orders["sets"] == [{"fields": ["id"], "name": "details"}]
    assert orders["measures"][0]["drill_fields"] == ["id"]


def test_a_dimension_and_a_dimension_group_can_share_a_name(tmp_path: Path) -> None:
    # Looker names a dimension group's fields by its timeframes, e.g. `moment_date`, so `moment`
    # is the dimension's.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: contacts {
          sql_table_name: shop.contacts ;;
          dimension: id { primary_key: yes }
          dimension: account_id {}
          dimension: moment { type: string sql: ${TABLE}.moment ;; }
          dimension_group: moment {
            type: time
            timeframes: [date]
            convert_tz: no
            sql: COALESCE(${TABLE}.moment_at, ${accounts.created_at}) ;;
          }
          dimension: moment_label { sql: UPPER(${moment}) ;; }
          dimension: moment_day { sql: ${moment_date} ;; }
          measure: moments { type: count_distinct sql: ${moment} ;; }
        }
        view: accounts {
          sql_table_name: shop.accounts ;;
          dimension: id { primary_key: yes }
          dimension: created_at {}
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: contacts {
          join: accounts { sql_on: ${contacts.account_id} = ${accounts.id} ;; }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        dashboards=_custom_measures(tmp_path, "contacts.moments"),
    )
    calculations = _member(conversion.fragment["datasets"], "contacts")["calculations"]
    assert {c["name"]: c["expr"] for c in calculations} == {
        "moment_label": "UPPER(moment)",
        "moment_day": "DATE(moment_raw)",
        "moments_value": "moment",
        "moment_raw": "CAST(COALESCE(moment_at, accounts.created_at) AS DATETIME)",
        "moments": "COUNT(DISTINCT moment)",
    }
    (contacts,) = lkml.load(conversion.lookml["contacts.view.lkml"])["views"]
    assert {d["name"]: d["sql"] for d in contacts["dimensions"]}["moment"] == "contacts.moment"
    (group,) = contacts["dimension_groups"]
    assert group["sql"] == "contacts.moment_raw"
    # `${moment}` reads only the view's own column, so Looker aggregates the measure itself.
    (moments,) = contacts["measures"]
    assert (moments["type"], moments["sql"]) == ("count_distinct", "${moments_value}")
    assert conversion.skipped == {}


def test_conversion_carries_labels_descriptions_and_origins(tmp_path: Path) -> None:
    """Looker's labels and descriptions reach the MetricFlow objects, a field Looker hides is
    `meta.hidden`, and each dataset's `meta.lookml` names the view
    it came from."""
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          label: "Orders"
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: status {
            label: "Order Status"
            description: "Where the order is: placed, shipped or returned."
            group_label: "Fulfillment"
            sql: ${TABLE}.status ;;
          }
          dimension: is_big { type: yesno sql: ${TABLE}.amount > 100 ;; hidden: yes }
          measure: revenue {
            label: "Revenue"
            description: "Gross order amount, before refunds."
            type: sum
            sql: ${TABLE}.amount ;;
            tags: ["finance"]
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        'include: "*.view"\nexplore: orders { label: "Shop orders" description: "Orders and revenue." }'
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    orders = _member(conversion.fragment["datasets"], "orders")
    assert (orders["label"], orders["meta"]) == (
        "Orders",
        {"lookml": {"view": "orders"}},
    )
    status = _member(orders["source"]["columns"], "status")
    assert status == {
        "name": "status",
        "label": "Order Status",
        "description": "Where the order is: placed, shipped or returned.",
    }
    is_big = _member(orders["calculations"], "is_big")
    assert is_big["meta"] == {"hidden": True}
    revenue = _member(orders["calculations"], "revenue")
    assert (revenue["label"], revenue["description"]) == (
        "Revenue",
        "Gross order amount, before refunds.",
    )
    explore = lkml.load(conversion.lookml["shop.model.lkml"])["explores"][0]
    assert (explore["label"], explore["description"]) == ("Shop orders", "Orders and revenue.")


def test_inner_join_drops_unmatched_rows_through_its_sql_where(
    tmp_path: Path, shop: duckdb.DuckDBPyConnection
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes }
          dimension: user_id {}
          measure: amount { type: sum sql: ${TABLE}.amount ;; }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: key { primary_key: yes }
          dimension: id {}
          dimension: name {}
          dimension: active {}
          dimension: company_id {}
        }
        view: companies {
          sql_table_name: shop.companies ;;
          dimension: id { primary_key: yes }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: users {
            type: inner
            sql_on: ${users.id} = ${orders.user_id} and ${users.active} ;;
            relationship: many_to_one
          }
          join: companies {
            type: left_outer
            sql_on: ${users.company_id} = ${companies.id} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    explore = _member(lkml.load(conversion.lookml["shop.model.lkml"])["explores"], "orders")
    joins = {join["name"]: join for join in explore["joins"]}
    assert joins["users"]["sql_where"] == "${users.id} IS NOT NULL"
    assert "sql_where" not in joins["companies"]
    # Looker finds the join a view is reached through in its `sql_on`, which the converted joins
    # don't have, so it would leave out `users` and its `sql_where` when a query reads only
    # `companies`.
    assert joins["companies"]["required_joins"] == ["users"]

    # Order 3's user has no row in users, so the inner join drops it.
    shop.execute(
        "CREATE TABLE shop.users AS SELECT * FROM (VALUES ('k1', 'u1', 'Ann', TRUE, NULL))"
        " AS t(key, id, name, active, company_id)"
    )

    def rows(where: str) -> list[tuple[Any, ...]]:
        sql = f"""
            SELECT users.name AS "users.name", AGG(orders.amount_measure) AS "orders.amount"
            FROM metrics.public.orders AS orders {where}
            GROUP BY 1 ORDER BY 1
        """
        return shop.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    # As Looker writes the query with and without the join's `sql_where`.
    assert rows("") == [("Ann", 150), (None, 30)]
    assert rows("WHERE users.id IS NOT NULL") == [("Ann", 150)]


def test_converted_joins_require_the_joins_their_sql_on_reads(tmp_path: Path) -> None:
    # Without them, Looker would take `connections` to hang off `accounts`, not `timeline`.
    (tmp_path / "product.view.lkml").write_text(
        """
        view: accounts {
          sql_table_name: t.accounts ;;
          dimension: id { primary_key: yes }
        }
        view: timeline {
          sql_table_name: t.timeline ;;
          dimension: pk { primary_key: yes }
          dimension: account_id {}
          dimension: day {}
        }
        view: connections {
          sql_table_name: t.connections ;;
          dimension: pk { primary_key: yes }
          dimension: day {}
        }
        """
    )
    (tmp_path / "product.model.lkml").write_text(
        """
        include: "*.view"
        explore: accounts {
          join: timeline {
            sql_on: ${timeline.account_id} = ${accounts.id} ;;
            relationship: one_to_many
          }
          join: connections {
            sql_on: ${timeline.day} = ${connections.day} ;;
            relationship: one_to_many
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "product.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    explore = _member(lkml.load(conversion.lookml["product.model.lkml"])["explores"], "accounts")
    assert {join["name"]: join.get("required_joins") for join in explore["joins"]} == {
        "timeline": None,
        "connections": ["timeline"],
    }


@pytest.mark.parametrize(
    ("join", "sql_where"),
    [
        # A timeframe reads its dimension group's column.
        (
            "sql_on: ${orders.placed_date} = ${users.joined_date} ;;",
            "${users.joined_date} IS NOT NULL",
        ),
        # The join's own still applies.
        (
            "sql_on: ${orders.user_id} = ${users.id} ;; sql_where: ${users.active} ;;",
            "(${users.active}) AND ${users.id} IS NOT NULL",
        ),
        # Without a match, `code` reads 'none'.
        ("sql_on: ${orders.user_id} = ${users.code} ;;", None),
        # Matched on email, a user can have no id.
        (
            "sql_on: ${orders.user_id} = ${users.id} and ${users.active}"
            " or ${orders.email} = ${users.email} ;;",
            None,
        ),
    ],
)
def test_inner_join_s_sql_where_reads_a_field_that_is_null_without_a_match(
    tmp_path: Path, join: str, sql_where: str | None
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes }
          dimension: user_id {}
          dimension: email {}
          dimension_group: placed { type: time timeframes: [date] sql: ${TABLE}.placed_at ;; }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { primary_key: yes }
          dimension: code { sql: COALESCE(${TABLE}.code, 'none') ;; }
          dimension: email {}
          dimension: active {}
          dimension_group: joined { type: time timeframes: [date] sql: ${TABLE}.joined_at ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        f"""
        include: "*.view"
        explore: orders {{
          join: users {{ type: inner relationship: many_to_one {join} }}
        }}
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    explore = _member(lkml.load(conversion.lookml["shop.model.lkml"])["explores"], "orders")
    (users,) = explore["joins"]
    assert users.get("sql_where") == sql_where


def test_condition_placeholders_are_named_apart_from_fields_and_other_conditions(
    tmp_path: Path,
) -> None:
    # `items` has a field named like the placeholder for `orders.code`, and three joins compare
    # the same values: one to-one, and two to-many that share one key.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes }
          dimension: code {}
        }
        view: items {
          sql_table_name: shop.items ;;
          dimension: id { primary_key: yes }
          dimension: code {}
          dimension: orders__code {}
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items {
            sql_on: LOWER(${orders.code}) = LOWER(${items.code}) ;;
            relationship: many_to_one
          }
        }
        explore: more_orders {
          view_name: orders
          join: items {
            sql_on: LOWER(${orders.code}) = LOWER(${items.code}) ;;
            relationship: one_to_many
          }
        }
        explore: other_orders {
          view_name: orders
          join: other_items {
            from: items
            sql_on: LOWER(${orders.code}) = LOWER(${other_items.code}) ;;
            relationship: one_to_many
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    items = _member(conversion.fragment["datasets"], "items")
    assert items["unique_keys"] == [
        [{"on": "LOWER(:orders__code_2) = LOWER(code)"}],
        [{"on": "LOWER(:orders__code_3) = LOWER(code)"}, "id"],
    ]
    orders = _member(conversion.fragment["datasets"], "orders")
    assert [(r["name"], r["cardinality"], r["key"]) for r in orders["relationships"]] == [
        ("items", "many_to_one", [{"name": "orders__code_2", "expr": "code"}]),
        ("more_orders__items", "one_to_many", [{"name": "orders__code_3", "expr": "code"}]),
        ("other_items", "one_to_many", [{"name": "orders__code_3", "expr": "code"}]),
    ]
    compiler = _compiler(conversion, "duckdb")
    for relationship in ("items", "more_orders__items", "other_items"):
        assert compiler.compile(f"SELECT {relationship}.id FROM orders")


def test_keyless_view_looked_up_by_conditions_is_not_copied(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # A first key with a condition gives no grain to a joined measure, so no lookup counts wrong.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: accounts {
          sql_table_name: shop.accounts ;;
          dimension: id { primary_key: yes }
          dimension: created { type: date }
        }
        view: opportunities {
          sql_table_name: shop.opportunities ;;
          dimension: id { primary_key: yes }
          dimension: account_id {}
          dimension: closed { type: date }
        }
        view: history {
          sql_table_name: shop.history ;;
          dimension: account_id {}
          dimension: valid_from { type: date }
          dimension: valid_to { type: date }
          measure: count { type: count }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: accounts {
          join: history {
            sql_on: ${accounts.id} = ${history.account_id}
              AND ${accounts.created} >= ${history.valid_from}
              AND ${accounts.created} < ${history.valid_to} ;;
            relationship: many_to_one
          }
        }
        explore: opportunities {
          join: history {
            sql_on: ${opportunities.account_id} = ${history.account_id}
              AND ${opportunities.closed} >= ${history.valid_from}
              AND ${opportunities.closed} < ${history.valid_to} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    datasets = conversion.fragment["datasets"]
    assert _names(datasets) == ["accounts", "history", "opportunities"]
    assert len(_member(datasets, "history")["unique_keys"]) == 2
    assert "no primary key" not in caplog.text


def test_keyless_view_without_measures_is_not_copied(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # Nothing counts the view's rows, so its lookups needn't identify them.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders { sql_table_name: shop.orders ;; dimension: id { primary_key: yes } }
        view: item_keys {
          sql_table_name: shop.item_keys ;;
          dimension: id { primary_key: yes }
        }
        view: items {
          sql_table_name: shop.items ;;
          dimension: id {}
          dimension: order_id {}
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items { sql_on: ${orders.id} = ${items.order_id} ;; relationship: many_to_one }
        }
        explore: item_keys {
          join: items { sql_on: ${item_keys.id} = ${items.id} ;; relationship: many_to_one }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    datasets = conversion.fragment["datasets"]
    assert _names(datasets) == ["orders", "items", "item_keys"]
    assert _member(datasets, "items")["unique_keys"] == [["order_id"], ["id"]]
    assert "no primary key" not in caplog.text


def test_join_condition_on_a_parameterized_target_field_is_kept(tmp_path: Path) -> None:
    # `eligible` reads the joined view's own parameter, so the key reads the calculation.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders { sql_table_name: shop.orders ;; dimension: id { primary_key: yes } }
        view: items {
          sql_table_name: shop.items ;;
          parameter: cutoff { type: number }
          dimension: id { primary_key: yes }
          dimension: code { type: number }
          dimension: eligible { type: yesno sql: ${TABLE}.code > {% parameter cutoff %} ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items {
            sql_on: ${orders.id} = ${items.id} AND ${items.eligible} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    items = _member(conversion.fragment["datasets"], "items")
    assert items["unique_keys"] == [[{"on": ":orders__id = id AND eligible"}]]
    warehouse = duckdb.connect()
    warehouse.execute("CREATE SCHEMA shop")
    warehouse.execute("CREATE TABLE shop.orders AS SELECT * FROM (VALUES (1), (2)) AS t(id)")
    warehouse.execute(
        "CREATE TABLE shop.items AS SELECT * FROM (VALUES (1, 3), (2, 9)) AS t(id, code)"
    )
    sql = (
        _compiler(conversion, "duckdb")
        .compile("SELECT orders.id AS o, items.id AS i FROM orders(cutoff => 5) ORDER BY 1")
        .out_sql
    )
    assert warehouse.execute(sql).fetchall() == [(1, None), (2, 2)]


def test_keyless_view_looked_up_by_a_condition_then_by_a_field_copies_the_field_lookup(
    tmp_path: Path, shop: duckdb.DuckDBPyConnection, caplog: pytest.LogCaptureFixture
) -> None:
    shop.execute("CREATE VIEW shop.codes AS SELECT DISTINCT product_id AS code FROM shop.items")
    shop.execute("CREATE VIEW shop.item_keys AS SELECT id FROM shop.items")
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: codes { sql_table_name: shop.codes ;; dimension: code { primary_key: yes } }
        view: item_keys { sql_table_name: shop.item_keys ;; dimension: id { primary_key: yes } }
        view: items {
          sql_table_name: shop.items ;;
          dimension: id {}
          dimension: product_id {}
          measure: total_quantity { type: sum sql: ${TABLE}.quantity ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: codes {
          join: items {
            sql_on: LOWER(${codes.code}) = LOWER(${items.product_id}) ;;
            relationship: many_to_one
          }
        }
        explore: item_keys {
          join: items { sql_on: ${item_keys.id} = ${items.id} ;; relationship: many_to_one }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    datasets = conversion.fragment["datasets"]
    assert _member(datasets, "items__item_keys")["unique_keys"] == [["id"]]
    assert "items has no primary key" in caplog.text
    sql = (
        _compiler(conversion, "duckdb")
        .compile("SELECT AGG(items.total_quantity) FROM item_keys")
        .out_sql
    )
    assert shop.execute(sql).fetchall() == [(13,)]


def test_keyless_view_whose_measures_skip_is_not_copied(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders { sql_table_name: shop.orders ;; dimension: id { primary_key: yes } }
        view: products {
          sql_table_name: shop.products ;;
          dimension: code { primary_key: yes }
        }
        view: items {
          sql_table_name: shop.items ;;
          dimension: id {}
          dimension: code {}
          measure: ids { type: list list_field: id }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items { sql_on: ${orders.id} = ${items.id} ;; relationship: many_to_one }
        }
        explore: products {
          join: items { sql_on: ${products.code} = ${items.code} ;; relationship: many_to_one }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert "items.ids" in next(iter(conversion.skipped.values()))
    datasets = conversion.fragment["datasets"]
    assert _names(datasets) == ["orders", "items", "products"]
    assert _member(datasets, "items")["unique_keys"] == [["id"], ["code"]]
    assert "no primary key" not in caplog.text


def test_join_on_a_parameter_is_skipped(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    # A relationship binds the parent's values, so it can't compare the target to a parameter.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders { sql_table_name: shop.orders ;; dimension: id { primary_key: yes } }
        view: items {
          sql_table_name: shop.items ;;
          parameter: cutoff { type: number }
          dimension: id { primary_key: yes }
          dimension: code { type: number }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items {
            sql_on: ${orders.id} = ${items.id} AND ${items.code} = {% parameter cutoff %} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    assert conversion.skipped == {"join on a Liquid parameter": ["items"]}
    assert "relationships" not in _member(conversion.fragment["datasets"], "orders")
    assert "Skipped the join to items" in caplog.text


def test_join_condition_on_a_parameterized_timeframe_keeps_its_timeframe(tmp_path: Path) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders { sql_table_name: shop.orders ;; dimension: id { primary_key: yes } }
        view: items {
          sql_table_name: shop.items ;;
          parameter: cutoff { type: number }
          dimension: id { primary_key: yes }
          dimension_group: seen {
            type: time
            timeframes: [raw, date]
            sql: CASE WHEN {% parameter cutoff %} > 0 THEN ${TABLE}.seen_at END ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items {
            sql_on: ${orders.id} = ${items.id} AND ${items.seen_date} = DATE('2020-01-01') ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )
    warehouse = duckdb.connect()
    warehouse.execute("CREATE SCHEMA shop")
    warehouse.execute("CREATE TABLE shop.orders AS SELECT * FROM (VALUES (1), (2)) AS t(id)")
    warehouse.execute(
        "CREATE TABLE shop.items AS SELECT * FROM (VALUES"
        " (1, TIMESTAMP '2020-01-02 10:00:00'), (2, TIMESTAMP '2020-01-01 15:00:00'))"
        " AS t(id, seen_at)"
    )
    sql = (
        _compiler(conversion, "duckdb")
        .compile("SELECT orders.id AS o, items.id AS i FROM orders(cutoff => 5) ORDER BY 1")
        .out_sql
    )
    assert warehouse.execute(sql).fetchall() == [(1, None), (2, 2)]


def test_join_on_a_parameterized_raw_timeframe_uses_utc_calculation(tmp_path: Path) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension_group: created {
            type: time
            timeframes: [time, raw]
            sql: ${TABLE}.created_at ;;
          }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: event_id { primary_key: yes sql: ${TABLE}.event_id ;; }
          dimension: id { sql: ${TABLE}.id ;; }
          dimension: event_stamp { sql: ${TABLE}.created_at ;; }
          dimension: reserved { sql: ${TABLE}.__metricflow_utc_created_raw ;; }
          dimension: created_alias { sql: ${created_raw} ;; }
          dimension: join_key { sql: ${created_raw} ;; }
          parameter: cutoff { type: number }
          dimension_group: created {
            type: time
            timeframes: [time, raw]
            sql: CASE WHEN {% parameter cutoff %} > 0 THEN ${TABLE}.created_at END ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: users {
            sql_on: ${orders.id} = ${users.id}
              AND ${orders.created_time} = ${users.created_time}
              AND ${orders.created_raw} = ${users.created_raw}
              AND ${orders.created_raw} = ${users.created_alias}
              AND ${orders.created_raw} = ${users.join_key} ;;
            relationship: many_to_one
          }
        }
        explore: orders_copy {
          view_name: orders
          join: users {
            sql_on: ${orders.id} = ${users.id}
              AND ${orders.created_time} = ${users.created_time}
              AND ${orders.created_raw} = ${users.created_raw}
              AND ${orders.created_raw} = ${users.created_alias}
              AND ${orders.created_raw} = ${users.join_key} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        timezone="America/Los_Angeles",
    )
    warehouse = duckdb.connect()
    warehouse.execute("SET TimeZone = 'UTC'")
    warehouse.execute("CREATE SCHEMA shop")
    warehouse.execute(
        "CREATE TABLE shop.orders AS SELECT * FROM (VALUES"
        " (1, TIMESTAMP '2026-11-01 09:30:00')) AS t(id, created_at)"
    )
    warehouse.execute(
        "CREATE TABLE shop.users AS SELECT * FROM (VALUES"
        " (101, 1, TIMESTAMP '2026-11-01 08:30:00', 0),"
        " (102, 1, TIMESTAMP '2026-11-01 09:30:00', 0))"
        " AS t(event_id, id, created_at, __metricflow_utc_created_raw)"
    )
    sql = (
        _compiler(conversion, "duckdb")
        .compile(
            "SELECT orders.id AS o, users.event_id AS event, users.event_stamp AS stamp "
            "FROM orders(cutoff => 5) ORDER BY 1"
        )
        .out_sql
    )
    assert warehouse.execute(sql).fetchall() == [(1, 102, datetime(2026, 11, 1, 9, 30))]
    assert "AT TIME ZONE 'America/Los_Angeles'" in sql

    users = _member(conversion.fragment["datasets"], "users")
    calculations = {item["name"]: item["expr"] for item in users["calculations"]}
    assert calculations["created_raw"] == (
        "DATETIME(CASE WHEN :cutoff > 0 THEN created_at END, 'America/Los_Angeles')"
    )
    private = {
        name: expression
        for name, expression in calculations.items()
        if name.startswith("__metricflow_utc_created_raw")
    }
    assert private == {
        "__metricflow_utc_created_raw_2": "CAST(CASE WHEN :cutoff > 0 THEN created_at END AS DATETIME)"
    }
    assert calculations["__metricflow_utc_created_alias"] == (
        "CAST(CASE WHEN :cutoff > 0 THEN created_at END AS DATETIME)"
    )
    assert calculations["__metricflow_utc_join_key"] == (
        "CAST(CASE WHEN :cutoff > 0 THEN created_at END AS DATETIME)"
    )

    looker_converts = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        timezone="America/Los_Angeles",
        looker_converts=True,
    )
    converted_users = _member(looker_converts.fragment["datasets"], "users")
    converted_calculations = {
        item["name"]: item["expr"] for item in converted_users["calculations"]
    }
    assert not any(name.startswith("__metricflow_utc_") for name in converted_calculations)
    assert converted_calculations["created_raw"] == (
        "CAST(CASE WHEN :cutoff > 0 THEN created_at END AS DATETIME)"
    )


def test_join_condition_on_time_timeframe_keeps_timestamp_and_raw(tmp_path: Path) -> None:
    view_path = tmp_path / "shop.view.lkml"
    view_path.write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension_group: created {
            type: time
            timeframes: [time, raw]
            datatype: timestamp
            convert_tz: no
            sql: ${TABLE}.created_at ;;
          }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension_group: created {
            type: time
            timeframes: [time, raw]
            datatype: timestamp
            convert_tz: no
            sql: ${TABLE}.created_at ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: users {
            sql_on: ${orders.id} = ${users.id}
              AND ${orders.created_time} <= ${users.created_time}
              AND ${orders.created_raw} <= ${users.created_raw} ;;
            relationship: many_to_one
          }
        }
        """
    )

    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )

    assert conversion.skipped == {}
    users = _member(conversion.fragment["datasets"], "users")
    (range_key,) = [
        key for key in users["unique_keys"] if any(isinstance(part, dict) for part in key)
    ]
    (condition,) = [part["on"] for part in range_key if isinstance(part, dict)]
    assert ":orders__created_time <= " in condition
    assert " AND :orders__created_raw <= " in condition
    assert condition.count("<=") == 2

    # A distinct `time` template lets Looker convert it without converting `raw`.
    view_path.write_text(view_path.read_text().replace("convert_tz: no", "convert_tz: yes"))
    converted = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        timezone="America/Los_Angeles",
        looker_converts=True,
        dialect="snowflake",
    )
    users = _member(converted.fragment["datasets"], "users")
    (range_key,) = [
        key for key in users["unique_keys"] if any(isinstance(part, dict) for part in key)
    ]
    (condition,) = [part["on"] for part in range_key if isinstance(part, dict)]
    assert converted.skipped == {}
    assert condition.count("CONVERT_TIMEZONE") == 1
    assert ":orders__created_time <= CONVERT_TIMEZONE" in condition
    assert "AND :orders__created_raw <= CAST(created_at AS TIMESTAMP)" in condition


def test_join_condition_keeps_raw_dimension_group_timestamps_in_utc_when_looker_does_not_convert(
    tmp_path: Path,
) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: noted_raw { type: time sql: ${TABLE}.noted_at ;; }
          dimension_group: created {
            type: time
            timeframes: [time, raw]
            sql: ${TABLE}.created_at ;;
          }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: noted_raw { type: time sql: ${TABLE}.noted_at ;; }
          dimension_group: created {
            type: time
            timeframes: [time, raw]
            sql: ${TABLE}.created_at ;;
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: users {
            sql_on: ${orders.id} = ${users.id}
              AND ${orders.created_time} = ${users.created_time}
              AND ${orders.created_raw} = ${users.created_raw}
              AND ${orders.noted_raw} = ${users.noted_raw} ;;
            relationship: many_to_one
          }
        }
        """
    )

    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        timezone="America/Los_Angeles",
        looker_converts=False,
        dialect="snowflake",
    )

    assert conversion.skipped == {}
    orders = _member(conversion.fragment["datasets"], "orders")
    users = _member(conversion.fragment["datasets"], "users")
    assert _member(orders["calculations"], "created_raw")["expr"] == (
        "CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', created_at)"
    )
    (relationship,) = orders["relationships"]
    key_by_name = {entry["name"]: entry["expr"] for entry in relationship["key"]}
    assert key_by_name["orders__created_time"] == (
        "CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', created_at)"
    )
    assert key_by_name["orders__created_raw"] == "CAST(created_at AS TIMESTAMP)"
    assert key_by_name["orders__noted_raw"] == (
        "CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', noted_at)"
    )
    (unique_key,) = users["unique_keys"]
    (condition,) = [part["on"] for part in unique_key if isinstance(part, dict)]
    assert ":orders__created_time = CONVERT_TIMEZONE('UTC', 'America/Los_Angeles'" in condition
    assert ":orders__created_raw = CAST(created_at AS TIMESTAMP)" in condition
    assert (
        ":orders__noted_raw = CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', noted_at)" in condition
    )

    warehouse = duckdb.connect()
    raw_instants = warehouse.execute(
        f"SELECT {key_by_name['orders__created_raw']} FROM (VALUES "
        "(TIMESTAMP '2026-11-01 08:30:00'), (TIMESTAMP '2026-11-01 09:30:00')) "
        "AS timestamps(created_at)"
    ).fetchall()
    warehouse.close()
    assert raw_instants == [(datetime(2026, 11, 1, 8, 30),), (datetime(2026, 11, 1, 9, 30),)]
    assert raw_instants[0] != raw_instants[1]


def test_a_measure_filtering_on_a_to_one_view_folds_the_filter_into_its_value(
    tmp_path: Path,
) -> None:
    # `campaigns` lets queries read `pipeline` without joining `opportunities` beneath
    # `touchpoints`, so Looker can't apply the filter there; each touchpoint has one opportunity,
    # so its value reads the opportunity's date through the relationship instead, as the metric
    # does, and custom measures on it aggregate that value.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: touchpoints {
          sql_table_name: shop.touchpoints ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: campaign { sql: ${TABLE}.campaign ;; }
          dimension: opportunity_id { sql: ${TABLE}.opportunity_id ;; }
          dimension: amount { type: number sql: ${TABLE}.amount ;; }
          dimension: is_stage1 { type: yesno sql: ${TABLE}.is_stage1 ;; }
          measure: pipeline {
            type: sum
            sql: ${amount} ;;
            filters: [opportunities.stage_1_date: "-NULL", is_stage1: "yes"]
            drill_fields: [id]
          }
          # A count has no value to fold the filter into, and `staged_value` is the view's own.
          measure: staged { type: count filters: [opportunities.stage_1_date: "-NULL"] }
          dimension: staged_amount_value { type: number sql: ${amount} ;; }
          measure: staged_amount {
            type: sum sql: ${amount} ;; filters: [opportunities.stage_1_date: "-NULL"]
          }
          # A folded `paid_value` would be renamed after the column it reads, onto this.
          dimension: paid_value_dimension { type: number sql: 17 ;; }
          measure: paid {
            type: sum sql: ${TABLE}.paid_value ;; filters: [opportunities.stage_1_date: "-NULL"]
          }
        }
        view: opportunities {
          sql_table_name: shop.opportunities ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension_group: stage_1 { type: time timeframes: [date] sql: ${TABLE}.stage_1_at ;; }
        }
        view: campaigns {
          sql_table_name: shop.campaigns ;;
          dimension: name { primary_key: yes sql: ${TABLE}.name ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: touchpoints {
          join: opportunities {
            sql_on: ${touchpoints.opportunity_id} = ${opportunities.id} ;;
            relationship: many_to_one
          }
        }
        explore: campaigns {
          join: touchpoints {
            sql_on: ${campaigns.name} = ${touchpoints.campaign} ;;
            relationship: one_to_many
            fields: [touchpoints.campaign, touchpoints.pipeline]
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        dashboards=_custom_measures(
            tmp_path,
            "touchpoints.pipeline",
            "touchpoints.staged",
            "touchpoints.staged_amount",
            "touchpoints.paid",
        ),
    )

    (touchpoints,) = lkml.load(conversion.lookml["touchpoints.view.lkml"])["views"]
    pipeline = _member(touchpoints["measures"], "pipeline")
    assert (pipeline["type"], pipeline["sql"]) == ("sum", "${pipeline_value}")
    assert pipeline["filters__all"] == [[{"touchpoints.is_stage1": "yes"}]]
    # Looker drills with the measure's own filters, and the link adds the folded one.
    assert "f[opportunities.stage_1_date]=-NULL" in pipeline["html"]
    assert "f[touchpoints.is_stage1]" not in pipeline["html"]
    assert _member(touchpoints["measures"], "staged")["sql"] == "AGG(touchpoints.staged)"
    staged_amount = _member(touchpoints["measures"], "staged_amount")
    assert staged_amount["sql"] == "AGG(touchpoints.staged_amount)"
    # `campaigns` doesn't let queries read `paid`, so Looker can filter it through its join.
    paid = _member(touchpoints["measures"], "paid")
    assert (paid["sql"], paid["filters__all"]) == (
        "${paid_value}",
        [[{"opportunities.stage_1_date": "-NULL"}]],
    )
    calculations = {
        calculation["name"]: calculation["expr"]
        for calculation in _member(conversion.fragment["datasets"], "touchpoints")["calculations"]
    }
    assert calculations["paid_value_dimension"] == "17"
    assert calculations["pipeline_value"] == (
        "CASE WHEN NOT DATE(opportunities.stage_1_raw) IS NULL THEN amount ELSE NULL END"
    )

    shop = duckdb.connect()
    shop.execute("CREATE SCHEMA shop")
    shop.execute(
        "CREATE TABLE shop.touchpoints AS SELECT * FROM (VALUES"
        " (1, 'c1', 'o1', 10, true), (2, 'c1', 'o2', 20, true), (3, 'c2', 'o1', 40, false),"
        " (4, 'c2', 'o1', 80, true)) AS t(id, campaign, opportunity_id, amount, is_stage1)"
    )
    shop.execute(
        "CREATE TABLE shop.opportunities AS SELECT * FROM (VALUES"
        " ('o1', TIMESTAMP '2025-01-01'), ('o2', NULL)) AS t(id, stage_1_at)"
    )
    shop.execute("CREATE TABLE shop.campaigns AS SELECT * FROM (VALUES ('c1'), ('c2')) AS t(name)")

    def rows(sql: str) -> list[tuple[Any, ...]]:
        return shop.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    metric = (
        "SELECT touchpoints.campaign, AGG(touchpoints.pipeline) FROM metrics.public.touchpoints"
    )
    assert rows(f"{metric} AS touchpoints GROUP BY 1 ORDER BY 1") == [("c1", 10), ("c2", 80)]
    # What Looker sends for the measure, and for a custom sum on it filtered on the campaign.
    looker = (
        "SELECT COALESCE(SUM(CASE WHEN touchpoints.is_stage1 {} THEN touchpoints.pipeline_value"
        " END), 0) FROM metrics.public.touchpoints AS touchpoints"
    )
    assert rows(looker.format("")) == [(90,)]
    assert rows(looker.format("AND touchpoints.campaign = 'c2'")) == [(80,)]


def test_a_distinct_measure_keyed_on_the_primary_key_keeps_its_type(tmp_path: Path) -> None:
    # The converted view has the primary key, so Looker dedupes the measure's value on it, and a
    # custom measure on it aggregates that value rather than the metric.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: activities {
          sql_table_name: shop.activities ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: type { sql: ${TABLE}.type ;; }
          dimension: duration { type: number sql: ${TABLE}.duration ;; }
          measure: average_call_duration {
            type: average_distinct
            sql_distinct_key: ${id} ;;
            sql: ${duration} ;;
            filters: { field: type value: "Call" }
          }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: activities {}')
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        dashboards=_custom_measures(tmp_path, "activities.average_call_duration"),
    )

    (activities,) = lkml.load(conversion.lookml["activities.view.lkml"])["views"]
    measure = _member(activities["measures"], "average_call_duration")
    assert (measure["type"], measure["sql"]) == (
        "average_distinct",
        "${average_call_duration_value}",
    )
    assert measure["sql_distinct_key"] == "${id}"
    assert measure["filters__all"] == [{"field": "type", "value": "Call"}]

    shop = duckdb.connect()
    shop.execute("CREATE SCHEMA shop")
    shop.execute(
        "CREATE TABLE shop.activities AS SELECT * FROM (VALUES"
        " (1, 'Call', 10), (2, 'Call', 30), (3, 'Email', 99)) AS t(id, type, duration)"
    )

    def rows(sql: str) -> list[tuple[Any, ...]]:
        return shop.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    table = "FROM metrics.public.activities AS activities"
    assert rows(f"SELECT AGG(activities.average_call_duration) {table}") == [(20,)]
    looker = "SELECT AVG(CASE WHEN activities.type = 'Call' THEN activities.{} END) {}"
    assert rows(looker.format("average_call_duration_value", table)) == [(20,)]
    # A custom count distinct on the measure, which nested an aggregate on its metric.
    looker = "SELECT COUNT(DISTINCT CASE WHEN activities.type = 'Call' THEN activities.{} END) {}"
    assert rows(looker.format("average_call_duration_value", table)) == [(2,)]


def test_a_measure_filtering_through_a_to_many_join_keeps_the_filter_for_looker(
    tmp_path: Path,
) -> None:
    # A connection has many tables, so its value can't read one; every explore that lets
    # queries read `paid_connections` joins `tables` beneath `connections`, so Looker filters it
    # through that join, counting each connection once. `unpaid_connections` is readable where
    # `tables` isn't joined, so it stays a number over its metric.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: connections {
          sql_table_name: shop.connections ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: account_id { sql: ${TABLE}.account_id ;; }
          dimension: service { sql: ${TABLE}.service ;; }
          measure: paid_connections {
            type: count_distinct
            sql: ${id} ;;
            filters: [tables.paid_rows: ">0"]
          }
          measure: unpaid_connections {
            type: count_distinct
            sql: ${id} ;;
            filters: [tables.paid_rows: "0"]
          }
        }
        view: tables {
          sql_table_name: shop.tables ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: connection_id { sql: ${TABLE}.connection_id ;; }
          dimension: paid_rows { type: number sql: ${TABLE}.paid_rows ;; }
          dimension: format { sql: ${TABLE}.format ;; }
        }
        view: accounts {
          sql_table_name: shop.accounts ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: connections {
          join: tables {
            sql_on: ${connections.id} = ${tables.connection_id} ;;
            relationship: one_to_many
            fields: [tables.id]
          }
        }
        explore: accounts {
          join: connections {
            sql_on: ${accounts.id} = ${connections.account_id} ;;
            relationship: one_to_many
            fields: [connections.service, connections.unpaid_connections]
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        dashboards=_custom_measures(
            tmp_path, "connections.paid_connections", "connections.unpaid_connections"
        ),
    )

    (connections,) = lkml.load(conversion.lookml["connections.view.lkml"])["views"]
    paid = _member(connections["measures"], "paid_connections")
    assert (paid["type"], paid["sql"]) == ("count_distinct", "${paid_connections_value}")
    assert paid["filters__all"] == [[{"tables.paid_rows": ">0"}]]
    unpaid = _member(connections["measures"], "unpaid_connections")
    assert unpaid["sql"] == "AGG(connections.unpaid_connections)"
    value = _member(
        _member(conversion.fragment["datasets"], "connections")["calculations"],
        "paid_connections_value",
    )
    assert value["expr"] == "id"

    shop = duckdb.connect()
    shop.execute("CREATE SCHEMA shop")
    shop.execute(
        "CREATE TABLE shop.connections AS SELECT * FROM (VALUES"
        " (1, 'a1', 's3'), (2, 'a1', 's3'), (3, 'a1', 'adls')) AS t(id, account_id, service)"
    )
    shop.execute(
        "CREATE TABLE shop.tables AS SELECT * FROM (VALUES"
        " (1, 1, 5, 'x'), (2, 1, 7, 'x'), (3, 2, 0, 'x'), (4, 3, 2, 'x'))"
        " AS t(id, connection_id, paid_rows, format)"
    )
    shop.execute("CREATE TABLE shop.accounts AS SELECT * FROM (VALUES ('a1')) AS t(id)")

    def rows(sql: str) -> list[tuple[Any, ...]]:
        return shop.execute(_compiler(conversion, "duckdb").compile(sql).out_sql).fetchall()

    table = "FROM metrics.public.connections AS connections GROUP BY 1 ORDER BY 1"
    metric = f"SELECT connections.service, AGG(connections.paid_connections) {table}"
    assert rows(metric) == [("adls", 1), ("s3", 1)]
    # What Looker sends for the measure: connection 1's two paid tables count it once.
    looker = (
        "SELECT connections.service, COUNT(DISTINCT CASE WHEN connections.tables.paid_rows > 0"
        f" THEN connections.paid_connections_value END) {table}"
    )
    assert rows(looker) == [("adls", 1), ("s3", 1)]


def test_a_measure_keeps_its_metric_where_its_value_can_t_carry_it(tmp_path: Path) -> None:
    # `dated` is the view's own dimension reading the SQL as a date, so counting it differs from
    # the metric; a distinct key on `${TABLE}.id` reads the table, which the converted view
    # doesn't have. `ranged` is skipped, so its value doesn't read `customers`, which the
    # explores reach through different relationships. `keyed`'s Liquid key skips it, and the
    # restricted join to `items` doesn't read it.
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: customer_id { sql: ${TABLE}.customer_id ;; }
          dimension: buyer_id { sql: ${TABLE}.buyer_id ;; }
          dimension: status { sql: ${TABLE}.status ;; }
          dimension_group: created { type: time timeframes: [date] sql: ${TABLE}.created_at ;; }
          dimension: dated_value { type: date sql: ${TABLE}.created_at ;; }
          measure: dated {
            type: count_distinct sql: ${TABLE}.created_at ;; filters: [items.sku: "a"]
          }
          dimension: table_total_value { type: number sql: ${TABLE}.amount ;; }
          measure: table_total {
            type: sum_distinct sql_distinct_key: ${TABLE}.id ;; sql: ${TABLE}.amount ;;
          }
          # A `grand_value` would be renamed after the column, onto this.
          dimension: grand_amount { type: number sql: ${TABLE}.grand_value ;; }
          dimension: grand_value_dimension { type: number sql: 17 ;; }
          measure: grand { type: sum_distinct sql: ${TABLE}.amount ;; }
          # A `net_value` would normalize onto this.
          dimension: Net_value { type: number sql: 18 ;; }
          measure: net { type: sum_distinct sql: ${TABLE}.amount ;; }
          measure: ranged {
            type: sum
            sql: ${TABLE}.amount ;;
            filters: [customers.status: "ok", created_date: "3 months ago"]
          }
          measure: keyed {
            type: sum_distinct
            sql_distinct_key: {% if status._in_query %}${id}{% endif %} ;;
            sql: ${TABLE}.amount ;;
            filters: [items.sku: "a"]
          }
        }
        view: items {
          sql_table_name: shop.items ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: order_id { sql: ${TABLE}.order_id ;; }
          dimension: sku { sql: ${TABLE}.sku ;; }
        }
        view: customers {
          sql_table_name: shop.customers ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: status { sql: ${TABLE}.status ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: items {
            sql_on: ${orders.id} = ${items.order_id} ;;
            relationship: one_to_many
            fields: [items.id]
          }
          join: customers {
            sql_on: ${orders.customer_id} = ${customers.id} ;;
            relationship: many_to_one
          }
        }
        explore: purchases {
          view_name: orders
          join: items {
            sql_on: ${orders.id} = ${items.order_id} ;;
            relationship: one_to_many
            fields: [items.id]
          }
          join: customers {
            sql_on: ${orders.buyer_id} = ${customers.id} ;;
            relationship: many_to_one
          }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )

    (orders,) = lkml.load(conversion.lookml["orders.view.lkml"])["views"]
    measures = {measure["name"]: measure for measure in orders["measures"]}
    assert measures["dated"]["sql"] == "AGG(orders.dated)"
    assert measures["table_total"]["sql"] == "AGG(orders.table_total)"
    assert measures["grand"]["sql"] == "AGG(orders.grand)"
    assert measures["net"]["sql"] == "AGG(orders.net)"
    assert {"ranged", "keyed"}.isdisjoint(measures)
    calculations = {
        calculation["name"]: calculation["expr"]
        for calculation in _member(conversion.fragment["datasets"], "orders")["calculations"]
    }
    assert "ranged_value" not in calculations
    assert calculations["grand_value_dimension"] == "17"
    assert calculations["net_value"] == "18"


def test_dbt_yaml_declares_the_same_datasets(conversion: Conversion) -> None:
    files = dbt_yaml(conversion.fragment, groups=conversion.groups)

    assert sorted(files) == [
        "account_facts.yml",
        "accounts.yml",
        "region_history.yml",
        "revenue.yml",
    ]
    assert all(text.startswith("# Generated from the LookML by ") for text in files.values())
    # dbt reads schema files as YAML 1.1, as PyYAML does.
    documents = [yaml.safe_load(text) for text in files.values()]
    assert {document["version"] for document in documents} == {2}
    datasets = [d for document in documents for d in document["knowledge"]["datasets"]]
    # Empty lists are left out, as metricflow-sql loads them as empty.
    assert all(value != [] for dataset in datasets for value in dataset.values())
    # The derived table's SQL is a block, and keeps the parameters dbt doesn't render.
    assert "sql: |" in files["revenue.yml"]
    assert "{{ since }}" in _member(datasets, "revenue")["source"]["sql"]

    # The same data, but for the empty lists and the calculations' order, which groups change.
    def by_name(dataset: dict[str, Any]) -> dict[str, Any]:
        calculations = sorted(dataset.get("calculations", []), key=lambda c: c["name"])
        return {k: v for k, v in {**dataset, "calculations": calculations}.items() if v != []}

    assert [by_name(d) for d in datasets] == [
        by_name(d)
        for name in files
        for d in conversion.fragment["datasets"]
        if f"{d['meta']['lookml']['view']}.yml" == name
    ]


def test_dbt_yaml_lays_out_sections_and_groups(tmp_path: Path) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
          dimension: user_id { hidden: yes sql: ${TABLE}.user_id ;; }
          dimension: is_large { type: yesno sql: ${TABLE}.amount > 100 ;; }
          dimension: status_upper { group_label: "Status" sql: UPPER(${TABLE}.status) ;; }
          dimension: region_upper { group_label: "Region" sql: UPPER(${TABLE}.region) ;; }
          dimension: status_lower { group_label: "Status\u0007 " sql: LOWER(${TABLE}.status) ;; }
          measure: total_amount {
            group_label: "Status" label: "Total Amount" type: sum sql: ${TABLE}.amount ;;
          }
        }
        view: users {
          sql_table_name: shop.users ;;
          dimension: id { primary_key: yes sql: ${TABLE}.id ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text(
        """
        include: "*.view"
        explore: orders {
          join: users { sql_on: ${orders.user_id} = ${users.id} ;; relationship: many_to_one }
        }
        """
    )
    conversion = convert(
        tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
    )

    files = dbt_yaml(conversion.fragment, groups=conversion.groups)

    header = f"# Generated from the LookML by metricflow-sql {__version__}. Edit the LookML, not this file.\n"
    assert files["orders.yml"] == header + _ORDERS_YAML


# The measure's hidden value is an aggregate too, and the measure's own group_label is ignored.
# A group_label's unprintable characters and extra spaces are left out of its comment.
_ORDERS_YAML = """\
version: 2
knowledge:
  datasets:
    - name: orders
      meta:
        lookml:
          view: orders

      # ── Keys ──────────────────────────────────
      primary_key:
        - id

      # ── Relationships ─────────────────────────
      relationships:
        - name: users
          target: users
          key:
            - name: id
              expr: user_id
          cardinality: many_to_one

      # ── Source columns ────────────────────────
      source:
        location: shop.orders
        columns:
          - name: id
          - name: user_id
            meta:
              hidden: true
          - name: amount
          - name: status
          - name: region

      # ── Calculations ──────────────────────────
      calculations:
        - name: is_large
          expr: amount > 100

        # Status
        - name: status_upper
          expr: UPPER(status)
        - name: status_lower
          expr: LOWER(status)

        # Region
        - name: region_upper
          expr: UPPER(region)

        # Aggregates
        - name: total_amount_value
          expr: amount
          meta:
            hidden: true
        - name: total_amount
          expr: COALESCE(SUM(amount), 0)
          label: Total Amount
"""


def test_dbt_yaml_keeps_strings_and_keys_as_written() -> None:
    # A block keeping its trailing blank lines would keep the blank line after its section too.
    dataset = {
        "name": "items",
        "source": {"type": "sql", "sql": "SELECT 1\n\n"},
        "unique_keys": [["order_id", "line"], [{"on": ":order_id = order_id"}, "line"]],
        "calculations": [{"name": "c", "expr": "1"}],
    }

    text = dbt_yaml({"dialect": "bigquery", "datasets": [dataset]})["items.yml"]

    assert "      unique_keys:\n        - [order_id, line]\n        - - 'on':" in text
    assert yaml.safe_load(text)["knowledge"]["datasets"] == [dataset]


def test_dbt_yaml_reads_the_manifest_s_relations_and_keeps_jinja_from_dbt() -> None:
    fragment = {
        "dialect": "bigquery",
        "datasets": [
            {
                "name": "accounts",
                "meta": {"lookml": {"view": "accounts"}},
                "source": {"location": "`shop`.analytics.accounts", "columns": [{"name": "id"}]},
                "primary_key": ["id"],
                "unique_keys": [],
                "calculations": [{"name": "is_paid", "expr": "id > 0", "label": "yes"}],
            },
            {
                "name": "payments",
                "meta": {"lookml": {"view": "payments"}},
                "source": {"location": "shop.raw.payments"},
                "description": "Paid, as {{ status }} says",
            },
            {
                "name": "plans",
                "meta": {"lookml": {"view": "plans"}},
                "source": {"location": "shop.analytics.plans"},
            },
        ],
    }
    manifest = {
        "nodes": {
            "model.shop.accounts": {
                "resource_type": "model",
                "name": "accounts",
                "relation_name": '"shop"."analytics"."accounts"',
            },
            "test.shop.unique_id": {"resource_type": "test", "name": "unique_id"},
        },
        "sources": {
            "source.shop.raw.payments": {
                "source_name": "raw",
                "name": "payments",
                "relation_name": '"shop"."raw"."payments"',
            }
        },
    }

    files = dbt_yaml(fragment, manifest)

    (accounts,) = yaml.safe_load(files["accounts.yml"])["knowledge"]["datasets"]
    assert accounts["source"]["location"] == "{{ ref('accounts') }}"
    assert "unique_keys" not in accounts
    # A YAML 1.1 boolean stays a string.
    assert accounts["calculations"][0]["label"] == "yes"
    (payments,) = yaml.safe_load(files["payments.yml"])["knowledge"]["datasets"]
    assert payments["source"]["location"] == "{{ source('raw', 'payments') }}"
    assert payments["description"] == "{% raw %}Paid, as {{ status }} says{% endraw %}"
    # A table no dbt node builds keeps its name.
    (plans,) = yaml.safe_load(files["plans.yml"])["knowledge"]["datasets"]
    assert plans["source"]["location"] == "shop.analytics.plans"


def _locations(files: dict[str, str]) -> dict[str, str]:
    return {
        dataset["name"]: dataset["source"]["location"]
        for text in files.values()
        for dataset in yaml.safe_load(text)["knowledge"]["datasets"]
    }


def test_dbt_yaml_pins_versioned_and_package_refs() -> None:
    fragment = {
        "dialect": "bigquery",
        "datasets": [
            {"name": name, "source": {"location": f"shop.{schema}.{table}"}}
            for name, schema, table in [
                ("old", "analytics", "orders_v1"),
                ("new", "analytics", "orders_v2"),
                ("plan", "analytics", "plans"),
                ("dependency", "vendor", "orders_v1"),
            ]
        ],
    }
    manifest = {
        "metadata": {"project_name": "shop"},
        "nodes": {
            f"model.{package}.{name}.v{version}": {
                "resource_type": "model",
                "package_name": package,
                "name": name,
                "version": version,
                "latest_version": latest,
                "relation_name": f"`shop`.`{schema}`.`{table}`",
            }
            for package, name, version, latest, schema, table in [
                ("shop", "orders", 1, 2, "analytics", "orders_v1"),
                ("shop", "orders", 2, 2, "analytics", "orders_v2"),
                # A model's alias, `plans`, rather than its versions' default names.
                ("shop", "plans", "a", "b", "analytics", "plans"),
                ("vendor", "orders", 1, 2, "vendor", "orders_v1"),
            ]
        },
    }

    assert _locations(dbt_yaml(fragment, manifest)) == {
        "old": "{{ ref('orders', v=1) }}",
        # The latest version is the one a bare ref reads.
        "new": "{{ ref('orders') }}",
        "plan": "{{ ref('plans', v='a') }}",
        "dependency": "{{ ref('vendor', 'orders', v=1) }}",
    }


def test_dbt_yaml_tells_tables_apart_by_case_as_bigquery_does() -> None:
    fragment = {
        "dialect": "bigquery",
        "datasets": [
            {"name": "upper", "source": {"location": "shop.analytics.Orders"}},
            {"name": "lower", "source": {"location": "`shop`.`analytics`.`orders`"}},
            {"name": "other", "source": {"location": "shop.analytics.ORDERS"}},
            {"name": "function", "source": {"location": "shop.analytics.orders(1)"}},
        ],
    }
    manifest = {
        "nodes": {
            f"model.shop.{name}": {
                "resource_type": "model",
                "name": name,
                "relation_name": f"`shop`.`analytics`.`{table}`",
            }
            for name, table in [("orders_upper", "Orders"), ("orders_lower", "orders")]
        }
    }

    assert _locations(dbt_yaml(fragment, manifest)) == {
        "upper": "{{ ref('orders_upper') }}",
        "lower": "{{ ref('orders_lower') }}",
        "other": "shop.analytics.ORDERS",
        # A table function's call isn't its table.
        "function": "shop.analytics.orders(1)",
    }


def _files_for_views(*views: str) -> dict[str, str]:
    return dbt_yaml(
        {
            "dialect": "bigquery",
            "datasets": [
                {"name": view, "source": {"location": f"shop.analytics.{view}"}} for view in views
            ],
        }
    )


def test_write_dbt_yaml_removes_only_the_files_an_earlier_conversion_wrote(
    tmp_path: Path,
) -> None:
    assert write_dbt_yaml(tmp_path, _files_for_views("orders", "plans")) == []
    # An older converter's header.
    (tmp_path / "accounts.yml").write_text(
        "# Converted from the LookML with metricflow-sql 0.6.0, and edited here since.\n"
    )
    (tmp_path / "schema.yml").write_text(
        "version: 2\n# Converted from the LookML with metricflow-sql\n"
    )
    (tmp_path / "notes.txt").write_text("# Converted from the LookML with metricflow-sql 0.1.\n")

    removed = write_dbt_yaml(tmp_path, _files_for_views("orders"))

    assert removed == [tmp_path / "accounts.yml", tmp_path / "plans.yml"]
    assert sorted(path.name for path in tmp_path.iterdir()) == [
        "notes.txt",
        "orders.yml",
        "schema.yml",
    ]

    # On a case-insensitive filesystem, as macOS's, `orders.yml` is the earlier `Orders.yml`.
    case_dir = tmp_path / "case"
    write_dbt_yaml(case_dir, _files_for_views("Orders"))
    files = _files_for_views("orders")
    write_dbt_yaml(case_dir, files)
    assert [path.read_text() for path in case_dir.glob("*.yml")] == [files["orders.yml"]]


DIALECT_VIEW = """
view: orders {
  sql_table_name: shop.orders ;;
  dimension: id { primary_key: yes type: number sql: ${TABLE}."ID" ;; }
  dimension: amount_text { sql: ${TABLE}.amount::VARCHAR ;; }
  dimension_group: created { type: time timeframes: [raw, month] sql: ${TABLE}.created_at ;; }
  parameter: min_amount { type: number default_value: "10" }
  dimension: is_big { type: yesno sql: ${TABLE}.amount >= {% parameter min_amount %} ;; }
  measure: total { type: sum sql: ${TABLE}.amount ;; }
  measure: median_amount { type: median sql: ${TABLE}.amount ;; }
}
"""


def _dialect_conversion(tmp_path: Path, dialect: str) -> Conversion:
    (tmp_path / "orders.view.lkml").write_text(DIALECT_VIEW)
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    return convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        timezone="America/Los_Angeles",
        dialect=dialect,
    )


def _calculations(conversion: Conversion) -> dict[str, str]:
    (dataset,) = conversion.fragment["datasets"]
    return {calculation["name"]: calculation["expr"] for calculation in dataset["calculations"]}


def test_conversion_reads_and_writes_the_connection_s_dialect(tmp_path: Path) -> None:
    # DuckDB's SQL: a quoted column, a `::` cast. What the converter writes, e.g. the timezone's
    # conversion and the median, is DuckDB's too, so the warehouse runs it.
    conversion = _dialect_conversion(tmp_path, "duckdb")

    assert conversion.skipped == {}
    assert conversion.fragment["dialect"] == "duckdb"
    (dataset,) = conversion.fragment["datasets"]
    assert dataset["primary_key"] == ["id"]
    assert dataset["parameters"] == [{"name": "min_amount", "datatype": "DOUBLE", "default": "10"}]
    warehouse = duckdb.connect()
    warehouse.execute("CREATE SCHEMA shop")
    warehouse.execute(
        """
        CREATE TABLE shop.orders AS SELECT * FROM (VALUES
          (1, 5, TIMESTAMP '2025-01-01 03:00:00'),
          (2, 20, TIMESTAMP '2025-01-15 12:00:00'),
          (3, 30, TIMESTAMP '2025-02-01 12:00:00')
        ) AS t("ID", amount, created_at)
        """
    )
    compiler = _compiler(conversion, "duckdb")

    def rows(query: str) -> list[tuple[Any, ...]]:
        return warehouse.execute(compiler.compile(query).out_sql).fetchall()

    # 03:00 UTC on Jan 1 is Dec 31 in Los Angeles.
    assert rows(
        "SELECT DATE_TRUNC('month', orders.created_raw) AS m, AGG(orders.total)"
        " FROM metrics.public.orders GROUP BY 1 ORDER BY 1"
    ) == [
        (datetime(2024, 12, 1), 5),
        (datetime(2025, 1, 1), 20),
        (datetime(2025, 2, 1), 30),
    ]
    assert rows("SELECT AGG(orders.median_amount) FROM metrics.public.orders") == [(20,)]
    assert rows(
        "SELECT orders.is_big, AGG(orders.total) FROM metrics.public.orders GROUP BY 1 ORDER BY 1"
    ) == [(False, 5), (True, 50)]
    assert rows("SELECT orders.amount_text FROM metrics.public.orders WHERE orders.id = 2") == [
        ("20",)
    ]


def test_conversion_writes_snowflake_s_sql(tmp_path: Path) -> None:
    conversion = _dialect_conversion(tmp_path, "snowflake")

    assert conversion.skipped == {}
    assert conversion.fragment["dialect"] == "snowflake"
    (dataset,) = conversion.fragment["datasets"]
    # Snowflake reads `"ID"` as it reads `id`.
    assert dataset["primary_key"] == ["id"]
    assert dataset["parameters"][0]["datatype"] == "DOUBLE"
    calculations = _calculations(conversion)
    assert calculations["created_raw"] == (
        "CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', created_at)"
    )
    assert calculations["median_amount"] == "MEDIAN(amount)"
    assert calculations["amount_text"] == "CAST(amount AS VARCHAR)"


def test_conversion_skips_a_column_whose_name_is_case_sensitive(tmp_path: Path) -> None:
    # Postgres reads `"ID"` as `ID`, which no name in lower case reads.
    conversion = _dialect_conversion(tmp_path, "postgres")

    assert conversion.skipped == {"reads a column whose name is case-sensitive": ["orders.id"]}


# What only BigQuery reads, e.g. its median, its types, its timezone's conversion and its quotes.
_BIGQUERY_ONLY = (
    r"FORMAT_DATETIME|APPROX_QUANTILES|OFFSET\(|FLOAT64|\bDATETIME\(|\bTIMESTAMP\(|`",
    # Databricks has a STRING too.
    r"\bSTRING\b",
)


@pytest.mark.parametrize("looker_converts", [False, True])
@pytest.mark.parametrize("dialect", ["snowflake", "databricks", "redshift", "postgres", "duckdb"])
def test_conversion_writes_no_bigquery_sql_for_another_dialect(
    tmp_path: Path, dialect: str, looker_converts: bool
) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        """
        view: orders {
          sql_table_name: shop.orders ;;
          dimension: id { primary_key: yes type: number sql: ${TABLE}.id ;; }
          dimension: ordered { type: date sql: ${TABLE}.ordered_at ;; }
          dimension_group: created { type: time timeframes: [raw, date, month] sql: ${TABLE}.created_at ;; }
          dimension: created_label { sql: CONCAT(${created_month}, '/', ${created_date}) ;; }
          parameter: label { type: string default_value: "x" }
          parameter: ratio { type: number }
          dimension: labelled { sql: CONCAT({% parameter label %}, ${TABLE}.status) ;; }
          dimension: scaled { type: number sql: ${TABLE}.amount * {% parameter ratio %} ;; }
          measure: median_amount { type: median sql: ${TABLE}.amount ;; }
          measure: customers { type: count_distinct sql: ${TABLE}.customer_id ;; }
        }
        """
    )
    (tmp_path / "shop.model.lkml").write_text('include: "*.view"\nexplore: orders {}')
    conversion = convert(
        tmp_path / "shop.model.lkml",
        [],
        user_attributes={},
        connection="metricflow",
        timezone="America/Los_Angeles",
        looker_converts=looker_converts,
        dialect=dialect,
    )

    assert conversion.skipped == {}
    (dataset,) = conversion.fragment["datasets"]
    written = [calculation["expr"] for calculation in dataset["calculations"]]
    written += [parameter["datatype"] for parameter in dataset["parameters"]]
    assert len(dataset["parameters"]) == 2
    bigquery_only = re.compile("|".join(_BIGQUERY_ONLY[: 1 if dialect == "databricks" else 2]))
    assert [sql for sql in written if bigquery_only.search(sql)] == []
    for calculation in dataset["calculations"]:
        sqlglot.parse_one(calculation["expr"], read=dialect)


def test_dbt_yaml_reads_relations_in_the_fragment_s_dialect() -> None:
    fragment = {
        "dialect": "snowflake",
        "datasets": [
            {"name": "orders", "source": {"location": "ANALYTICS.shop.Orders"}},
            {"name": "quoted", "source": {"location": '"analytics"."shop"."orders"'}},
        ],
    }
    manifest = {
        "nodes": {
            "model.shop.orders": {
                "resource_type": "model",
                "name": "orders",
                "relation_name": "analytics.shop.orders",
            }
        }
    }

    # Snowflake reads unquoted names in upper case, and quoted ones exactly.
    assert _locations(dbt_yaml(fragment, manifest)) == {
        "orders": "{{ ref('orders') }}",
        "quoted": '"analytics"."shop"."orders"',
    }


def test_join_parent_can_be_declared_after_its_child(tmp_path: Path) -> None:
    (tmp_path / "shop.view.lkml").write_text(
        """
        view: orders { sql_table_name: shop.orders ;; dimension: account_id { sql: ${TABLE}.account_id ;; } }
        view: accounts { sql_table_name: shop.accounts ;; dimension: id { primary_key: yes sql: ${TABLE}.id ;; } dimension: owner_id { sql: ${TABLE}.owner_id ;; } }
        view: owners { sql_table_name: shop.owners ;; dimension: id { primary_key: yes sql: ${TABLE}.id ;; } }
        """
    )
    declarations = [
        """
      join: accounts { sql_on: ${orders.account_id} = ${accounts.id} ;; relationship: many_to_one }
      join: owners { sql_on: ${accounts.owner_id} = ${owners.id} ;; relationship: many_to_one }
        """,
        """
      join: owners { sql_on: ${accounts.owner_id} = ${owners.id} ;; relationship: many_to_one }
      join: accounts { sql_on: ${orders.account_id} = ${accounts.id} ;; relationship: many_to_one }
        """,
    ]
    conversions = []
    emitted_join_orders = []
    for joins in declarations:
        (tmp_path / "shop.model.lkml").write_text(
            f'include: "*.view"\nexplore: orders {{\n{joins}\n}}'
        )
        conversion = convert(
            tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow"
        )
        conversions.append(conversion)
        (explore,) = lkml.load(conversion.lookml["shop.model.lkml"])["explores"]
        emitted_join_orders.append([join["name"] for join in explore["joins"]])

    def relationship_graph(conversion: Conversion) -> dict[str, list[tuple[str, Any]]]:
        return {
            dataset["name"]: sorted(
                (relationship["target"], relationship["key"])
                for relationship in dataset.get("relationships", [])
            )
            for dataset in conversion.fragment["datasets"]
        }

    ordered_graph, forward_graph = map(relationship_graph, conversions)
    assert ordered_graph == forward_graph
    assert emitted_join_orders == [["accounts", "owners"], ["owners", "accounts"]]
    accounts_relationship = _member(
        _member(conversions[1].fragment["datasets"], "orders")["relationships"], "accounts"
    )
    owners_relationship = _member(
        _member(conversions[1].fragment["datasets"], "accounts")["relationships"], "owners"
    )
    assert accounts_relationship["target"] == "accounts"
    assert owners_relationship["target"] == "owners"
    assert owners_relationship["key"] == [{"name": "id", "expr": "owner_id"}]
    (forward_explore,) = lkml.load(conversions[1].lookml["shop.model.lkml"])["explores"]
    assert {join["name"]: join.get("required_joins") for join in forward_explore["joins"]} == {
        "owners": ["accounts"],
        "accounts": None,
    }


@pytest.mark.parametrize(
    ("joins", "unresolved"),
    [
        ("join: owners { sql_on: ${missing.id} = ${owners.id} ;; }", "owners"),
        (
            "join: owners { sql_on: ${accounts.id} = ${owners.id} ;; }"
            " join: accounts { sql_on: ${owners.id} = ${accounts.id} ;; }",
            "accounts.*owners",
        ),
    ],
)
def test_unresolved_join_parent_is_reported_without_partial_conversion(
    tmp_path: Path, joins: str, unresolved: str
) -> None:
    (tmp_path / "orders.view.lkml").write_text(
        "view: orders { sql_table_name: shop.orders ;; dimension: id { sql: ${TABLE}.id ;; } }"
    )
    (tmp_path / "owners.view.lkml").write_text(
        "view: owners { sql_table_name: shop.owners ;; dimension: id { sql: ${TABLE}.id ;; } }"
    )
    (tmp_path / "accounts.view.lkml").write_text(
        "view: accounts { sql_table_name: shop.accounts ;; dimension: id { sql: ${TABLE}.id ;; } }"
    )
    (tmp_path / "shop.model.lkml").write_text(f'include: "*.view"\nexplore: orders {{ {joins} }}')

    with pytest.raises(ValueError, match=rf"Explore 'orders'.*{unresolved}"):
        convert(tmp_path / "shop.model.lkml", [], user_attributes={}, connection="metricflow")
