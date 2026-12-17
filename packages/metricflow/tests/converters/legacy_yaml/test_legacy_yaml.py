"""Replacing a dbt project's MetricFlow v1 YAML with v2 YAML.

`project/` is a dbt project with v1 YAML in dbt's forms. `expected_orders.yml` and
`expected_order_lines.yml` are its v1 files once their v1 YAML is replaced, and `expected.yml` is
the new file of what they share. `expected_daily_web_lines.*` and `expected_revenue_by_region.*`
are the SQL and schema files of the models its saved queries convert to. `models/order_lines.yml` mixes v1 YAML with the rest.
`--overwrite-fixtures` records what the command produces instead of checking it.
"""

from __future__ import annotations

import re
import shutil
from pathlib import Path
from typing import Any

import msgspec
import pytest
from ruamel.yaml import YAML

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.compiler.compiler import Compiler
from metricflow_sql.converters import legacy, legacy_yaml
from metricflow_sql.registry.operation import Batch, Insert
from metricflow_sql.schemas.load import Fragment, Loader
from metricflow_sql.testing import names

HERE = Path(__file__).parent
PROJECT = HERE / "project"
EXPECTED = HERE / "expected.yml"
EXPECTED_ORDER_LINES = HERE / "expected_order_lines.yml"
EXPECTED_ORDERS = HERE / "expected_orders.yml"
EXPECTED_DAILY_WEB_LINES = HERE / "expected_daily_web_lines.sql"
EXPECTED_DAILY_WEB_LINES_SCHEMA = HERE / "expected_daily_web_lines.yml"
EXPECTED_REVENUE_BY_REGION = HERE / "expected_revenue_by_region.sql"
EXPECTED_REVENUE_BY_REGION_SCHEMA = HERE / "expected_revenue_by_region.yml"
DIALECT = "duckdb"
QUERIES = [
    "SELECT customer.region, AGG(revenue), AGG(eu_revenue) FROM legacy.metrics GROUP BY ALL",
    "SELECT metric_time, AGG(weekly_revenue), AGG(revenue_growth) FROM legacy.metrics GROUP BY ALL",
    "SELECT AGG(revenue_per_order) FROM legacy.metrics",
    "SELECT order.channel, AGG(line_count) FROM legacy.metrics GROUP BY ALL",
]
_REF = re.compile(r"\{\{ ref\('([^']+)'\) \}\}")


def test_read_project_builds_manifest() -> None:
    # act
    project = legacy_yaml.read_project(PROJECT)

    # assert
    manifest = project.manifest
    assert project.files == (
        PROJECT / "models" / "marts" / "orders.yml",
        PROJECT / "models" / "order_lines.yml",
    )
    assert project.warnings == ()
    orders = manifest["semantic_models"][0]
    assert orders["node_relation"] == {
        "alias": "orders",
        "schema_name": None,
        "database": None,
        "relation_name": "{{ ref('orders') }}",
    }
    assert "model" not in orders
    # The model's meta is each element's, and `expr: 1` is SQL text.
    order_count = orders["measures"][1]
    assert order_count["expr"] == "1"
    assert order_count["config"] == {"meta": {"owner": "sales"}}
    metrics = {metric["name"]: metric for metric in manifest["metrics"]}
    assert metrics["revenue"]["type_params"]["measure"] == {"name": "revenue"}
    assert metrics["eu_revenue"]["filter"] == {
        "where_filters": [{"where_sql_template": "{{ Dimension('customer__region') }} = 'EU'"}]
    }
    assert metrics["eu_revenue"]["type_params"]["measure"]["filter"] == {
        "where_filters": [{"where_sql_template": "{{ Dimension('order__channel') }} = 'web'"}]
    }
    assert metrics["weekly_revenue"]["type_params"]["cumulative_type_params"] == {
        "window": {"count": 7, "granularity": "day"},
        "grain_to_date": None,
        "period_agg": "first",
    }
    assert metrics["revenue_per_order"]["type_params"]["denominator"] == {"name": "order_count"}
    assert metrics["revenue_growth"]["type_params"]["metrics"][1]["offset_window"] == {
        "count": 1,
        "granularity": "week",
    }
    assert metrics["order_count"] == {
        "name": "order_count",
        "label": "order_count",
        "description": "Metric created from measure order_count",
        "type": "simple",
        "type_params": {"measure": {"name": "order_count"}, "expr": "1"},
        "filter": None,
        "config": {"enabled": True, "meta": {"owner": "sales"}},
    }
    # The time spine model's configuration, which replaces dbt's legacy one.
    assert manifest["project_configuration"]["time_spine_table_configurations"] == []
    assert [
        spine["primary_column"] for spine in manifest["project_configuration"]["time_spines"]
    ] == [{"name": "date_day", "time_granularity": "day"}]


def test_read_project_reads_configured_time_spine(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
models:
  - name: metricflow_time_spine
    time_spine:
      standard_granularity_column: date_day
      custom_granularities:
        - name: fiscal_year
          column_name: fiscal_year
    columns:
      - name: date_day
        granularity: day
""",
    )
    (tmp_path / "models" / "metricflow_time_spine.sql").write_text("SELECT 1 AS date_day")

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    configuration = project.manifest["project_configuration"]
    assert configuration["time_spine_table_configurations"] == []
    assert configuration["time_spines"] == [
        {
            "node_relation": {
                "alias": "metricflow_time_spine",
                "schema_name": None,
                "database": None,
                "relation_name": "{{ ref('metricflow_time_spine') }}",
            },
            "primary_column": {"name": "date_day", "time_granularity": "day"},
            "custom_granularities": [{"name": "fiscal_year", "column_name": "fiscal_year"}],
        }
    ]


def test_read_project_skips_disabled_models(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
models:
  - name: orders
    semantic_model: true
    agg_time_dimension: ordered_at
    columns:
      - name: order_id
        entity: primary
      - name: ordered_at
        granularity: day
        dimension:
          type: time
  - name: old_orders
    config: {enabled: false}
    semantic_model: true
    agg_time_dimension: ordered_at
    columns:
      - name: order_id
        entity: primary
      - name: ordered_at
        granularity: day
        dimension:
          type: time
  - name: hourly_spine
    config: {enabled: false}
    time_spine:
      standard_granularity_column: date_hour
    columns:
      - name: date_hour
        granularity: hour
  - name: metricflow_time_spine
    config: {enabled: false}
""",
    )
    (tmp_path / "models" / "metricflow_time_spine.sql").write_text("SELECT 1 AS date_day")

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    assert [model["name"] for model in project.manifest["semantic_models"]] == ["orders"]
    configuration = project.manifest["project_configuration"]
    assert configuration["time_spines"] == []
    assert configuration["time_spine_table_configurations"] == []
    assert project.files == (tmp_path / "models" / "schema.yml",)
    assert project.warnings == (
        f"{tmp_path / 'models' / 'schema.yml'}: model 'old_orders': it's disabled",
    )


def test_read_project_skips_v1_semantic_models_of_disabled_models(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
semantic_models:
  - name: orders
    model: ref('orders')
    entities:
      - name: order
        type: primary
        expr: order_id
    measures:
      - name: order_count
        agg: count
        expr: order_id
        create_metric: true
  - name: old_orders
    model: ref('old_orders')
    entities:
      - name: old_order
        type: primary
        expr: order_id
    measures:
      - name: old_order_count
        agg: count
        expr: order_id
        create_metric: true
""",
    )
    # A later file disables the model, so the reader must not decide while reading the first.
    (tmp_path / "models" / "zz_models.yml").write_text(
        "models:\n  - name: old_orders\n    config: {enabled: false}\n"
    )

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    schema = tmp_path / "models" / "schema.yml"
    assert [model["name"] for model in project.manifest["semantic_models"]] == ["orders"]
    assert [metric["name"] for metric in project.manifest["metrics"]] == ["order_count"]
    assert project.warnings == (
        f"{schema}: semantic model 'old_orders': its model 'old_orders' is disabled",
    )


def test_read_project_skips_time_spines_of_models_another_file_disables(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
models:
  - name: all_days
    time_spine:
      standard_granularity_column: date_day
    columns:
      - name: date_day
        granularity: day
""",
    )
    # A later file disables the model, so the reader must not decide while reading the first.
    (tmp_path / "models" / "zz_models.yml").write_text(
        "models:\n  - name: all_days\n    config: {enabled: false}\n"
    )

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    assert project.manifest["project_configuration"]["time_spines"] == []


def test_read_project_skips_a_duplicate_semantic_model(tmp_path: Path) -> None:
    # arrange
    semantic_model = """
semantic_models:
  - name: orders
    model: ref('orders')
    entities:
      - name: order
        type: primary
        expr: order_id
"""
    _write_project(tmp_path, semantic_model)
    duplicate = tmp_path / "models" / "zz_duplicate.yml"
    duplicate.write_text(semantic_model)
    schema = tmp_path / "models" / "schema.yml"

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    assert [model["name"] for model in project.manifest["semantic_models"]] == ["orders"]
    assert project.model_files == {"orders": schema}
    assert project.files == (schema, duplicate)
    assert project.warnings == (
        f"{duplicate}: semantic model 'orders': `{schema}` declares one of that name too",
    )


def test_read_project_reads_versioned_and_package_refs(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
semantic_models:
  - name: orders
    model: ref('shop', 'orders', v=2)
""",
    )

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    assert project.manifest["semantic_models"][0]["node_relation"]["alias"] == "orders"
    assert (
        project.manifest["semantic_models"][0]["node_relation"]["relation_name"]
        == "{{ ref('shop', 'orders', v=2) }}"
    )


def test_read_project_nests_a_cumulative_metrics_flat_window(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
metrics:
  - name: monthly_revenue
    type: cumulative
    type_params:
      measure: revenue
      window: 2 months
      grain_to_date: month
""",
    )

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    (metric,) = project.manifest["metrics"]
    assert metric["type_params"]["window"] == {"count": 2, "granularity": "month"}
    assert metric["type_params"]["cumulative_type_params"] == {
        "window": {"count": 2, "granularity": "month"},
        "grain_to_date": "month",
        "period_agg": "first",
    }


def test_read_project_reads_semantics_declared_on_models(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
models:
  - name: orders
    description: One row per order.
    semantic_model:
      name: order_facts
      config:
        meta: {owner: sales}
    agg_time_dimension: ordered_at
    columns:
      - name: order_id
        entity: primary
      - name: customer_id
        entity:
          type: foreign
          name: customer
      - name: ordered_at
        granularity: day
        dimension:
          type: time
      - name: channel_code
        dimension:
          type: categorical
          name: channel
    derived_semantics:
      dimensions:
        - name: is_large
          type: categorical
          expr: amount > 100
    metrics:
      - name: revenue
        type: simple
        agg: sum
        expr: amount
      - name: p90_amount
        type: simple
        agg: percentile
        percentile: 0.9
        percentile_type: discrete
        expr: amount

metrics:
  - name: weekly_revenue
    type: cumulative
    input_metric: revenue
    window: 7 days
""",
    )

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    assert project.warnings == ()
    assert project.files == (tmp_path / "models" / "schema.yml",)
    (model,) = project.manifest["semantic_models"]
    assert model["name"] == "order_facts"
    assert model["node_relation"]["relation_name"] == "{{ ref('orders') }}"
    assert model["defaults"] == {"agg_time_dimension": "ordered_at"}
    assert [(e["name"], e["type"], e.get("expr")) for e in model["entities"]] == [
        ("order_id", "primary", None),
        ("customer", "foreign", "customer_id"),
    ]
    assert [(d["name"], d.get("expr"), d.get("type_params")) for d in model["dimensions"]] == [
        ("ordered_at", None, {"time_granularity": "day", "validity_params": None}),
        ("channel", "channel_code", None),
        ("is_large", "amount > 100", None),
    ]
    assert model["dimensions"][0]["config"] == {"meta": {"owner": "sales"}}
    metrics = {metric["name"]: metric for metric in project.manifest["metrics"]}
    assert metrics["revenue"]["type_params"]["metric_aggregation_params"] == {
        "semantic_model": "order_facts",
        "agg": "sum",
        "agg_params": {
            "percentile": None,
            "use_discrete_percentile": False,
            "use_approximate_percentile": False,
        },
        "agg_time_dimension": "ordered_at",
        "non_additive_dimension": None,
    }
    assert metrics["revenue"]["type_params"]["expr"] == "amount"
    assert metrics["p90_amount"]["type_params"]["metric_aggregation_params"]["agg_params"] == {
        "percentile": 0.9,
        "use_discrete_percentile": True,
        "use_approximate_percentile": False,
    }
    assert metrics["weekly_revenue"]["type_params"]["cumulative_type_params"] == {
        "window": {"count": 7, "granularity": "day"},
        "grain_to_date": None,
        "period_agg": "first",
        "metric": {"name": "revenue"},
    }


def test_read_project_merges_a_column_entity_meta_with_the_column_meta(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
models:
  - name: orders
    semantic_model: true
    columns:
      - name: order_id
        meta: {owner: sales}
        entity:
          type: primary
          config: {meta: {pii: true}}
""",
    )

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    (model,) = project.manifest["semantic_models"]
    assert model["entities"][0]["config"] == {"meta": {"owner": "sales", "pii": True}}


def test_read_project_warns_of_what_it_cannot_read(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
semantic_models:
  - name: orders
    model: "{{ var('orders_model') }}"
  - name: disabled
    model: ref('disabled')
    config: {enabled: false}

seeds:
  - name: plans
    semantic_model: true

metrics:
  - name: revenue
    type: simple
    agg: sum
""",
    )

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    schema = tmp_path / "models" / "schema.yml"
    assert project.manifest["semantic_models"] == []
    assert project.manifest["metrics"] == []
    assert project.warnings == (
        f"{schema}: semantic model 'orders': its `model` must be `ref('<model>')`, "
        "not \"{{ var('orders_model') }}\"",
        f"{schema}: semantic model 'disabled': it's disabled",
        f"{schema}: metric 'revenue': a metric with an `agg` must be a simple metric of a model",
        f"{schema}: seed 'plans': only models declare semantic models and metrics",
    )


def test_main_replaces_v1_semantics_with_v2(
    tmp_path: Path, overwrite: bool, capsys: pytest.CaptureFixture[str]
) -> None:
    # arrange
    project = tmp_path / "project"
    shutil.copytree(PROJECT, project)
    before = _get_file_states(project)
    output = project / "models" / "legacy_v2.yml"
    orders = project / "models" / "marts" / "orders.yml"
    order_lines = project / "models" / "order_lines.yml"
    daily_web_lines = project / "models" / "daily_web_lines.sql"
    revenue_by_region = project / "models" / "marts" / "revenue_by_region.sql"
    daily_web_lines_schema = daily_web_lines.with_suffix(".yml")
    revenue_by_region_schema = revenue_by_region.with_suffix(".yml")

    # act
    legacy_yaml.main([str(project), str(output), "--dialect", DIALECT])

    # assert
    after = _get_file_states(project)
    # Only the shared file and the saved queries' models are new, and the files without v1 YAML,
    # e.g. the time spine's SQL, are as they were.
    models = {daily_web_lines, revenue_by_region}
    model_schemas = {daily_web_lines_schema, revenue_by_region_schema}
    written = {output, orders, order_lines}
    assert set(after) == set(before) | {output} | models | model_schemas
    assert {
        path: after[path] for path in after if path not in written | models | model_schemas
    } == {path: before[path] for path in before if path not in written}
    expected = {
        output: EXPECTED,
        orders: EXPECTED_ORDERS,
        order_lines: EXPECTED_ORDER_LINES,
        daily_web_lines: EXPECTED_DAILY_WEB_LINES,
        revenue_by_region: EXPECTED_REVENUE_BY_REGION,
        daily_web_lines_schema: EXPECTED_DAILY_WEB_LINES_SCHEMA,
        revenue_by_region_schema: EXPECTED_REVENUE_BY_REGION_SCHEMA,
    }
    for path, fixture in expected.items():
        if overwrite:
            fixture.write_text(path.read_text())
        else:
            assert path.read_text() == fixture.read_text()
    _validate_fragment(
        [YAML(typ="safe").load(path.read_text()) for path in sorted(written)],
        tuple(path.read_text() for path in sorted(models)),
    )
    out = capsys.readouterr().out
    assert "Not converted" not in out
    assert f"Wrote `{output}`" in out
    assert (
        f"Wrote `{daily_web_lines}` and `{daily_web_lines_schema}`, the model of a saved query"
    ) in out
    assert f"Replaced MetricFlow v1 semantics with v2 in `{orders}`" in out
    assert f"Replaced MetricFlow v1 semantics with v2 in `{order_lines}`" in out


def test_main_documents_the_columns_a_ref_source_reads(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # arrange
    _write_project(
        tmp_path,
        """version: 2

semantic_models:
  - name: orders
    model: ref('orders')
    entities:
      - name: order
        type: primary
        expr: order_id
    measures:
      - name: revenue
        agg: sum
        expr: amount
        create_metric: true
""",
    )
    docs = tmp_path / "models" / "docs.yml"
    docs.write_text(
        """version: 2

models:
  - name: orders
    description: One row per order.
    columns:
      # The order's id.
      - name: order_id
"""
    )
    schema = tmp_path / "models" / "schema.yml"

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    (dataset,) = YAML(typ="safe").load(schema.read_text())["knowledge"]["datasets"]
    assert dataset["source"] == "ref('orders')"
    assert docs.read_text() == (
        """version: 2

models:
  - name: orders
    description: One row per order.
    columns:
      # The order's id.
      - name: order_id
      - name: amount
"""
    )
    assert f"Documented the columns MetricFlow v2 reads in `{docs}`" in capsys.readouterr().out


def test_use_ref_sources_keeps_the_columns_of_what_it_cannot_ref() -> None:
    # arrange
    columns = [{"name": "order_id"}, {"name": "Amount"}]
    fragments: dict[Path | None, dict[str, Any]] = {
        Path("schema.yml"): {
            "datasets": [
                {
                    "name": "legacy.orders",
                    "source": {"location": "{{ ref('orders') }}", "columns": columns},
                },
                {
                    "name": "legacy.plans",
                    "source": {"location": "{{ ref('shop', 'plans') }}", "columns": columns},
                },
                {
                    "name": "legacy.refunds",
                    "source": {"location": "{{ ref('refunds') }}", "columns": columns},
                },
            ]
        }
    }
    documented = {
        "orders": legacy_yaml.DocumentedModel(Path("docs.yml"), frozenset({"order_id"})),
        "plans": legacy_yaml.DocumentedModel(Path("docs.yml"), frozenset({"order_id", "amount"})),
    }

    # act
    converted, added = legacy_yaml.use_ref_sources(fragments, documented)

    # assert
    assert [dataset["source"] for dataset in converted[Path("schema.yml")]["datasets"]] == [
        "ref('orders')",
        {"location": "{{ ref('shop', 'plans') }}", "columns": columns},
        {"location": "{{ ref('refunds') }}", "columns": columns},
    ]
    assert added == {Path("docs.yml"): {"orders": ["Amount"]}}


def test_split_fragment_shares_an_entity_with_sources_in_several_files() -> None:
    # arrange
    orders, refunds = Path("orders.yml"), Path("refunds.yml")
    entity = {
        "name": "legacy.order",
        "sources": [{"dataset": "orders", "on": "id = :id"}, {"dataset": "refunds", "on": "x"}],
    }
    conversion = legacy.Conversion(
        fragment={
            "schema_version": "v1",
            "bundle": "shop",
            "dialect": DIALECT,
            "datasets": [
                {"name": "legacy.orders"},
                {"name": "legacy.refunds"},
                {"name": "legacy.time_spine__day"},
            ],
            "entities": [entity],
            "constellations": [{"name": "legacy.metrics"}],
        },
        warnings=(),
        datasets={"orders": "orders", "refunds": "refunds"},
    )

    # act
    fragments = legacy_yaml.split_fragment(conversion, {"orders": orders, "refunds": refunds})

    # assert
    header = {"schema_version": "v1", "bundle": "shop", "dialect": DIALECT}
    assert fragments == {
        orders: {**header, "datasets": [{"name": "legacy.orders"}]},
        refunds: {**header, "datasets": [{"name": "legacy.refunds"}]},
        None: {
            **header,
            "datasets": [{"name": "legacy.time_spine__day"}],
            "entities": [entity],
            "constellations": [{"name": "legacy.metrics"}],
        },
    }


def test_replace_v1_semantics_returns_none_when_only_the_version_is_left(tmp_path: Path) -> None:
    # arrange
    path = tmp_path / "schema.yml"
    path.write_text("version: 2\n\nmetrics:\n  - name: revenue\n    type: simple\n")

    # act
    text = legacy_yaml.replace_v1_semantics(path, None)

    # assert
    assert text is None


def test_replace_v1_semantics_removes_the_semantics_seeds_and_snapshots_declare(
    tmp_path: Path,
) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
seeds:
  - name: plans
    semantic_model: true
    description: Plans.
snapshots:
  - name: plan_history
    metrics:
      - name: plan_count
""",
    )
    schema = tmp_path / "models" / "schema.yml"

    # act
    project = legacy_yaml.read_project(tmp_path)
    text = legacy_yaml.replace_v1_semantics(schema, None)

    # assert
    assert project.files == (schema,)
    assert text == (
        "seeds:\n  - name: plans\n    description: Plans.\nsnapshots:\n  - name: plan_history\n"
    )


def test_replace_v1_semantics_appends_knowledge_and_keeps_the_comments_of_what_follows(
    tmp_path: Path,
) -> None:
    # arrange
    path = tmp_path / "schema.yml"
    path.write_text(
        """version: 2

# About the semantic models, so removed with them.
semantic_models:
  - name: orders
    model: ref('orders')

# About the models, so kept.
models:
  - name: orders
    description: Orders.  # kept where it is
    columns:
      - {name: id, entity: primary, tests: [unique]}
"""
    )
    fragment = {"datasets": [{"name": "legacy.orders", "source": {"location": "orders"}}]}

    # act
    text = legacy_yaml.replace_v1_semantics(path, fragment)

    # assert
    assert (
        text
        == """version: 2

# About the models, so kept.
models:
  - name: orders
    description: Orders.  # kept where it is
    columns:
      - {name: id, entity: primary, tests: [unique]}

knowledge:
  datasets:
    - name: legacy.orders
      source:
        location: orders
"""
    )


@pytest.mark.parametrize(
    ("before", "after"),
    [
        pytest.param(
            """version: 2
models:
  - name: orders
    columns:
      - {name: id, tests: [unique]}

# About the metrics, so removed with them.
metrics:
  - name: revenue

# About the sources, so kept.
sources: []
""",
            """version: 2
models:
  - name: orders
    columns:
      - {name: id, tests: [unique]}

# About the sources, so kept.
sources: []
""",
            id="flow_item_in_a_block_sequence",
        ),
        pytest.param(
            """version: 2
models:
  - name: orders
    config: {materialized: table}

# About the metrics, so removed with them.
metrics:
  - name: revenue
""",
            """version: 2
models:
  - name: orders
    config: {materialized: table}
""",
            id="flow_value_in_a_block_sequence",
        ),
        pytest.param(
            """version: 2
models: [orders]

# About the metrics, so removed with them.
metrics:
  - {name: revenue}

# About the sources, so kept.
sources: []
""",
            """version: 2
models: [orders]

# About the sources, so kept.
sources: []
""",
            id="flow_values_of_the_document",
        ),
        pytest.param(
            """version: 2
models:
  - name: orders
    tests: [unique]  # kept where it is

# About the metrics, so removed with them.
metrics: []
""",
            """version: 2
models:
  - name: orders
    tests: [unique]  # kept where it is
""",
            id="flow_value_with_a_comment_on_its_line",
        ),
    ],
)
def test_replace_v1_semantics_keeps_the_comments_after_flow_collections(
    tmp_path: Path, before: str, after: str
) -> None:
    # arrange
    path = tmp_path / "schema.yml"
    path.write_text(before)

    # act
    text = legacy_yaml.replace_v1_semantics(path, None)

    # assert
    assert text == after


def test_replace_v1_semantics_appends_to_existing_knowledge(tmp_path: Path) -> None:
    # arrange
    path = tmp_path / "schema.yml"
    path.write_text(
        """version: 2

knowledge:
  # Written by hand.
  datasets:
    - name: plans
      source: {location: "{{ ref('plans') }}"}

metrics:
  - name: revenue
    type: simple
"""
    )
    fragment = {
        "datasets": [{"name": "legacy.orders", "source": {"location": "orders"}}],
        "entities": [{"name": "legacy.order", "sources": [{"dataset": "orders", "on": "x"}]}],
    }

    # act
    text = legacy_yaml.replace_v1_semantics(path, fragment)

    # assert
    assert (
        text
        == """version: 2

knowledge:
  # Written by hand.
  datasets:
    - name: plans
      source: {location: "{{ ref('plans') }}"}
    - name: legacy.orders
      source:
        location: orders
  entities:
    - name: legacy.order
      sources:
        - dataset: orders
          'on': x
"""
    )


def test_replace_v1_semantics_appends_to_collections_under_semantics(tmp_path: Path) -> None:
    # arrange
    path = tmp_path / "schema.yml"
    path.write_text(
        """version: 2

semantics:
  datasets:
    - name: plans
      source: {location: "{{ ref('plans') }}"}

metrics:
  - name: revenue
    type: simple
"""
    )
    fragment = {
        "datasets": [{"name": "legacy.orders", "source": {"location": "orders"}}],
        "entities": [{"name": "legacy.order", "sources": [{"dataset": "orders", "on": "x"}]}],
    }

    # act
    text = legacy_yaml.replace_v1_semantics(path, fragment)

    # assert
    assert (
        text
        == """version: 2

semantics:
  datasets:
    - name: plans
      source: {location: "{{ ref('plans') }}"}
    - name: legacy.orders
      source:
        location: orders

knowledge:
  entities:
    - name: legacy.order
      sources:
        - dataset: orders
          'on': x
"""
    )


def test_replace_v1_semantics_writes_yaml_1_1(tmp_path: Path) -> None:
    # arrange
    path = tmp_path / "schema.yml"
    path.write_text("version: 2\n\nmetrics:\n  - name: revenue\n    type: simple\n")
    fragment = {
        "datasets": [
            {
                "name": "legacy.orders",
                "meta": {"flag": "yes"},
                "calculations": [{"name": "msr_total", "expr": "SUM(\n  amount\n)"}],
            }
        ],
        "entities": [{"name": "legacy.order", "sources": [{"dataset": "orders", "on": "x"}]}],
    }

    # act
    text = legacy_yaml.replace_v1_semantics(path, fragment)

    # assert
    assert text is not None
    assert "'on': x" in text
    assert "flag: 'yes'" in text
    assert "expr: |-" in text
    yaml = YAML(typ="safe")
    yaml.version = (1, 1)
    knowledge = yaml.load(text)["knowledge"]
    (dataset,) = knowledge["datasets"]
    assert dataset["meta"] == {"flag": "yes"}
    assert dataset["calculations"][0]["expr"] == "SUM(\n  amount\n)"
    assert knowledge["entities"][0]["sources"] == [{"dataset": "orders", "on": "x"}]


def test_main_refuses_to_replace_an_existing_file(tmp_path: Path) -> None:
    # arrange
    project = tmp_path / "project"
    shutil.copytree(PROJECT, project)
    output = project / "models" / "legacy_v2.yml"
    output.write_text("version: 2\n")
    before = _get_file_states(project)

    # act
    with pytest.raises(SystemExit) as raised:
        legacy_yaml.main([str(project), str(output), "--dialect", DIALECT])

    # assert
    assert str(raised.value) == f"`{output}` exists"
    assert _get_file_states(project) == before


def test_main_resolves_a_relative_output_against_the_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # arrange
    project = tmp_path / "project"
    shutil.copytree(PROJECT, project)
    monkeypatch.chdir(tmp_path)

    # act
    legacy_yaml.main(["project", "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    assert (project / "models" / "legacy_v2.yml").is_file()
    assert not (tmp_path / "models").exists()


def test_main_refuses_an_output_dbt_does_not_read(tmp_path: Path) -> None:
    # arrange
    project = tmp_path / "project"
    shutil.copytree(PROJECT, project)
    output = tmp_path / "models" / "legacy_v2.yml"
    before = _get_file_states(project)

    # act
    with pytest.raises(SystemExit) as raised:
        legacy_yaml.main([str(project), str(output), "--dialect", DIALECT])

    # assert
    assert str(raised.value) == (
        f"`{output}` isn't in a directory `{project}` reads schema files from"
    )
    assert not output.exists()
    assert _get_file_states(project) == before


def test_main_refuses_to_write_over_a_v1_file(tmp_path: Path) -> None:
    # arrange
    project = tmp_path / "project"
    shutil.copytree(PROJECT, project)
    v1_file = project / "models" / "marts" / "orders.yml"
    v1_text = v1_file.read_text()

    # act
    with pytest.raises(SystemExit) as raised:
        legacy_yaml.main([str(project), str(v1_file), "--dialect", DIALECT])

    # assert
    assert str(raised.value) == f"`{v1_file}` exists"
    assert v1_file.read_text() == v1_text


def test_main_removes_v1_yaml_when_nothing_converts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # arrange
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: shop\n")
    schema = project / "models" / "schema.yml"
    schema.write_text(
        """version: 2

models:
  - name: orders

saved_queries:
  - name: weekly_revenue
    query_params:
      metrics: [revenue]
"""
    )
    output = project / "models" / "legacy_v2.yml"

    # act
    legacy_yaml.main([str(project), str(output), "--dialect", DIALECT])

    # assert
    assert schema.read_text() == "version: 2\n\nmodels:\n  - name: orders\n"
    assert not output.exists()
    assert "Not converted, and removed:" in capsys.readouterr().out


_SAVED_QUERY_PROJECT = """
semantic_models:
  - name: orders
    model: ref('orders')
    defaults:
      agg_time_dimension: ordered_at
    entities:
      - name: order
        type: primary
        expr: order_id
    dimensions:
      - name: ordered_at
        type: time
        type_params:
          time_granularity: day
    measures:
      - name: order_count
        agg: count
        expr: order_id
        create_metric: true

saved_queries:
"""


def test_main_writes_a_model_per_export(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # arrange
    _write_project(
        tmp_path,
        _SAVED_QUERY_PROJECT
        + """
  - name: order_counts
    label: Order Counts
    tags: monthly
    config:
      schema: reports
      group: finance
      tags: [exports, monthly]
      meta:
        owner: finance-team
    query_params:
      metrics: [order_count]
      group_by: ["TimeDimension('metric_time', 'month')"]
    exports:
      - name: monthly_orders
        config:
          export_as: table
      - name: monthly_orders_view
        config:
          schema: views
          alias: orders_by_month
          database: reporting
""",
    )

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    models = tmp_path / "models"
    sql = (
        "SELECT\n"
        "  DATE_TRUNC('MONTH', metric_time) AS metric_time__month,\n"
        "  AGG(order_count) AS order_count\n"
        "FROM legacy.metrics\n"
        "GROUP BY ALL\n"
    )
    assert (models / "monthly_orders.sql").read_text() == sql
    assert (models / "monthly_orders_view.sql").read_text() == sql
    assert YAML(typ="safe").load((models / "monthly_orders.yml").read_text()) == {
        "version": 2,
        "models": [
            {
                "name": "monthly_orders",
                "config": {
                    "materialized": "table",
                    "metricflow": True,
                    "schema": "reports",
                    "group": "finance",
                    "tags": ["exports", "monthly"],
                    "meta": {"owner": "finance-team", "label": "Order Counts"},
                },
            }
        ],
    }
    assert YAML(typ="safe").load((models / "monthly_orders_view.yml").read_text()) == {
        "version": 2,
        "models": [
            {
                "name": "monthly_orders_view",
                "config": {
                    "materialized": "view",
                    "metricflow": True,
                    "schema": "views",
                    "alias": "orders_by_month",
                    "database": "reporting",
                    "group": "finance",
                    "tags": ["exports", "monthly"],
                    "meta": {"owner": "finance-team", "label": "Order Counts"},
                },
            }
        ],
    }
    assert "models" not in YAML(typ="safe").load((models / "schema.yml").read_text())
    assert "Not converted" not in capsys.readouterr().out


def test_main_skips_a_saved_query_whose_model_exists(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # arrange
    _write_project(
        tmp_path,
        _SAVED_QUERY_PROJECT
        + """
  - name: orders
    query_params:
      metrics: [order_count]
""",
    )
    orders_sql = tmp_path / "models" / "orders.sql"
    orders_sql.write_text("SELECT 1 AS order_id")

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    assert orders_sql.read_text() == "SELECT 1 AS order_id"
    schema = tmp_path / "models" / "schema.yml"
    assert "models" not in YAML(typ="safe").load(schema.read_text())
    assert (
        f"Not converted, and removed: {schema}: saved query 'orders': a model, seed or snapshot "
        "named 'orders' exists"
    ) in capsys.readouterr().out


@pytest.mark.parametrize(
    ("relative_path", "text"),
    [
        ("seeds/order_metrics.csv", "order_id\n1\n"),
        ("snapshots/snapshots.sql", "{% snapshot order_metrics %}\nSELECT 1\n{% endsnapshot %}\n"),
    ],
)
def test_main_skips_a_saved_query_whose_seed_or_snapshot_exists(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], relative_path: str, text: str
) -> None:
    # arrange
    _write_project(
        tmp_path,
        _SAVED_QUERY_PROJECT
        + """
  - name: order_metrics
    query_params:
      metrics: [order_count]
""",
    )
    existing = tmp_path / relative_path
    existing.parent.mkdir(parents=True, exist_ok=True)
    existing.write_text(text)

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    assert not (tmp_path / "models" / "order_metrics.sql").exists()
    assert (
        "saved query 'order_metrics': a model, seed or snapshot named 'order_metrics' exists"
    ) in capsys.readouterr().out


def test_main_skips_a_saved_query_whose_schema_file_is_the_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # arrange
    _write_project(
        tmp_path,
        _SAVED_QUERY_PROJECT
        + """
  - name: daily_orders
    query_params:
      metrics: [order_count]
""",
    )
    output = tmp_path / "models" / "daily_orders.yml"

    # act
    legacy_yaml.main([str(tmp_path), "models/daily_orders.yml", "--dialect", DIALECT])

    # assert
    assert "constellations" in YAML(typ="safe").load(output.read_text())["knowledge"]
    assert not (tmp_path / "models" / "daily_orders.sql").exists()
    assert (
        f"saved query 'daily_orders': `{output}` is the shared schema file"
    ) in capsys.readouterr().out


def test_main_groups_by_a_dimension_of_a_primary_entity_without_key(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
semantic_models:
  - name: bookings
    model: ref('bookings')
    primary_entity: booking
    defaults:
      agg_time_dimension: ds
    entities:
      - name: listing
        type: foreign
        expr: listing_id
    dimensions:
      - name: ds
        type: time
        type_params:
          time_granularity: day
      - name: is_instant
        type: categorical
    measures:
      - name: booking_count
        agg: count
        expr: booking_id
        create_metric: true

saved_queries:
  - name: instant_bookings
    query_params:
      metrics: [booking_count]
      group_by: ["Dimension('booking__is_instant')"]
""",
    )

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    sql = (tmp_path / "models" / "instant_bookings.sql").read_text()
    assert "is_instant AS booking__is_instant" in sql


def test_main_groups_a_time_dimension_without_grain_by_its_default(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        _SAVED_QUERY_PROJECT
        + """
  - name: daily_orders
    query_params:
      metrics: [order_count]
      group_by: ["TimeDimension('metric_time')", "Dimension('order__ordered_at')"]
      order_by: ["TimeDimension('metric_time', 'day')"]
""",
    )

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    sql = (tmp_path / "models" / "daily_orders.sql").read_text()
    assert "DATE_TRUNC('DAY', metric_time) AS metric_time__day" in sql
    assert "AS order__ordered_at__day" in sql
    assert "ORDER BY\n  metric_time__day" in sql


_ORDERS = """
  - name: orders
    model: ref('orders')
    defaults:
      agg_time_dimension: ordered_at
{keys}
    dimensions:
      - name: ordered_at
        type: time
        type_params:
          time_granularity: day
    measures:
      - name: order_count
        agg: count
        expr: order_id
        create_metric: true
"""
_ORDER_ITEMS = """
  - name: order_items
    model: ref('order_items')
    defaults:
      agg_time_dimension: ordered_at
    entities:
      - name: order_item
        type: primary
        expr: order_item_id
      - name: order
        type: foreign
        expr: order_id
    dimensions:
      - name: ordered_at
        type: time
        type_params:
          time_granularity: month
    measures:
      - name: item_count
        agg: count
        expr: order_item_id
        create_metric: true
"""


@pytest.mark.parametrize(
    "semantic_models",
    [
        # Only the primary entity's semantic model owns `order__ordered_at`, not one with a
        # foreign `order`, even if it comes first.
        _ORDER_ITEMS
        + _ORDERS.format(
            keys="    entities:\n      - name: order\n        type: primary\n        expr: order_id"
        ),
        # A semantic model's primary entity without a key.
        _ORDERS.format(keys="    primary_entity: order"),
    ],
)
def test_main_groups_a_time_dimension_by_its_primary_entitys_model_default(
    tmp_path: Path, semantic_models: str
) -> None:
    # arrange
    _write_project(
        tmp_path,
        f"""
semantic_models:{semantic_models}
saved_queries:
  - name: daily_orders
    query_params:
      metrics: [order_count]
      group_by: ["TimeDimension('order__ordered_at')"]
""",
    )

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    sql = (tmp_path / "models" / "daily_orders.sql").read_text()
    assert "AS order__ordered_at__day" in sql
    assert "DATE_TRUNC('DAY', " in sql


_MONTHLY_SEMANTICS = """
  - name: budgets
    model: ref('budgets')
    defaults:
      agg_time_dimension: budget_month
    entities:
      - name: budget
        type: primary
        expr: budget_id
    dimensions:
      - name: budget_month
        type: time
        type_params:
          time_granularity: month
    measures:
      - name: budget_total
        agg: sum
        expr: amount
        create_metric: true

metrics:
  - name: monthly_order_count
    type: simple
    time_granularity: month
    type_params:
      measure: order_count
  - name: orders_per_budget
    type: ratio
    type_params:
      numerator: order_count
      denominator: budget_total

saved_queries:
"""


@pytest.mark.parametrize(
    "metrics",
    [
        # Its aggregation time dimension is monthly.
        "[budget_total]",
        # The coarsest of its metrics' defaults.
        "[order_count, budget_total]",
        # Its own default.
        "[monthly_order_count]",
        # Its inputs' aggregation time dimensions.
        "[orders_per_budget]",
    ],
)
def test_main_groups_metric_time_without_grain_by_its_metrics_default(
    tmp_path: Path, metrics: str
) -> None:
    # arrange
    _write_project(
        tmp_path,
        _SAVED_QUERY_PROJECT.replace("\nsaved_queries:\n", _MONTHLY_SEMANTICS)
        + f"""
  - name: monthly_metrics
    query_params:
      metrics: {metrics}
      group_by: ["TimeDimension('metric_time')"]
      order_by: ["TimeDimension('metric_time', 'month')"]
""",
    )

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    sql = (tmp_path / "models" / "monthly_metrics.sql").read_text()
    assert "DATE_TRUNC('MONTH', metric_time) AS metric_time__month" in sql
    assert "ORDER BY\n  metric_time__month" in sql


_CUMULATIVE_SEMANTICS = """
models:
  - name: metricflow_time_spine
    time_spine:
      standard_granularity_column: date_day
    columns:
      - name: date_day
        granularity: day

metrics:
  - name: weekly_orders
    type: cumulative
    type_params:
      measure: order_count
      cumulative_type_params:
        window: 7 days
  - name: weekly_orders_doubled
    type: derived
    type_params:
      expr: weekly_orders * 2
      metrics:
        - name: weekly_orders

saved_queries:
"""


@pytest.mark.parametrize("metric", ["weekly_orders", "weekly_orders_doubled"])
def test_main_fills_metric_time_of_a_cumulative_metric_from_the_time_spine(
    tmp_path: Path, metric: str
) -> None:
    # arrange
    _write_project(
        tmp_path,
        _SAVED_QUERY_PROJECT.replace("\nsaved_queries:\n", _CUMULATIVE_SEMANTICS)
        + f"""
  - name: weekly
    query_params:
      metrics: [{metric}]
      group_by: ["TimeDimension('metric_time', 'week')"]
      order_by: ["Metric('{metric}').descending(True)", "TimeDimension('metric_time', 'week')"]
      limit: 10
""",
    )

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    sql = (tmp_path / "models" / "weekly.sql").read_text()
    assert (
        "ORDER BY\n"
        "  metric_time__week WITH FILL FROM (\n"
        "    SELECT DISTINCT\n"
        "      DATE_TRUNC('WEEK', date_day)\n"
        "    FROM legacy.time_spine__day\n"
        "  ),\n"
        f"  {metric} DESC\n"
        "LIMIT 10\n"
    ) in sql
    documents = [
        YAML(typ="safe").load(path.read_text())
        for path in (tmp_path / "models" / "legacy_v2.yml", tmp_path / "models" / "schema.yml")
    ]
    _validate_fragment([d for d in documents if "knowledge" in d], (sql,), shared=False)


def test_main_skips_a_saved_query_whose_schema_file_exists(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # arrange
    _write_project(
        tmp_path,
        _SAVED_QUERY_PROJECT
        + """
  - name: order_totals
    query_params:
      metrics: [order_count]
""",
    )
    order_totals = tmp_path / "models" / "order_totals.yml"
    order_totals.write_text("version: 2\n")

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    assert order_totals.read_text() == "version: 2\n"
    assert not (tmp_path / "models" / "order_totals.sql").exists()
    schema = tmp_path / "models" / "schema.yml"
    assert (
        f"Not converted, and removed: {schema}: saved query 'order_totals': `{order_totals}` exists"
    ) in capsys.readouterr().out


def test_main_warns_of_saved_queries_it_cannot_convert(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # arrange
    _write_project(
        tmp_path,
        _SAVED_QUERY_PROJECT
        + """
  - name: unknown_metric
    query_params:
      metrics: [revenue]
  - name: unknown_dimension
    query_params:
      metrics: [order_count]
      group_by: ["Dimension('customer__region')"]
  - name: metric_filter
    query_params:
      metrics: [order_count]
      where: "{{ Metric('order_count', group_by=['order']) }} > 1"
""",
    )

    # act
    legacy_yaml.main([str(tmp_path), "models/legacy_v2.yml", "--dialect", DIALECT])

    # assert
    assert sorted(path.name for path in (tmp_path / "models").glob("*.sql")) == []
    out = capsys.readouterr().out
    assert "saved query 'unknown_metric': its metric 'revenue' isn't converted" in out
    assert (
        "saved query 'unknown_dimension': its `customer__region` isn't reachable from the "
        "constellation"
    ) in out
    assert "saved query 'metric_filter': filters on metrics aren't converted" in out


def test_main_refuses_a_project_without_v1_yaml(tmp_path: Path) -> None:
    # arrange
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: shop\n")
    (project / "models" / "schema.yml").write_text("version: 2\n\nmodels:\n  - name: orders\n")

    # act
    with pytest.raises(SystemExit) as raised:
        legacy_yaml.main([str(project), str(project / "legacy_v2.yml"), "--dialect", DIALECT])

    # assert
    assert str(raised.value) == f"`{project}` declares no MetricFlow v1 YAML"


def test_read_project_skips_what_dbtignore_ignores(tmp_path: Path) -> None:
    # arrange
    _write_project(
        tmp_path,
        """
semantic_models:
  - name: orders
    model: ref('orders')
    entities:
      - name: order
        type: primary
        expr: order_id
""",
    )
    (tmp_path / ".dbtignore").write_text("models/scratch/\n**/metricflow_time_spine.sql\n")
    (tmp_path / "models" / "scratch").mkdir()
    (tmp_path / "models" / "scratch" / "schema.yml").write_text(
        """
semantic_models:
  - name: drafts
    model: ref('drafts')
"""
    )
    (tmp_path / "models" / "metricflow_time_spine.sql").write_text("SELECT 1 AS date_day")

    # act
    project = legacy_yaml.read_project(tmp_path)

    # assert
    assert [model["name"] for model in project.manifest["semantic_models"]] == ["orders"]
    assert project.files == (tmp_path / "models" / "schema.yml",)
    configuration = project.manifest["project_configuration"]
    assert configuration["time_spine_table_configurations"] == []


def test_main_refuses_an_output_dbtignore_ignores(tmp_path: Path) -> None:
    # arrange
    project = tmp_path / "project"
    shutil.copytree(PROJECT, project)
    (project / ".dbtignore").write_text("legacy_*.yml\n")
    output = project / "models" / "legacy_v2.yml"
    before = _get_file_states(project)

    # act
    with pytest.raises(SystemExit) as raised:
        legacy_yaml.main([str(project), str(output), "--dialect", DIALECT])

    # assert
    assert str(raised.value) == f"`{project}`'s `.dbtignore` ignores `{output}`"
    assert _get_file_states(project) == before


def test_render_schema_file_keeps_strings_as_dbt_reads_them() -> None:
    # arrange
    fragment = {
        "schema_version": "v1",
        "bundle": "shop",
        "dialect": DIALECT,
        "datasets": [
            {
                "name": "legacy.orders",
                "source": {"location": "{{ ref('orders') }}", "columns": [{"name": "on"}]},
                "calculations": [{"name": "msr_jinja", "expr": "SUM({{ amount }})"}],
            }
        ],
        "entities": [{"name": "legacy.order", "sources": [{"dataset": "orders", "on": "yes"}]}],
    }

    # act
    text = legacy_yaml.render_schema_file(fragment)

    # assert
    yaml = YAML(typ="safe")
    yaml.version = (1, 1)
    document = yaml.load(text)
    assert document == {
        "version": 2,
        "knowledge": {
            "datasets": [
                {
                    "name": "legacy.orders",
                    "source": {"location": "{{ ref('orders') }}", "columns": [{"name": "on"}]},
                    "calculations": [
                        {"name": "msr_jinja", "expr": "{% raw %}SUM({{ amount }}){% endraw %}"}
                    ],
                }
            ],
            "entities": [{"name": "legacy.order", "sources": [{"dataset": "orders", "on": "yes"}]}],
        },
    }


def _write_project(directory: Path, schema: str) -> None:
    (directory / "dbt_project.yml").write_text("name: shop\nprofile: shop\n")
    (directory / "models").mkdir()
    (directory / "models" / "schema.yml").write_text(schema)


def _get_file_states(directory: Path) -> dict[Path, tuple[bytes, int]]:
    """Returns each file's bytes and modification time, by path."""
    return {
        path: (path.read_bytes(), path.stat().st_mtime_ns)
        for path in sorted(directory.rglob("*"))
        if path.is_file()
    }


def _validate_fragment(
    documents: list[dict[str, Any]], queries: tuple[str, ...] = (), *, shared: bool = True
) -> None:
    """
    Checks the schema files' objects are valid fragments that each of `queries`, and of `QUERIES`
    if `shared`, compiles on.
    """
    # A `ref('<model>')` source reads the model's documented columns, as dbt-metricflow-sql does.
    model_columns = {
        model["name"]: [{"name": column["name"]} for column in model.get("columns") or []]
        for document in documents
        for model in document.get("models") or []
    }
    objects = []
    for document in documents:
        knowledge = _replace_refs(_resolve_ref_sources(document["knowledge"], model_columns))
        fragment = {"schema_version": "v1", "bundle": "shop", "dialect": DIALECT, **knowledge}
        msgspec.convert(fragment, Fragment)
        objects.extend(Loader().load_dict(fragment))
    registry = names.registry()
    registry.apply(Batch([Insert(o) for o in objects]))
    compiler = Compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}),
        catalog="metrics",
        db="public",
        input_dialect=DIALECT,
        output_dialect=DIALECT,
    )
    for query in (*(QUERIES if shared else ()), *queries):
        compiler.compile(query)


def _resolve_ref_sources(
    knowledge: dict[str, Any], model_columns: dict[str, list[dict[str, str]]]
) -> dict[str, Any]:
    """
    Returns `knowledge` with each dataset's `ref('<model>')` source as the model's table and
    columns.

    `model_columns` is: model's name -> its documented columns.
    """
    datasets = []
    for dataset in knowledge.get("datasets", ()):
        model = legacy_yaml._get_local_model("{{ " + str(dataset.get("source")) + " }}")  # noqa: SLF001
        if isinstance(dataset.get("source"), str) and model is not None:
            source = {"location": f"{{{{ ref('{model}') }}}}", "columns": model_columns[model]}
            datasets.append({**dataset, "source": source})
        else:
            datasets.append(dataset)
    return {**knowledge, "datasets": datasets} if "datasets" in knowledge else knowledge


def _replace_refs(value: Any) -> Any:
    """Returns `value` with each `{{ ref('x') }}` as the table `shop.x`, as dbt would render it."""
    if isinstance(value, dict):
        return {key: _replace_refs(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_replace_refs(item) for item in value]
    if isinstance(value, str):
        return _REF.sub(r"shop.\1", value)
    return value
