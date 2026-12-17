from __future__ import annotations

import pytest
from sqlglot import exp, parse_one

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.compiler import PLANNER_RULES, Compiler
from metricflow_sql.compiler.rules.nest_dependent_projections import nest_dependent_projections
from metricflow_sql.compiler.rules.nest_windows import nest_windows
from metricflow_sql.testing.compiler_fixtures import SchemaCatalog


def _nest(sql: str) -> str:
    """The SQL the rule produces, generated the way a compiler case records its output."""
    return nest_dependent_projections(parse_one(sql, read="trino"), "bigquery").sql(
        dialect="duckdb", pretty=True, identify=True
    )


def test_a_grouping_by_a_constant_is_left_as_it_is() -> None:
    sql = "SELECT 'x' AS k, UPPER('x') AS u, COUNT(*) AS c FROM t GROUP BY 'x'"

    assert _nest(sql) == parse_one(sql, read="trino").sql(
        dialect="duckdb", pretty=True, identify=True
    )


def test_the_rule_runs_after_the_window_rule() -> None:
    rules = list(PLANNER_RULES)

    assert rules[rules.index(nest_windows) + 1] is nest_dependent_projections


def test_a_projection_over_a_grouped_expression_is_computed_after_the_grouping() -> None:
    assert _nest(
        "SELECT t.status AS status, DATE_TRUNC('month', t.ts) AS m, COUNT(*) AS c,"
        " DATE_FORMAT(DATE_TRUNC('month', t.ts), '%Y-%m') AS label"
        " FROM t GROUP BY DATE_TRUNC('month', t.ts), t.status"
    ) == (
        "SELECT\n"
        '  "aggregated"."status" AS "status",\n'
        '  "aggregated"."m" AS "m",\n'
        '  "aggregated"."c" AS "c",\n'
        '  STRFTIME("aggregated"."m", \'%Y-%m\') AS "label"\n'
        "FROM (\n"
        "  SELECT\n"
        '    "t"."status" AS "status",\n'
        '    DATE_TRUNC(\'MONTH\', "t"."ts") AS "m",\n'
        '    COUNT(*) AS "c"\n'
        '  FROM "t"\n'
        "  GROUP BY\n"
        '    DATE_TRUNC(\'MONTH\', "t"."ts"),\n'
        '    "t"."status"\n'
        ') AS "aggregated"'
    )


def test_a_projection_mixing_a_grouped_expression_with_an_aggregate_is_computed_after() -> None:
    sql = _nest(
        "SELECT DATE_TRUNC('month', t.ts) AS m,"
        " CONCAT(CAST(DATE_TRUNC('month', t.ts) AS VARCHAR), CAST(COUNT(*) AS VARCHAR)) AS label"
        " FROM t GROUP BY DATE_TRUNC('month', t.ts)"
    )

    select = parse_one(sql, read="duckdb")
    derived = select.args["from_"].this
    assert isinstance(derived, exp.Subquery)
    assert derived.alias == "aggregated"
    # The aggregate is computed inside the derived table ...
    assert [projection.sql(dialect="duckdb") for projection in derived.this.expressions] == [
        'DATE_TRUNC(\'MONTH\', "t"."ts") AS "m"',
        'COUNT(*) AS "_agg_1"',
    ]
    # ... and the grouping isn't repeated outside it.
    assert select.args.get("group") is None


@pytest.mark.parametrize(
    "aggregates",
    ["SUM(RANDOM()) AS a", "SUM(UNKNOWN_FUNCTION()) AS a, SUM(UNKNOWN_FUNCTION()) AS b"],
)
def test_a_volatile_aggregate_is_left_as_it_is(aggregates: str) -> None:
    sql = f"SELECT ABS(t.x) AS k, -ABS(t.x) AS l, {aggregates} FROM t GROUP BY ABS(t.x)"

    assert _nest(sql) == parse_one(sql, read="trino").sql(
        dialect="duckdb", pretty=True, identify=True
    )


def test_a_volatile_aggregate_beside_a_window_is_left_as_it_is() -> None:
    sql = (
        "SELECT ABS(t.x) AS k, -ABS(t.x) AS l, SUM(RANDOM()) AS a, SUM(RANDOM()) AS b,"
        " ROW_NUMBER() OVER (ORDER BY ABS(t.x)) AS r FROM t GROUP BY ABS(t.x)"
    )
    expression = parse_one(sql, read="trino")
    expected = expression.sql(dialect="duckdb", pretty=True, identify=True)

    nested = nest_dependent_projections(nest_windows(expression), "bigquery")

    assert nested.sql(dialect="duckdb", pretty=True, identify=True) == expected


def test_a_subquery_aggregating_the_selects_columns_is_left_as_it_is() -> None:
    # BigQuery sums `t.x` over `u`'s rows, so the sum can't move into the grouping.
    sql = (
        "SELECT t.x AS x, ABS(t.y) AS k, -ABS(t.y) AS l, (SELECT SUM(t.x) FROM u) AS s"
        " FROM t GROUP BY t.x, t.y, ABS(t.y)"
    )

    assert _nest(sql) == parse_one(sql, read="trino").sql(
        dialect="duckdb", pretty=True, identify=True
    )


def test_a_projection_over_a_bare_grouped_column_is_left_as_it_is() -> None:
    sql = "SELECT t.status AS s, UPPER(t.status) AS u FROM t GROUP BY t.status"

    assert _nest(sql) == parse_one(sql, read="trino").sql(
        dialect="duckdb", pretty=True, identify=True
    )


def test_a_grouped_expression_inside_an_aggregate_or_a_subquery_does_not_count() -> None:
    for sql in (
        "SELECT DATE_TRUNC('month', t.ts) AS m,"
        " SUM(EXTRACT(YEAR FROM DATE_TRUNC('month', t.ts))) AS s"
        " FROM t GROUP BY DATE_TRUNC('month', t.ts)",
        "SELECT DATE_TRUNC('month', t.ts) AS m,"
        " (SELECT MAX(EXTRACT(YEAR FROM DATE_TRUNC('month', t.ts)))) AS s"
        " FROM t GROUP BY DATE_TRUNC('month', t.ts)",
        "SELECT DATE_TRUNC('month', t.ts) AS m,"
        " (SELECT EXTRACT(YEAR FROM DATE_TRUNC('month', t.ts))) AS s"
        " FROM t GROUP BY DATE_TRUNC('month', t.ts)",
    ):
        assert _nest(sql) == parse_one(sql, read="trino").sql(
            dialect="duckdb", pretty=True, identify=True
        )


def test_a_select_without_explicit_keys_is_left_as_it_is() -> None:
    for sql in (
        "SELECT DATE_TRUNC('month', t.ts) AS m, UPPER(CAST(DATE_TRUNC('month', t.ts) AS VARCHAR)) AS u"
        " FROM t",
        "SELECT DATE_TRUNC('month', t.ts) AS m, UPPER(CAST(DATE_TRUNC('month', t.ts) AS VARCHAR)) AS u"
        " FROM t GROUP BY ALL",
        # A derived table of keys and aggregates can't reproduce what the star reads.
        "SELECT t.*, DATE_FORMAT(DATE_TRUNC('month', t.ts), '%Y-%m') AS label"
        " FROM t GROUP BY DATE_TRUNC('month', t.ts)",
        "SELECT *, DATE_FORMAT(DATE_TRUNC('month', t.ts), '%Y-%m') AS label"
        " FROM t GROUP BY DATE_TRUNC('month', t.ts)",
    ):
        assert _nest(sql) == parse_one(sql, read="trino").sql(
            dialect="duckdb", pretty=True, identify=True
        )


def test_grouping_constructs_and_group_by_all_are_left_as_written() -> None:
    for group in (
        "ROLLUP(DATE_TRUNC('month', t.ts))",
        "CUBE(DATE_TRUNC('month', t.ts))",
        "GROUPING SETS ((DATE_TRUNC('month', t.ts)))",
        "t.status, ROLLUP(DATE_TRUNC('month', t.ts))",
        "ALL",
        "ALL t.status, DATE_TRUNC('month', t.ts)",
    ):
        sql = (
            "SELECT t.status AS status, DATE_TRUNC('month', t.ts) AS m, COUNT(*) AS c,"
            " DATE_FORMAT(DATE_TRUNC('month', t.ts), '%Y-%m') AS label"
            f" FROM t GROUP BY {group}"
        )

        assert _nest(sql) == parse_one(sql, read="trino").sql(
            dialect="duckdb", pretty=True, identify=True
        ), group


def test_a_rollup_normalized_to_grouping_sets_is_left_as_written() -> None:
    expression = parse_one(
        "SELECT t.status AS status, DATE_TRUNC('month', t.ts) AS m, COUNT(*) AS c,"
        " DATE_FORMAT(DATE_TRUNC('month', t.ts), '%Y-%m') AS label"
        " FROM t GROUP BY t.status, ROLLUP(DATE_TRUNC('month', t.ts))",
        read="trino",
    )
    group = expression.args["group"]
    assert isinstance(group, exp.Group)
    rollup = group.expressions[1]
    assert isinstance(rollup, exp.Rollup)
    # A one-key ROLLUP reaches the rule as the grouping set it stands for.
    group.set(
        "expressions",
        [
            group.expressions[0].copy(),
            exp.GroupingSets(expressions=[exp.tuple_(rollup.expressions[0].copy())]),
        ],
    )
    expected = expression.copy().sql(dialect="duckdb", pretty=True, identify=True)

    assert "GROUPING SETS" in expected
    assert (
        nest_dependent_projections(expression, "bigquery").sql(
            dialect="duckdb", pretty=True, identify=True
        )
        == expected
    )


# The query a BI client sends for a month time frame, grouping by the select items' positions.
OMNI_SQL = """SELECT CAST(DATE_TRUNC('MONTH', "created_at") AS TIMESTAMP(0)) AS "inventory_items__lookup_id.created_at[month]__raw",
       "product_brand" AS "inventory_items__lookup_id.product_brand",
       COUNT(*) AS "inventory_items__lookup_id.count",
       FORMAT_DATETIME(CAST(DATE_TRUNC('MONTH', "created_at") AS TIMESTAMP(0)), 'y-MM') AS "inventory_items__lookup_id.created_at[month]"
FROM "inventory_items__lookup_id" AS "sample_sigma_demo__inventory_items__lookup_id"
GROUP BY {group}
ORDER BY 1 NULLS FIRST
LIMIT 1000"""


def _compile_omni(group: str, output_dialect: str = "bigquery") -> str:
    """Omni's month query, by default as BigQuery SQL, over a table shaped like the one it reads."""
    return (
        Compiler(
            cluster=Cluster(
                {
                    "sample": SchemaCatalog(
                        {"inventory_items__lookup_id": ("created_at", "product_brand")}
                    )
                }
            ),
            catalog="sample",
            db="sigma_demo",
            input_dialect="trino",
            output_dialect=output_dialect,
        )
        .compile(OMNI_SQL.format(group=group))
        .out_sql
    )


def test_a_time_frame_label_grouped_by_position_is_computed_after_the_grouping_on_bigquery() -> (
    None
):
    assert (
        _compile_omni("1, 2")
        == """\
SELECT
  `sample_sigma_demo__inventory_items__lookup_id`.`inventory_items__lookup_id.created_at[month]__raw` AS `inventory_items__lookup_id.created_at[month]__raw`,
  `sample_sigma_demo__inventory_items__lookup_id`.`inventory_items__lookup_id.product_brand` AS `inventory_items__lookup_id.product_brand`,
  `sample_sigma_demo__inventory_items__lookup_id`.`inventory_items__lookup_id.count` AS `inventory_items__lookup_id.count`,
  `sample_sigma_demo__inventory_items__lookup_id`.`inventory_items__lookup_id.created_at[month]` AS `inventory_items__lookup_id.created_at[month]`
FROM (
  SELECT
    `aggregated`.`inventory_items__lookup_id.created_at[month]__raw` AS `inventory_items__lookup_id.created_at[month]__raw`,
    `aggregated`.`product_brand` AS `inventory_items__lookup_id.product_brand`,
    `aggregated`.`inventory_items__lookup_id.count` AS `inventory_items__lookup_id.count`,
    FORMAT_DATE('%-Y-%m', `aggregated`.`inventory_items__lookup_id.created_at[month]__raw`) AS `inventory_items__lookup_id.created_at[month]`
  FROM (
    SELECT
      CAST(TIMESTAMP_TRUNC(`sample_sigma_demo__inventory_items__lookup_id`.`created_at`, MONTH) AS DATETIME) AS `inventory_items__lookup_id.created_at[month]__raw`,
      `sample_sigma_demo__inventory_items__lookup_id`.`product_brand` AS `product_brand`,
      COUNT(*) AS `inventory_items__lookup_id.count`
    FROM `sample`.`sigma_demo`.`inventory_items__lookup_id` AS `sample_sigma_demo__inventory_items__lookup_id`
    GROUP BY
      CAST(TIMESTAMP_TRUNC(`sample_sigma_demo__inventory_items__lookup_id`.`created_at`, MONTH) AS DATETIME),
      `sample_sigma_demo__inventory_items__lookup_id`.`product_brand`
  ) AS `aggregated`
) AS `sample_sigma_demo__inventory_items__lookup_id`
ORDER BY
  `inventory_items__lookup_id.created_at[month]__raw`
LIMIT 1000"""
    )


@pytest.mark.parametrize("group", ["1, 2", "2, 1"])
def test_a_time_frame_label_grouped_by_position_reads_the_key_from_the_grouping(
    group: str,
) -> None:
    select = parse_one(_compile_omni(group), read="bigquery")
    aggregated = next(
        subquery for subquery in select.find_all(exp.Subquery) if subquery.alias == "aggregated"
    )
    group_by = aggregated.this.args["group"]
    # The grouping holds the expressions the positions number, which is what the warehouse matches.
    assert not [node for node in group_by.find_all(exp.Literal) if node.is_int]
    assert "TIMESTAMP_TRUNC" in group_by.sql(dialect="bigquery")
    assert "product_brand" in group_by.sql(dialect="bigquery")
    outer = aggregated.find_ancestor(exp.Select)
    assert isinstance(outer, exp.Select)
    label = next(
        projection
        for projection in outer.expressions
        if projection.alias_or_name == "inventory_items__lookup_id.created_at[month]"
    )
    # The label reads the derived table's projection of the key, computed after the grouping.
    columns = list(label.find_all(exp.Column))
    assert len(columns) == 1
    assert columns[0].parts[0].name == "aggregated"


@pytest.mark.parametrize("output_dialect", ["duckdb", "snowflake", "trino", "databricks"])
def test_a_warehouse_that_accepts_the_label_is_left_as_it_is(output_dialect: str) -> None:
    assert "aggregated" not in _compile_omni("1, 2", output_dialect)
