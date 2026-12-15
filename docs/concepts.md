# Walkthrough of MetricFlow v2 Concepts

MetricFlow has a few core concepts:

| Concept                            | What it is                                                           |
|------------------------------------|----------------------------------------------------------------------|
| [Dataset](#1-datasets)             | Table, usually a dbt model                                           |
| [Calculation](#2-calculations)     | Named expression on a dataset, either scalar or aggregate            |
| [Relationship](#4-relationships)   | Named reference to another dataset, constellation, or entity         |
| [Constellation](#7-constellations) | Metrics across many datasets, joined on shared roles                 |
| [Entity](#9-entities)              | A business concept, e.g. a customer, composed of many datasets       |
| [Page](#10-pages)                  | A markdown document, with context that doesn't fit on any one object |

All of them are queried with MetricFlow SQL: standard SQL, plus a few
[extensions](sql_extensions.md), e.g. `AGG`, `PER` and `WITH FILL`.

This tutorial builds a MetricFlow v2 semantic layer on the
[Jaffle Shop](https://github.com/dbt-labs/jaffle-shop), one concept at a time.

---

## 1. Datasets

Datasets are essentially tables. They map 1-to-1 with the output of dbt models.

```yaml
# models/datasets/orders.yml
knowledge:
  datasets:
    - name: orders
      description: One row per order.
      source: ref('orders')
```

Or, inline on the model:

```yaml
models:
  - name: orders
    ...
    columns:
      - name: order_id
      - name: location_id
      - name: customer_id
      - name: order_total
      - name: ordered_at
    dataset: true
```

Datasets can be queried directly in MetricFlow SQL:

```sql
SELECT
  CAST(ordered_at AS DATE) AS order_date,
  COUNT(*) AS orders,
  SUM(order_total) AS order_total
FROM orders
GROUP BY 1
ORDER BY 1
LIMIT 3
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "orders"."order_date" AS "order_date",
  "orders"."orders" AS "orders",
  "orders"."order_total" AS "order_total"
FROM (
  SELECT
    CAST("orders"."ordered_at" AS DATE) AS "order_date",
    COUNT(*) AS "orders",
    SUM("orders"."order_total") AS "order_total"
  FROM "jaffle"."main"."orders" AS "orders"
  GROUP BY
    CAST("orders"."ordered_at" AS DATE)
) AS "orders"
ORDER BY
  "order_date"
LIMIT 3
```

</details>

| order_date | orders | order_total |
| --- | --- | --- |
| 2024-09-01 | 56 | 498.15 |
| 2024-09-02 | 61 | 549.05 |
| 2024-09-03 | 20 | 339.16 |

---

## 2. Calculations

Calculations are composable expressions. They aren't materialized by the model.

```yaml
# models/datasets/orders.yml
knowledge:
  datasets:
    - name: orders
      ...
      calculations:
        - name: is_large_order
          description: Orders of $20 or more.
          expr: order_total >= 20

        - name: order_size
          expr: CASE WHEN is_large_order THEN 'large' ELSE 'small' END
```

Calculations can be queried like columns:

```sql
SELECT
  order_size,
  COUNT(*) AS orders,
  SUM(order_total) AS order_total
FROM orders
GROUP BY order_size
ORDER BY order_size
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "orders"."order_size" AS "order_size",
  "orders"."orders" AS "orders",
  "orders"."order_total" AS "order_total"
FROM (
  SELECT
    CASE WHEN "orders"."order_total" >= 20 THEN 'large' ELSE 'small' END AS "order_size",
    COUNT(*) AS "orders",
    SUM("orders"."order_total") AS "order_total"
  FROM "jaffle"."main"."orders" AS "orders"
  GROUP BY
    CASE WHEN "orders"."order_total" >= 20 THEN 'large' ELSE 'small' END
) AS "orders"
ORDER BY
  "order_size"
```

</details>

| order_size | orders | order_total |
| --- | --- | --- |
| large | 7219 | 253367.15 |
| small | 54729 | 418058.22 |

---

## 3. Aggregate calculations

Calculations can contain aggregate expressions:

```yaml
# models/datasets/orders.yml
knowledge:
  datasets:
    - name: orders
      ...
      calculations:
        ...

        - name: order_count
          expr: COUNT(*)

        - name: order_total_amount
          description: Sum of order totals, including tax.
          expr: SUM(order_total)

        - name: large_order_count
          expr: COUNT(*) FILTER (WHERE is_large_order)

        - name: large_order_share
          expr: AGG(large_order_count) / AGG(order_count)
```

Query aggregate calculations with `AGG`:

```sql
SELECT
  DATE_TRUNC('month', ordered_at) AS month,
  AGG(order_count),
  AGG(large_order_share),
  AGG(order_count) FILTER (WHERE customer_order_number = 1) AS first_orders
FROM orders
GROUP BY ALL
ORDER BY month
LIMIT 3
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "orders"."month" AS "month",
  "orders"."order_count" AS "order_count",
  "orders"."large_order_share" AS "large_order_share",
  "orders"."first_orders" AS "first_orders"
FROM (
  SELECT
    DATE_TRUNC('MONTH', "orders"."ordered_at") AS "month",
    COUNT(*) AS "order_count",
    COUNT(*) FILTER(WHERE
      "orders"."order_total" >= 20) / COUNT(*) AS "large_order_share",
    COUNT(*) FILTER(WHERE
      "orders"."customer_order_number" = 1) AS "first_orders"
  FROM "jaffle"."main"."orders" AS "orders"
  GROUP BY
    DATE_TRUNC('MONTH', "orders"."ordered_at")
) AS "orders"
ORDER BY
  "month"
LIMIT 3
```

</details>

| month | order_count | large_order_share | first_orders |
| --- | --- | --- | --- |
| 2024-09-01 | 1497 | 0.1229 | 161 |
| 2024-10-01 | 1698 | 0.1437 | 12 |
| 2024-11-01 | 2262 | 0.134 | 56 |

---

## 4. Relationships

Relationships are named references to another table.

```yaml
# models/datasets/orders.yml
knowledge:
  datasets:
    - name: orders
      ...
      primary_key: [order_id]
      relationships:
        - name: customer
          target: customers
          key: [{ name: customer_id, expr: customer_id }]
          
        - name: location
          target: locations
          key: [{ name: location_id, expr: location_id }]
          
        - name: ordered_on
          target: calendar
          key: [{ name: date_day, expr: CAST(ordered_at AS DATE) }]
          always_matches: true
```

If the relationship maps to a primary or unique key in the target, it is a many-to-one relationship.

`always_matches: true` tells the compiler it can assume referential integrity, which enables some query optimizations.

Here are all the datasets targeted above:

```yaml
# models/datasets/customers.yml
knowledge:
  datasets:
    - name: customers
      description: One row per customer.
      source: ref('customers')
      primary_key: [customer_id]
      calculations:
        - name: customer_count
          expr: COUNT(*)
```

```yaml
# models/datasets/locations.yml
knowledge:
  datasets:
    - name: locations
      description: One row per shop.
      source: ref('locations')
      primary_key: [location_id]
```

```yaml
# models/datasets/calendar.yml
knowledge:
  datasets:
    - name: calendar
      description: One row per calendar day.
      source: ref('metricflow_time_spine')
      primary_key: [date_day]
      calculations:
        - name: week
          expr: DATE_TRUNC('week', date_day)
        - name: month
          expr: DATE_TRUNC('month', date_day)
        ...
```

The relationship can be traversed using STRUCT syntax:

```sql
SELECT
  location.location_name,
  AGG(order_count),
  AGG(order_total_amount)
FROM orders
GROUP BY ALL
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "location"."location_name" AS "location_name",
  COUNT(*) AS "order_count",
  SUM("orders"."order_total") AS "order_total_amount"
FROM "jaffle"."main"."orders" AS "orders"
LEFT JOIN "jaffle"."main"."locations" AS "location"
  ON "location"."location_id" = "orders"."location_id"
GROUP BY
  "location"."location_name"
```

</details>

| location_name | order_count | order_total_amount |
| --- | --- | --- |
| Philadelphia | 39931 | 450969.65 |
| Brooklyn | 22017 | 220455.72 |

Relationships chain. Here's another dataset with relationships:

```yaml
# models/datasets/order_items.yml
knowledge:
  datasets:
    - name: order_items
      description: One row per line item of an order.
      source: ref('order_items')
      primary_key: [order_item_id]
      relationships:
        - name: order
          target: orders
          key: [{ name: order_id, expr: order_id }]
          always_matches: true

        - name: ordered_on
          target: calendar
          key: [{ name: date_day, expr: CAST(ordered_at AS DATE) }]
          always_matches: true

      calculations:
        - name: revenue
          description: Sum of menu prices, before tax.
          expr: SUM(product_price)
```

Relationships can be traversed to an arbitrary depth using the same STRUCT syntax:

```sql
SELECT
  order.location.location_name,
  order.customer.customer_type,
  AGG(revenue)
FROM order_items
GROUP BY ALL
ORDER BY 1, 2
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "order_items"."location_name" AS "location_name",
  "order_items"."customer_type" AS "customer_type",
  "order_items"."revenue" AS "revenue"
FROM (
  SELECT
    "order_location"."location_name" AS "location_name",
    "order_customer"."customer_type" AS "customer_type",
    SUM("order_items"."product_price") AS "revenue"
  FROM "jaffle"."main"."order_items" AS "order_items"
  LEFT JOIN "jaffle"."main"."orders" AS "order"
    ON "order"."order_id" = "order_items"."order_id"
  LEFT JOIN "jaffle"."main"."locations" AS "order_location"
    ON "order_location"."location_id" = "order"."location_id"
  LEFT JOIN "jaffle"."main"."customers" AS "order_customer"
    ON "order_customer"."customer_id" = "order"."customer_id"
  GROUP BY
    "order_location"."location_name",
    "order_customer"."customer_type"
) AS "order_items"
ORDER BY
  "location_name",
  "customer_type"
```

</details>

| location_name | customer_type | revenue |
| --- | --- | --- |
| Brooklyn | new | 103.00 |
| Brooklyn | returning | 211874.00 |
| Philadelphia | new | 6.00 |
| Philadelphia | returning | 425461.00 |

---

## 5. One-to-many relationships

A relationship whose key doesn't cover the target's whole primary key is **one-to-many**.

```yaml
# models/datasets/orders.yml
knowledge:
  datasets:
    - name: orders
      ...
      relationships:
        ...
        # One-to-many: `order_id` is only part of order_items' primary key.
        - name: items
          target: order_items
          key: [{ name: order_id, expr: order_id }]
```

Calculations can be aggregated through one-to-many relationships, and the compiler uses fanout protection to avoid double counting.

```sql
SELECT
  location.location_name,
  AGG(order_count),
  AGG(order_total_amount),
  AGG(items.revenue)
FROM orders
GROUP BY ALL
ORDER BY 1
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "orders"."location_name" AS "location_name",
  "orders"."order_count" AS "order_count",
  "orders"."order_total_amount" AS "order_total_amount",
  "orders"."revenue" AS "revenue"
FROM (
  SELECT
    "grouped"."location_name" AS "location_name",
    COUNT("grouped"."order_count") FILTER(WHERE
      "grouped"."_group_id" = 1) AS "order_count",
    SUM("grouped"."order_total_amount") FILTER(WHERE
      "grouped"."_group_id" = 1) AS "order_total_amount",
    SUM("grouped"."revenue") FILTER(WHERE
      "grouped"."_group_id" = 2) AS "revenue"
  FROM (
    SELECT
      "location"."location_name" AS "location_name",
      ANY_VALUE("orders"."order_id") AS "order_count",
      ANY_VALUE("orders"."order_total") AS "order_total_amount",
      ANY_VALUE("items"."product_price") AS "revenue",
      GROUPING("orders"."order_id") * 2 + GROUPING("items"."order_item_id") AS "_group_id"
    FROM "jaffle"."main"."orders" AS "orders"
    LEFT JOIN "jaffle"."main"."locations" AS "location"
      ON "location"."location_id" = "orders"."location_id"
    LEFT JOIN "jaffle"."main"."order_items" AS "items"
      ON "items"."order_id" = "orders"."order_id"
    GROUP BY
      GROUPING SETS (
        ("location"."location_name", "orders"."order_id"),
        ("location"."location_name", "items"."order_item_id")
      )
  ) AS "grouped"
  GROUP BY
    "grouped"."location_name"
) AS "orders"
ORDER BY
  "location_name"
```

</details>

| location_name | order_count | order_total_amount | revenue |
| --- | --- | --- | --- |
| Brooklyn | 22017 | 220455.72 | 211977.00 |
| Philadelphia | 39931 | 450969.65 | 425467.00 |

---

## 6. Complex metrics

Running totals, growth, and averages of totals don't fit in a single aggregate. In plain SQL each
needs a window or a subquery, rewritten for every grain. 

MetricFlow SQL has some extensions to support more complex aggregations in a single expression:

- `OVER`: window functions over `AGG`.
- `PER`: aggregate twice.
- `WITH FILL`: add missing rows, like days without sales, from a dataset like the calendar.

```yaml
# models/datasets/order_items.yml
knowledge:
  datasets:
    - name: order_items
      ...
      calculations:
        ...
        - name: cumulative_revenue
          description: Running total of revenue. Group by `ordered_on.month`.
          expr: >-
            SUM(AGG(revenue)) OVER (
              PARTITION BY EXCLUDING ordered_on.month
              ORDER BY ordered_on.month
              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
        - name: revenue_growth_mom
          description: Change in revenue from the previous month. Group by `ordered_on.month`.
          expr: >-
            AGG(revenue) / LAG(AGG(revenue)) OVER (
              PARTITION BY EXCLUDING ordered_on.month
              ORDER BY ordered_on.month
            ) - 1
        ...
        - name: avg_revenue_per_customer
          description: Revenue summed per customer, then averaged.
          expr: AVG(AGG(revenue) PER (order.customer))
        ...
        - name: avg_weekly_revenue
          description: Average revenue over trailing 7-day windows, counting days without sales as 0.
          expr: >-
            AVG(
              SUM(COALESCE(AGG(revenue), 0)) OVER (
                PARTITION BY EXCLUDING ordered_on.date_day
                ORDER BY ordered_on.date_day
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
              )
              PER (ordered_on.date_day WITH FILL)
            )
```

### `OVER`

A window over `AGG` runs after grouping. `PARTITION BY EXCLUDING ordered_on.month` partitions by
everything else the query groups by, so the same calculation grouped by shop too gives a running
total per shop.

```sql
SELECT
  ordered_on.month,
  AGG(revenue),
  AGG(cumulative_revenue),
  AGG(revenue_growth_mom)
FROM order_items
GROUP BY ALL
ORDER BY 1
LIMIT 4
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "order_items"."month" AS "month",
  "order_items"."revenue" AS "revenue",
  "order_items"."cumulative_revenue" AS "cumulative_revenue",
  "order_items"."revenue_growth_mom" AS "revenue_growth_mom"
FROM (
  SELECT
    "aggregated"."month" AS "month",
    "aggregated"."revenue" AS "revenue",
    SUM("aggregated"."revenue") OVER (ORDER BY "aggregated"."month" ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS "cumulative_revenue",
    "aggregated"."revenue" / LAG("aggregated"."revenue") OVER (ORDER BY "aggregated"."month") - 1 AS "revenue_growth_mom"
  FROM (
    SELECT
      DATE_TRUNC('MONTH', "ordered_on"."date_day") AS "month",
      SUM("order_items"."product_price") AS "revenue"
    FROM "jaffle"."main"."order_items" AS "order_items"
    LEFT JOIN "jaffle"."main"."metricflow_time_spine" AS "ordered_on"
      ON "ordered_on"."date_day" = CAST("order_items"."ordered_at" AS DATE)
    GROUP BY
      DATE_TRUNC('MONTH', "ordered_on"."date_day")
  ) AS "aggregated"
) AS "order_items"
ORDER BY
  "month"
LIMIT 4
```

</details>

| month | revenue | cumulative_revenue | revenue_growth_mom |
| --- | --- | --- | --- |
| 2024-09-01 | 15218.00 | 15218.00 | NULL |
| 2024-10-01 | 19422.00 | 34640.00 | 0.2763 |
| 2024-11-01 | 24135.00 | 58775.00 | 0.2427 |
| 2024-12-01 | 32166.00 | 90941.00 | 0.3328 |

### `PER`

`avg_revenue_per_customer` sums revenue per customer, then averages those sums. Any aggregate can
do the second step, like `MAX` for the top customer:

```sql
SELECT
  ordered_on.quarter,
  AGG(avg_revenue_per_customer),
  MAX(AGG(revenue) PER (order.customer)) AS top_customer_revenue
FROM order_items
GROUP BY ALL
ORDER BY 1
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "order_items"."quarter" AS "quarter",
  "order_items"."avg_revenue_per_customer" AS "avg_revenue_per_customer",
  "order_items"."top_customer_revenue" AS "top_customer_revenue"
FROM (
  SELECT
    "grouped"."quarter" AS "quarter",
    AVG("grouped"."avg_revenue_per_customer") AS "avg_revenue_per_customer",
    MAX("grouped"."avg_revenue_per_customer") AS "top_customer_revenue"
  FROM (
    SELECT
      DATE_TRUNC('QUARTER', "ordered_on"."date_day") AS "quarter",
      SUM("order_items"."product_price") AS "avg_revenue_per_customer"
    FROM "jaffle"."main"."order_items" AS "order_items"
    LEFT JOIN "jaffle"."main"."metricflow_time_spine" AS "ordered_on"
      ON "ordered_on"."date_day" = CAST("order_items"."ordered_at" AS DATE)
    LEFT JOIN "jaffle"."main"."orders" AS "order"
      ON "order"."order_id" = "order_items"."order_id"
    GROUP BY
      DATE_TRUNC('QUARTER', "ordered_on"."date_day"),
      "order"."customer_id"
  ) AS "grouped"
  GROUP BY
    "grouped"."quarter"
) AS "order_items"
ORDER BY
  "quarter"
```

</details>

| quarter | avg_revenue_per_customer | top_customer_revenue |
| --- | --- | --- |
| 2024-07-01 | 94.5217 | 286.00 |
| 2024-10-01 | 272.3849 | 1320.00 |
| 2025-01-01 | 223.5958 | 1147.00 |
| 2025-04-01 | 286.8366 | 869.00 |
| 2025-07-01 | 219.4383 | 882.00 |

### `WITH FILL`

A window counts rows, not days. The krautback (`JAF-003`) didn't sell on September 26 or 29, so a 3-row
window silently covers more than 3 days:

```sql
SELECT
  ordered_on.date_day,
  AGG(revenue),
  SUM(AGG(revenue)) OVER (
    ORDER BY ordered_on.date_day
    ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
  ) AS revenue_3d
FROM order_items
WHERE product_id = 'JAF-003' -- the krautback
  AND ordered_on.date_day BETWEEN DATE '2024-09-23' AND DATE '2024-09-30'
GROUP BY ALL
ORDER BY ordered_on.date_day
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "order_items"."date_day" AS "date_day",
  "order_items"."revenue" AS "revenue",
  "order_items"."revenue_3d" AS "revenue_3d"
FROM (
  SELECT
    "aggregated"."date_day" AS "date_day",
    "aggregated"."revenue" AS "revenue",
    SUM("aggregated"."revenue") OVER (ORDER BY "aggregated"."date_day" ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS "revenue_3d"
  FROM (
    SELECT
      CAST("order_items"."ordered_at" AS DATE) AS "date_day",
      SUM("order_items"."product_price") AS "revenue"
    FROM "jaffle"."main"."order_items" AS "order_items"
    WHERE
      "order_items"."product_id" = 'JAF-003' /* the krautback */
      AND CAST("order_items"."ordered_at" AS DATE) BETWEEN CAST('2024-09-23' AS DATE) AND CAST('2024-09-30' AS DATE)
    GROUP BY
      CAST("order_items"."ordered_at" AS DATE)
  ) AS "aggregated"
) AS "order_items"
ORDER BY
  "date_day"
```

</details>

| date_day | revenue | revenue_3d |
| --- | --- | --- |
| 2024-09-23 | 48.00 | 48.00 |
| 2024-09-24 | 36.00 | 84.00 |
| 2024-09-25 | 24.00 | 108.00 |
| 2024-09-27 | 60.00 | 120.00 |
| 2024-09-28 | 72.00 | 156.00 |
| 2024-09-30 | 24.00 | 156.00 |

The window ending September 27 adds up the 24th, 25th and 27th: four days. `WITH FILL` adds the
missing days from the calendar, so each window is 3 calendar days:

```sql
SELECT
  ordered_on.date_day,
  AGG(revenue),
  SUM(AGG(revenue)) OVER (
    ORDER BY ordered_on.date_day
    ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
  ) AS revenue_3d
FROM order_items
WHERE product_id = 'JAF-003' -- the krautback
  AND ordered_on.date_day BETWEEN DATE '2024-09-23' AND DATE '2024-09-30'
GROUP BY ALL
ORDER BY ordered_on.date_day WITH FILL
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "order_items"."date_day" AS "date_day",
  "order_items"."revenue" AS "revenue",
  "order_items"."revenue_3d" AS "revenue_3d"
FROM (
  WITH "_unfilled" AS (
    SELECT
      CAST("order_items"."ordered_at" AS DATE) AS "date_day",
      SUM("order_items"."product_price") AS "revenue"
    FROM "jaffle"."main"."order_items" AS "order_items"
    WHERE
      "order_items"."product_id" = 'JAF-003' /* the krautback */
      AND CAST("order_items"."ordered_at" AS DATE) BETWEEN CAST('2024-09-23' AS DATE) AND CAST('2024-09-30' AS DATE)
    GROUP BY
      CAST("order_items"."ordered_at" AS DATE)
  )
  SELECT
    "filled"."date_day" AS "date_day",
    "filled"."revenue" AS "revenue",
    SUM("filled"."revenue") OVER (ORDER BY "filled"."date_day" ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS "revenue_3d"
  FROM (
    SELECT
      COALESCE("_unfilled"."date_day", "keys"."date_day") AS "date_day",
      "_unfilled"."revenue" AS "revenue"
    FROM (
      SELECT
        "spine"."_fill_col" AS "date_day"
      FROM (
        SELECT DISTINCT
          "ordered_on"."date_day" AS "_fill_col"
        FROM "jaffle"."main"."metricflow_time_spine" AS "ordered_on"
      ) AS "spine"
      WHERE
        "spine"."_fill_col" BETWEEN (
          SELECT
            MIN("date_day")
          FROM "_unfilled"
        ) AND (
          SELECT
            MAX("date_day")
          FROM "_unfilled"
        )
    ) AS "keys"
    FULL OUTER JOIN "_unfilled"
      ON "_unfilled"."date_day" = "keys"."date_day"
  ) AS "filled"
) AS "order_items"
ORDER BY
  "date_day"
```

</details>

| date_day | revenue | revenue_3d |
| --- | --- | --- |
| 2024-09-23 | 48.00 | 48.00 |
| 2024-09-24 | 36.00 | 84.00 |
| 2024-09-25 | 24.00 | 108.00 |
| 2024-09-26 | NULL | 60.00 |
| 2024-09-27 | 60.00 | 84.00 |
| 2024-09-28 | 72.00 | 132.00 |
| 2024-09-29 | NULL | 132.00 |
| 2024-09-30 | 24.00 | 96.00 |

The same holds inside a metric. `avg_weekly_revenue` puts the window inside a `PER` that fills
every day, so each 7-day window is 7 calendar days, whatever the query groups by:

```sql
SELECT
  product_id,
  AGG(avg_weekly_revenue)
FROM order_items
WHERE is_food_item
GROUP BY ALL
ORDER BY 1
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "order_items"."product_id" AS "product_id",
  "order_items"."avg_weekly_revenue" AS "avg_weekly_revenue"
FROM (
  SELECT
    "grouped"."product_id" AS "product_id",
    AVG("grouped"."avg_weekly_revenue") AS "avg_weekly_revenue"
  FROM (
    WITH "_unfilled" AS (
      SELECT
        "order_items"."product_id" AS "product_id",
        CAST("order_items"."ordered_at" AS DATE) AS "_fill_dimension_1",
        SUM("order_items"."product_price") AS "revenue",
        COUNT(*) AS "_rows"
      FROM "jaffle"."main"."order_items" AS "order_items"
      WHERE
        "order_items"."is_food_item"
      GROUP BY
        "order_items"."product_id",
        CAST("order_items"."ordered_at" AS DATE)
    )
    SELECT
      "filled"."product_id" AS "product_id",
      SUM(COALESCE("filled"."revenue", 0)) OVER (
        PARTITION BY "filled"."product_id"
        ORDER BY "filled"."_fill_dimension_1"
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
      ) AS "avg_weekly_revenue",
      "filled"."_rows" AS "_rows"
    FROM (
      SELECT
        COALESCE("_unfilled"."product_id", "keys"."product_id") AS "product_id",
        COALESCE("_unfilled"."_fill_dimension_1", "keys"."_fill_dimension_1") AS "_fill_dimension_1",
        "_unfilled"."revenue" AS "revenue",
        "_unfilled"."_rows" AS "_rows"
      FROM (
        SELECT
          "parts"."product_id",
          "spine"."_fill_col" AS "_fill_dimension_1"
        FROM (
          SELECT DISTINCT
            "ordered_on"."date_day" AS "_fill_col"
          FROM "jaffle"."main"."metricflow_time_spine" AS "ordered_on"
        ) AS "spine"
        CROSS JOIN (
          SELECT DISTINCT
            "product_id"
          FROM "_unfilled"
          WHERE
            NOT "_fill_dimension_1" IS NULL
        ) AS "parts"
        WHERE
          "spine"."_fill_col" BETWEEN (
            SELECT
              MIN("_fill_dimension_1")
            FROM "_unfilled"
          ) AND (
            SELECT
              MAX("_fill_dimension_1")
            FROM "_unfilled"
          )
      ) AS "keys"
      FULL OUTER JOIN "_unfilled"
        ON "_unfilled"."_fill_dimension_1" = "keys"."_fill_dimension_1"
        AND "_unfilled"."product_id" IS NOT DISTINCT FROM "keys"."product_id"
    ) AS "filled"
  ) AS "grouped"
  GROUP BY
    "grouped"."product_id"
  HAVING
    NOT MAX("grouped"."_rows") IS NULL
) AS "order_items"
ORDER BY
  "product_id"
```

</details>

| product_id | avg_weekly_revenue |
| --- | --- |
| JAF-001 | 827.8329 |
| JAF-002 | 856.3123 |
| JAF-003 | 909.5014 |
| JAF-004 | 1058.7836 |
| JAF-005 | 910.8493 |

---

## 7. Constellations

Constellations allow for metrics that span many tables without a direct relationship.
This is akin to "drill across" in standard dimensional modeling - fact tables are first 
aggregated and then joined on a common dimension/"role".

Here is a dataset that doesn't have a direct relationship to the other datasets in our jaffle shop example so far:

```yaml
# models/datasets/tweets.yml
knowledge:
  datasets:
    - name: tweets
      description: One row per tweet.
      source: ref('tweets')
      primary_key: [tweet_id]
      relationships:
        - name: customer
          target: customers
          key: [{ name: customer_id, expr: customer_id }]
      calculations:
        - name: tweet_count
          expr: COUNT(*)
```

A constellation defines the roles that facts share, and how each fact provides them:

```yaml
# models/constellations/engagement.yml
knowledge:
  constellations:
    - name: engagement
      roles:
        - name: datetime
          datatype: TIMESTAMP
        - name: customer
          datatype: REF(customers)

      facts:
        - dataset: orders
          roles:
            - { name: datetime, expr: ordered_at }
            - { name: customer, expr: customer }
        - dataset: tweets
          roles:
            - { name: datetime, expr: tweeted_at }
            - { name: customer, expr: customer }

      metrics:
        - name: orders
          expr: AGG(orders.order_count)
        - name: tweets
          expr: AGG(tweets.tweet_count)
        - name: tweets_per_order
          expr: AGG(tweets) / AGG(orders)
```

Constellations can be queried like tables:

```sql
SELECT
  DATE_TRUNC('MONTH', datetime) AS month,
  AGG(orders),
  AGG(tweets),
  AGG(tweets_per_order)
FROM engagement
GROUP BY ALL
ORDER BY 1
LIMIT 3
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "engagement"."month" AS "month",
  "engagement"."orders" AS "orders",
  "engagement"."tweets" AS "tweets",
  "engagement"."tweets_per_order" AS "tweets_per_order"
FROM (
  SELECT
    "engagement"."month" AS "month",
    "engagement"."order_count" AS "orders",
    "engagement"."tweet_count" AS "tweets",
    "engagement"."tweet_count" / NULLIF("engagement"."order_count", 0) AS "tweets_per_order"
  FROM (
    SELECT
      COALESCE("orders"."month", "tweets"."month") AS "month",
      MAX("orders"."order_count") AS "order_count",
      MAX("tweets"."tweet_count") AS "tweet_count"
    FROM (
      SELECT
        DATE_TRUNC('MONTH', "orders"."ordered_at") AS "month",
        COUNT(*) AS "order_count"
      FROM "jaffle"."main"."orders" AS "orders"
      GROUP BY
        DATE_TRUNC('MONTH', "orders"."ordered_at")
    ) AS "orders"
    FULL OUTER JOIN (
      SELECT
        DATE_TRUNC('MONTH', "tweets"."tweeted_at") AS "month",
        COUNT(*) AS "tweet_count"
      FROM "jaffle"."main"."tweets" AS "tweets"
      GROUP BY
        DATE_TRUNC('MONTH', "tweets"."tweeted_at")
    ) AS "tweets"
      ON "tweets"."month" = "orders"."month"
    GROUP BY
      COALESCE("orders"."month", "tweets"."month")
  ) AS "engagement"
) AS "engagement"
ORDER BY
  "month"
LIMIT 3
```

</details>

| month | orders | tweets | tweets_per_order |
| --- | --- | --- | --- |
| 2024-09-01 | 1497 | 500 | 0.334 |
| 2024-10-01 | 1698 | 568 | 0.3345 |
| 2024-11-01 | 2262 | 797 | 0.3523 |

---

## 8. Constellation imports

Constellations can import from other constellations:

```yaml
# models/constellations/growth.yml
knowledge:
  constellations:
    - name: growth
      description: New customers next to the orders and tweets around them.
      imports:
        - constellation: engagement
          fields: [datetime, orders, tweets]
      facts:
        - dataset: customers
          roles:
            - { name: datetime, expr: first_ordered_at }
      metrics:
        - name: new_customers
          description: Customers by the time of their first order.
          expr: AGG(customers.customer_count)
        - name: new_customer_order_share
          description: The share of orders that were a customer's first.
          expr: AGG(new_customers) / AGG(orders)
```

```sql
SELECT
  DATE_TRUNC('QUARTER', datetime) AS quarter,
  AGG(new_customers),
  AGG(orders),
  AGG(tweets),
  AGG(new_customer_order_share)
FROM growth
GROUP BY ALL
ORDER BY 1
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "growth"."quarter" AS "quarter",
  "growth"."new_customers" AS "new_customers",
  "growth"."orders" AS "orders",
  "growth"."tweets" AS "tweets",
  "growth"."new_customer_order_share" AS "new_customer_order_share"
FROM (
  SELECT
    "growth"."quarter" AS "quarter",
    "growth"."customer_count" AS "new_customers",
    "growth"."order_count" AS "orders",
    "growth"."tweet_count" AS "tweets",
    "growth"."customer_count" / NULLIF("growth"."order_count", 0) AS "new_customer_order_share"
  FROM (
    SELECT
      COALESCE("customers"."quarter", "orders"."quarter", "tweets"."quarter") AS "quarter",
      MAX("customers"."customer_count") AS "customer_count",
      MAX("orders"."order_count") AS "order_count",
      MAX("tweets"."tweet_count") AS "tweet_count"
    FROM (
      SELECT
        DATE_TRUNC('QUARTER', "customers"."first_ordered_at") AS "quarter",
        COUNT(*) AS "customer_count"
      FROM "jaffle"."main"."customers" AS "customers"
      GROUP BY
        DATE_TRUNC('QUARTER', "customers"."first_ordered_at")
    ) AS "customers"
    FULL OUTER JOIN (
      SELECT
        DATE_TRUNC('QUARTER', "orders"."ordered_at") AS "quarter",
        COUNT(*) AS "order_count"
      FROM "jaffle"."main"."orders" AS "orders"
      GROUP BY
        DATE_TRUNC('QUARTER', "orders"."ordered_at")
    ) AS "orders"
      ON "orders"."quarter" = "customers"."quarter"
    FULL OUTER JOIN (
      SELECT
        DATE_TRUNC('QUARTER', "tweets"."tweeted_at") AS "quarter",
        COUNT(*) AS "tweet_count"
      FROM "jaffle"."main"."tweets" AS "tweets"
      GROUP BY
        DATE_TRUNC('QUARTER', "tweets"."tweeted_at")
    ) AS "tweets"
      ON "tweets"."quarter" = COALESCE("customers"."quarter", "orders"."quarter")
    GROUP BY
      COALESCE("customers"."quarter", "orders"."quarter", "tweets"."quarter")
  ) AS "growth"
) AS "growth"
ORDER BY
  "quarter"
```

</details>

| quarter | new_customers | orders | tweets | new_customer_order_share |
| --- | --- | --- | --- | --- |
| 2024-07-01 | 161 | 1497 | 500 | 0.1075 |
| 2024-10-01 | 117 | 6892 | 2372 | 0.017 |
| 2025-01-01 | 343 | 13076 | 4397 | 0.0262 |
| 2025-04-01 | 205 | 23050 | 7773 | 0.0089 |
| 2025-07-01 | 109 | 17433 | 5871 | 0.0063 |

---

## 9. Entities

Entities are virtual wide tables.

They allow a single business concept to be composed of many tables, owned and maintained by many teams.

```yaml
# models/entities/customer.yml
knowledge:
  entities:
    - name: customer
      description: A jaffle shop customer.
      key:
        - name: id
          datatype: VARCHAR
      sources:
        - dataset: customers
          on: customer_id = :id
        # Each customer's first order: one row per customer.
        - dataset: orders
          on: customer_id = :id AND customer_order_number = 1
      attributes:
        - name: name
          expr: customers.customer_name
        - name: type
          expr: customers.customer_type
        - name: lifetime_spend
          expr: customers.lifetime_spend
        - name: first_location
          description: The shop of the customer's first order.
          expr: orders.location.location_name
```

```sql
SELECT name, type, lifetime_spend, first_location
FROM customer
ORDER BY lifetime_spend DESC
LIMIT 3
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "customer"."name" AS "name",
  "customer"."type" AS "type",
  "customer"."lifetime_spend" AS "lifetime_spend",
  "customer"."first_location" AS "first_location"
FROM (
  SELECT
    "customers"."customer_name" AS "name",
    "customers"."customer_type" AS "type",
    "customers"."lifetime_spend" AS "lifetime_spend",
    "orders_location"."location_name" AS "first_location"
  FROM (
    SELECT
      "customers"."customer_id" AS "id"
    FROM "jaffle"."main"."customers" AS "customers"
    WHERE
      NOT "customers"."customer_id" IS NULL
    UNION
    SELECT
      "orders"."customer_id" AS "id"
    FROM "jaffle"."main"."orders" AS "orders"
    WHERE
      NOT "orders"."customer_id" IS NULL AND "orders"."customer_order_number" = 1
  ) AS "customer"
  LEFT JOIN "jaffle"."main"."customers" AS "customers"
    ON "customers"."customer_id" = "customer"."id"
  LEFT JOIN "jaffle"."main"."orders" AS "orders"
    ON "orders"."customer_id" = "customer"."id" AND "orders"."customer_order_number" = 1
  LEFT JOIN "jaffle"."main"."locations" AS "orders_location"
    ON "orders_location"."location_id" = "orders"."location_id"
) AS "customer"
ORDER BY
  "lifetime_spend" DESC
LIMIT 3
```

</details>

| name | type | lifetime_spend | first_location |
| --- | --- | --- | --- |
| Mr. Matthew Meyer | returning | 3089.80 | Philadelphia |
| Aaron Gardner | returning | 2880.99 | Philadelphia |
| Angela Moyer | returning | 2799.40 | Philadelphia |

Relationships (and constellation roles) can target an entity:

```yaml
# models/datasets/orders.yml
knowledge:
  datasets:
    - name: orders
      ...
      relationships:
        - name: customer
          target: customer
          key: [{ name: id, expr: customer_id }]
```

```yaml
# models/constellations/engagement.yml
knowledge:
  constellations:
    - name: engagement
      ...
      roles:
        ...
        - name: customer
          datatype: REF(customer)
```

Then use its attributes from any metric. Unlike a standard view, the compiler only joins the tables it
needs:

```sql
SELECT
  customer.first_location,
  customer.type,
  AGG(orders),
  AGG(tweets)
FROM engagement
GROUP BY ALL
ORDER BY 1, 2
```

<details><summary>Output SQL</summary>

```sql
SELECT
  "engagement"."first_location" AS "first_location",
  "engagement"."type" AS "type",
  "engagement"."orders" AS "orders",
  "engagement"."tweets" AS "tweets"
FROM (
  SELECT
    "engagement"."customer_first_location" AS "first_location",
    "engagement"."customer_type" AS "type",
    "engagement"."order_count" AS "orders",
    "engagement"."tweet_count" AS "tweets"
  FROM (
    SELECT
      COALESCE("orders"."customer_first_location", "tweets"."customer_first_location") AS "customer_first_location",
      COALESCE("orders"."customer_type", "tweets"."customer_type") AS "customer_type",
      MAX("orders"."order_count") AS "order_count",
      MAX("tweets"."tweet_count") AS "tweet_count"
    FROM (
      SELECT
        "customer_location"."location_name" AS "customer_first_location",
        "customer_2"."customer_type" AS "customer_type",
        COUNT(*) AS "order_count"
      FROM "jaffle"."main"."orders" AS "orders"
      LEFT JOIN "jaffle"."main"."orders" AS "customer"
        ON "customer"."customer_id" = "orders"."customer_id"
        AND "customer"."customer_order_number" = 1
      LEFT JOIN "jaffle"."main"."locations" AS "customer_location"
        ON "customer_location"."location_id" = "customer"."location_id"
      LEFT JOIN "jaffle"."main"."customers" AS "customer_2"
        ON "customer_2"."customer_id" = "orders"."customer_id"
      GROUP BY
        "customer_location"."location_name",
        "customer_2"."customer_type"
    ) AS "orders"
    FULL OUTER JOIN (
      SELECT
        "customer_location"."location_name" AS "customer_first_location",
        "customer_2"."customer_type" AS "customer_type",
        COUNT(*) AS "tweet_count"
      FROM "jaffle"."main"."tweets" AS "tweets"
      LEFT JOIN "jaffle"."main"."orders" AS "customer"
        ON "customer"."customer_id" = "tweets"."customer_id"
        AND "customer"."customer_order_number" = 1
      LEFT JOIN "jaffle"."main"."locations" AS "customer_location"
        ON "customer_location"."location_id" = "customer"."location_id"
      LEFT JOIN "jaffle"."main"."customers" AS "customer_2"
        ON "customer_2"."customer_id" = "tweets"."customer_id"
      GROUP BY
        "customer_location"."location_name",
        "customer_2"."customer_type"
    ) AS "tweets"
      ON "tweets"."customer_first_location" = "orders"."customer_first_location"
      AND "tweets"."customer_type" = "orders"."customer_type"
    GROUP BY
      COALESCE("orders"."customer_first_location", "tweets"."customer_first_location"),
      COALESCE("orders"."customer_type", "tweets"."customer_type")
  ) AS "engagement"
) AS "engagement"
ORDER BY
  "first_location",
  "type"
```

</details>

| first_location | type | orders | tweets |
| --- | --- | --- | --- |
| Brooklyn | new | 5 | 2 |
| Brooklyn | returning | 22012 | 7288 |
| Philadelphia | new | 1 | NULL |
| Philadelphia | returning | 39930 | 13623 |

Another team can add a source to `customer` in a file of its own. Files that define the same
object are merged, and everything that points at `customer` gets the new attributes.

---

## 10. Pages

Pages are markdown documents. Pages are validated, chunked, and indexed alongside the rest of the semantic layer, 
where they are exposed via full-text search and graph query APIs.

Pages are great for higher-order business context that doesn't naturally fit on a single metric, role, etc., and they
can improve performance of AI conversational analytics with retrieval-augmented generation (RAG).

```yaml
# models/pages/pages.yml
knowledge:
  pages:
    - path: "*.md"
```

Every `.md` file `path` matches becomes a page, named by its path without `.md`. `path` is relative to
the file that declares it, and can be a directory, a file, or a glob.

```md
<!-- models/pages/analyzing_engagement.md -->
---
label: Analyzing engagement
description: Which metrics to use, and what to watch out for.
---

## Which metric?

- "How busy are we?": [orders](metric:engagement:orders).
- "How much are people talking about us?": [tweets](metric:engagement:tweets).
- "Are customers getting more vocal?": [tweets per order](metric:engagement:tweets_per_order),
  not raw tweets, which grow with orders.
- "How many new customers?": [new customers](metric:growth:new_customers), from
  [growth](constellation:growth).

## Caveats

- Data starts in September 2024. Compare full months only.
- A tweet doesn't say which order it's about. Tweets per order is a ratio of two counts, not
  the share of orders that got a tweet.
- Tweets have no location. To compare shops, group by the customer's
  [first location](attribute:customer:first_location).

## Customer segments

Group by [first location](attribute:customer:first_location) and
[customer type](attribute:customer:type):

    SELECT
      customer.first_location,
      customer.type,
      AGG(tweets_per_order)
    FROM engagement
    GROUP BY ALL
```

The frontmatter sets the page's `label` and `description`. Links use an object's reference as the URL:

| Reference | Links to |
| --- | --- |
| `dataset:orders`, `entity:customer`, `constellation:engagement` | A dataset, entity, or constellation |
| `metric:engagement:tweets`, `role:engagement:customer` | A constellation's metric or role |
| `column:orders:order_total`, `calculation:order_items:revenue`, `relationship:orders:customer` | A dataset's field |
| `attribute:customer:name` | An entity's attribute |
| `page:glossary` | Another page, or use a relative path to its file, e.g. `glossary.md` |

