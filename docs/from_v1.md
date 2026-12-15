# MetricFlow v1 vs v2

Here's how v1 concepts map to v2:

## Semantic model → dataset

**v1**

```yaml
semantic_models:
  - name: orders
    model: ref('orders')

# or, inline with the dbt model:
models:
  - name: orders
    semantic_model:
      enabled: true
```

**v2**

```yaml
datasets:
  - name: orders
    source: ref('orders')

# or, inline with the dbt model:
models:
  - name: orders
    dataset: true
```

Unlike v1 semantic models, v2 datasets are directly queryable with SQL:

```sql
SELECT * FROM orders
```

## Entities

v1 entities are join keys, and models with the same entity join automatically.

**v1**

```yaml
models:
  - name: orders
    semantic_model:
      enabled: true
    ...
    columns:
      - name: order_id
        entity: primary
      - name: customer_id
        entity:
          type: foreign
          name: customer
  - name: customers
    semantic_model:
      enabled: true
    ...
    columns:
      - name: customer_id
        entity:
          type: primary
          name: customer
```

v2 entities are similar in use, but modeled slightly differently.
It may be more helpful to think of entities as virtual wide tables, composed of many datasets.

v2 introduces explicit relationships, which can target entities, datasets, or constellations.

**v2**

```yaml
models:
  - name: orders
    ...
    relationships:
      - name: buyer
        # A dataset, entity, or constellation.
        # In this example, it targets the entity below.
        target: customer
        key:
          - name: id
            expr: buyer_id
      # Another relationship to the same entity
      - name: seller
        target: customer
        key:
          - name: id
            expr: seller_id

entities:
  - name: customer
    key:
      - name: id
        datatype: INT
    # Sources and attributes can be defined in different files.
    # For brevity, we're showing them defined together here:
    sources:
      - dataset: customers
        'on': customer_id = :id
      - dataset: acquisition
        'on': customer_id = :id
    attributes:
      - name: customer_type
        expr: customers.customer_type
      - name: channel
        expr: acquisition.channel
```

Relationships can be queried with struct access syntax and traversed to an arbitrary depth.

```sql
SELECT
  buyer.channel,
  seller.channel
FROM orders
```

Unlike v1, v2 relationships support one-to-many cardinality.

Furthermore, entities can be queried directly:

```sql
SELECT
  customer_type,
  channel
FROM customer
```

## Metrics

In v1, all metric names share a single global namespace.

**v1**

```yaml
models:
  - name: orders
    semantic_model:
      enabled: true
    ...
    metrics:
      - name: revenue
        type: simple
        agg: sum
        expr: amount
  - name: refunds
    semantic_model:
      enabled: true
    ...
    metrics:
      - name: refunded
        type: simple
        agg: sum
        expr: amount

metrics:
  - name: net_revenue
    type: derived
    expr: revenue - refunded
    input_metrics:
      - name: revenue
      - name: refunded
```

There are 3 global metrics in the project above: `revenue`, `refunded`, `net_revenue`.

In v2, all metrics are namespaced under a dataset or constellation.

**v2**

```yaml
models:
  - name: orders
    ...
    calculations:
      - name: revenue
        expr: SUM(amount)

constellations:
  - name: sales
    facts:
      - dataset: orders
      - dataset: refunds
    metrics:
      - name: revenue
        expr: SUM(orders.amount)
      - name: refunded
        expr: SUM(refunds.amount)
      - name: net_revenue
        expr: AGG(revenue) - AGG(refunded)
```

Metrics must be queried from the dataset or the constellation:

```sql
SELECT AGG(revenue) FROM orders;

SELECT AGG(net_revenue) FROM sales;
```

You can replicate v1's global namespace with a single, large constellation.
Furthermore, constellations can import specific fields from other constellations, so constellations can share metrics.

## Dimensions

**v1**

```yaml
models:
  - name: orders
    semantic_model:
      enabled: true
    ...
    columns:
      - name: customer_type
        dimension: categorical
      - name: ordered_at
        dimension: time
        granularity: day
```

**v2**

When querying a dataset directly, there is nothing to declare.
Every column can be grouped and filtered like a dimension.

When querying a constellation, dimensions become roles.

```yaml
models:
  - name: refunds
    ...
    relationships:
      - name: buyer
        target: customer
        key:
          - name: id
            expr: buyer_id

constellations:
  - name: sales
    # Explicit roles are optional.
    # If included, they're used to validate expressions provided by facts.
    # If omitted, they are inferred from facts.
    roles:
      - name: customer
        datatype: REF(customer)
      - name: datetime
        datatype: TIMESTAMP
    facts:
      # Each fact maps a role to an expression.
      # A REF role maps to a relationship: here, each dataset's `buyer`.
      - dataset: orders
        roles:
          - { name: customer, expr: buyer }
          - { name: datetime, expr: ordered_at }
      - dataset: refunds
        roles:
          - { name: customer, expr: buyer }
          - { name: datetime, expr: refunded_at }
    metrics:
      - name: revenue
        expr: SUM(orders.amount)
      - name: refunded
        expr: SUM(refunds.amount)
```

Roles can be queried like columns on the constellation:

```sql
SELECT
  datetime,
  customer.channel,
  AGG(revenue),
  AGG(refunded)
FROM sales
GROUP BY ALL;
```

## Complex metrics

v1 has a smorgasbord of metric types.

**v1**

```yaml
models:
  - name: orders
    semantic_model:
      enabled: true
    ...
    metrics:
      - name: new_customer_orders
        type: simple
        agg: count
        expr: order_id
        filter: "{{ Dimension('order_id__customer_order_number') }} = 1"

      - name: revenue
        type: simple
        agg: sum
        expr: amount
        fill_nulls_with: 0
        join_to_timespine: true

      - name: order_count
        type: simple
        agg: count
        expr: order_id

  - name: balances
    semantic_model:
      enabled: true
    ...
    metrics:
      - name: closing_balance
        type: simple
        agg: sum
        expr: balance
        non_additive_dimension:
          name: balance_date
          window_agg: max

metrics:
  - name: avg_order_value
    type: ratio
    numerator: revenue
    denominator: order_count

  - name: revenue_7d
    type: cumulative
    input_metric: revenue
    window: 7 days

  - name: revenue_last_year
    type: derived
    expr: revenue_ly
    input_metrics:
      - { name: revenue, offset_window: 1 year, alias: revenue_ly }
```

In v2, all metrics are SQL, with some small extensions.

**v2**

```yaml
models:
  - name: orders
    ...
    relationships:
      # To a calendar table, keyed by day, with a `month` column.
      - name: ordered_on
        target: dates
        key:
          - name: day
            expr: ordered_at
    calculations:
      - name: revenue
        expr: SUM(amount)

      - name: order_count
        expr: COUNT(*)

      - name: new_customer_orders
        expr: COUNT(*) FILTER (WHERE customer_order_number = 1)

      - name: avg_order_value
        expr: AGG(revenue) / AGG(order_count)

      - name: revenue_7d
        expr: >-
          SUM(AGG(revenue)) OVER (
            PARTITION BY EXCLUDING ordered_at
            ORDER BY ordered_at
            RANGE BETWEEN INTERVAL 6 DAY PRECEDING AND CURRENT ROW)

      - name: revenue_last_year
        expr: >-
          SUM(LAG(AGG(revenue), 12) OVER (
                PARTITION BY EXCLUDING ordered_on.month
                ORDER BY ordered_on.month)
              PER (ordered_on.month WITH FILL))

      - name: avg_daily_revenue
        expr: AVG(COALESCE(AGG(revenue), 0) PER (ordered_on.day WITH FILL))

  - name: balances
    ...
    calculations:
      - name: closing_balance
        expr: MAX_BY(SUM(balance) PER (balance_date), balance_date)
```

Because metrics are SQL, you can test them directly in queries.

```sql
SELECT
  AGG(new_customer_orders),
  -- or, on the fly
  COUNT(*) FILTER (WHERE customer_order_number = 1)
FROM orders
```

## Saved queries

**v1**

```yaml
saved_queries:
  - name: revenue_by_day
    query_params:
      metrics: [revenue]
      group_by: ["TimeDimension('metric_time', 'day')"]
    exports:
      - name: revenue_by_day
        config:
          export_as: table
```

**v2**

A saved query is a dbt model with `metricflow=true`, written in semantic SQL:

```sql
-- models/revenue_by_day.sql
{{ config(materialized='table', metricflow=true) }}

SELECT 
  DATE_TRUNC('day', datetime) AS day, 
  AGG(revenue) AS revenue 
FROM sales GROUP BY 1
```

## Conversion metrics

Still in progress!