# Getting started

MetricFlow v2 runs in your dbt project, with dbt v1 or dbt v2. This page goes from installing it to running
queries on your own warehouse.

For a whole project to try it on, see [the Jaffle Shop example](../examples/jaffle-shop).

## 1. Install

**dbt v1:** install the `dbt-metricflow-sql` plugin next to dbt and your adapter:

```sh
pip install 'dbt-metricflow-sql[sidecar]'
```

The `sidecar` extra compiles models written in MetricFlow SQL (see [step 4](#4-build-models-from-it)).

**dbt v2:** MetricFlow v2 is only in dbt v2's nightly builds for now. To install the latest:

```sh
curl -fsSL https://public.cdn.getdbt.com/fs/install/install.sh | sh -s -- --update --version nightly
```

Then turn it on in `dbt_project.yml`:

```yaml
flags:
  beta_features:
    metricflow_v2: true
```

## 2. Define the semantic layer

Add datasets, entities and constellations to any schema file, under `knowledge:`:

```yaml
# models/semantics.yml
knowledge:
  datasets:
    - name: orders
      source: ref('orders')
      calculations:
        - name: revenue
          expr: SUM(order_total)
        - name: order_count
          expr: COUNT(*)
```

Or make a model a dataset inline:

```yaml
models:
  - name: orders
    calculations:
      - name: revenue
        expr: SUM(order_total)
```

If your project already has MetricFlow v1 semantic models and metrics, they're converted for you, so you
can query them right away. See [Converting MetricFlow v1 semantics](dbt.md#converting-metricflow-v1-semantics).

See [the concepts walkthrough](concepts.md) for what to define, and [dbt](dbt.md) for the configuration.

## 3. Query it

Compile your project, which writes the semantic layer to `target/metricflow`:

```sh
dbt compile   # or dbt parse, or dbt build
```

Then search it and run queries on your warehouse, through your dbt profile:

**dbt v1:**

```sh
dbtsl search --local 'revenue'
dbtsl query --local "SELECT DATE_TRUNC('month', ordered_at) AS month, AGG(revenue) FROM orders GROUP BY 1"
dbtsl explain --local "SELECT AGG(revenue) FROM orders"   # the warehouse SQL, without running it
```

**dbt v2:**

```sh
dbt sl2 search --local 'revenue'
dbt sl2 query --local "SELECT DATE_TRUNC('month', ordered_at) AS month, AGG(revenue) FROM orders GROUP BY 1"
dbt sl2 explain --local "SELECT AGG(revenue) FROM orders"
```

Queries are written in MetricFlow SQL: standard SQL, plus [a few extensions](sql_extensions.md), e.g.
`AGG`.

## 4. Build models from it

A model configured with `metricflow=true` is written in MetricFlow SQL, and dbt compiles it to warehouse SQL:

```sql
-- models/monthly_revenue.sql
{{ config(materialized='table', metricflow=true) }}

SELECT
  DATE_TRUNC('month', ordered_at) AS month,
  AGG(revenue) AS revenue
FROM orders
GROUP BY ALL
```

```sh
dbt build
```

It's a model like any other: it can be selected, tested, and referenced with `ref()`.

## 5. Query it from anywhere: dbt platform only

Without `--local`, the commands above query the semantic layer published to the dbt platform. There, AI
agents and applications can query it too, over SQL, MCP and an API. `dbt build` publishes it, or
`dbtsl publish` (dbt v2: `dbt sl2 publish`) without building.

This is only on the dbt platform, in a private beta. If you're interested, reach out!
