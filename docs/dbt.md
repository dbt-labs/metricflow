# dbt

MetricFlow works with dbt v1, as the `dbt-metricflow-sql` plugin, and with dbt v2, built in behind a beta
feature.

**dbt v1:**

```sh
pip install 'dbt-metricflow-sql[sidecar]'
```

**dbt v2:**

```yaml
# dbt_project.yml
flags:
  beta_features:
    metricflow_v2: true
```

To go from installing it to running queries, see [Getting started](getting_started.md). For a whole
project, see [the jaffle shop example](../examples/jaffle-shop).

## Knowledge configuration

Datasets, entities, constellations, pages, policies and indexes go under the `knowledge` key of any dbt
schema file.

```yaml
version: 2

sources: [...]
models: [...]
knowledge:
  datasets: [...]
  entities: [...]
  constellations: [...]
  pages: [...]
  policies: [...]
  indexes: [...]
```

Datasets are built on dbt models or sources, and reference them with `ref(...)` or `source(...)`:

```yaml
knowledge:
  datasets:
    - name: orders
      source: ref('orders')
      calculations:
        - name: revenue
          expr: SUM(gross - discount)
```

## Inline datasets

A model or source becomes a dataset if it has any calculations, relationships or permissions:

```yaml
models:
  - name: orders
    columns:
      - name: gross
      - name: discount
    calculations:
      - name: revenue
        expr: SUM(gross - discount)
```

Or, to make any model a dataset with only its columns:

```yaml
models:
  - name: orders
    columns:
      - name: gross
      - name: discount
    dataset: true
```

An inline dataset takes the model's name. To name it for the business concept instead, e.g. `orders`
for a model `stg_orders`, declare it under `knowledge` with `source: ref('stg_orders')`.

## Splitting objects across files

Any object can be split across files, owned by different teams. Files that define the same object are
merged.

Here, the core team defines `orders` and the `customer` entity:

```yaml
# models/core/orders.yml
knowledge:
  datasets:
    - name: orders
      source: ref('orders')
      calculations:
        - name: revenue
          expr: SUM(gross)
      relationships:
        - name: customer
          target: customer
          key: [{ name: id, expr: customer_id }]
  entities:
    - name: customer
      key:
        - name: id
```

And the marketing team adds a source and an attribute to `customer`, in its own file:

```yaml
# models/marketing/customer.yml
knowledge:
  datasets:
    - name: acquisition
      source: ref('acquisition')
  entities:
    - name: customer
      sources:
        - dataset: acquisition
          on: customer_id = :id
      attributes:
        - name: channel
          expr: acquisition.channel
```

Now every dataset and constellation that points at `customer` can read `customer.channel`, e.g.
`SELECT customer.channel, AGG(revenue) FROM orders GROUP BY ALL`, with no change to `orders`.

## Macros

Like the rest of a schema file, knowledge declarations, dataset fields and pages are rendered with Jinja, and can
call the project's macros:

```sql
-- macros/order_size.sql
{% macro order_size(amount) %}
  CASE WHEN {{ amount }} >= 1000 THEN 'large' WHEN {{ amount }} >= 100 THEN 'medium' ELSE 'small' END
{% endmacro %}
```

```yaml
models:
  - name: orders
    calculations:
      - name: size
        expr: "{{ order_size('gross') }}"
```

Macros can't query the warehouse, e.g. with `run_query`. The SQL of `sql` sources isn't rendered,
since its `{{ }}` are the dataset's parameters, filled in as it's queried.

## MetricFlow SQL models

A model configured with `metricflow=true` is written in MetricFlow SQL:

```sql
-- models/revenue_by_plan.sql
{{ config(materialized='table', metricflow=true) }}

SELECT
  month,
  customer.plan,
  AGG(revenue) AS revenue
FROM orders
GROUP BY ALL
```

These are compiled to warehouse SQL whenever dbt compiles them, e.g. in `dbt compile`, `dbt run`, or `dbt build`, and behave like any other model, with Jinja rendering, upstream dependencies, selectors, tests, etc.

With dbt v1, compiling these models needs the plugin's `sidecar` extra. dbt v2 downloads the sidecar the
first time it compiles one of these models.

## Settings

MetricFlow supports these optional dbt vars. Set them in `dbt_project.yml`:

```yaml
vars:
  metricflow_publish_env: prod
```

Or for one command:

```sh
dbt build --vars '{metricflow_publish_env: prod}'
```

| Var | Default | Description |
| --- | --- | --- |
| `metricflow_convert_legacy` | Unset, which converts | Whether to convert your MetricFlow v1 semantic models and metrics to MetricFlow v2, in the `legacy` namespace. `false` stops it. Unset, a failed conversion is a warning; `true` makes it an error. See [Converting MetricFlow v1 semantics](#converting-metricflow-v1-semantics). |
| `metricflow_publish` | Automatic | Whether `dbt run` and `dbt build` publish your semantic layer. By default, they publish when your project is connected to the dbt platform. |
| `metricflow_publish_env` | The target's schema | The environment to publish to, e.g. `prod`. You query it by this name. |
| `metricflow_publish_profile` | The environment's profile | The dbt platform profile, a warehouse connection, to run queries with. Only needed to create a new environment. |
| `metricflow_publish_url` | Your dbt platform account | The MetricFlow server to publish to, if it isn't your dbt platform account's. |
| `metricflow_server` | The sidecar | The command that runs MetricFlow locally, instead of the sidecar: dbt v1's `sidecar` extra, or the one dbt v2 downloads. |

## Converting MetricFlow v1 semantics

MetricFlow v2 has different concepts - datasets, keys, relationships, calculations, etc.

Most of MetricFlow v1's concepts can be automatically converted to MetricFlow v2's during compilation, so you
can continue to use MetricFlow v1 definitions but query them using MetricFlow v2's APIs.

The conversion maps:

| MetricFlow v1 | MetricFlow v2 |
|---|---|
| Semantic model `orders` | Dataset `legacy.orders`, on the same model |
| Entity | Key (primary) or relationship (foreign), and entity `legacy.<name>` |
| Dimension | A column of the dataset |
| Measure `order_total` | Calculation `msr_order_total` on the dataset, or, for a measure with its own time dimension, on `legacy.orders__<time dimension>` |
| Metric `order_total` | Metric `order_total` in the constellation `legacy.metrics`, which joins all the converted datasets on their entities, with `metric_time` |
| Saved query, export | Not converted, with a warning |

For example, this model, from dbt's jaffle-shop demo:

```yaml
models:
  - name: orders
    semantic_model:
      enabled: true
    agg_time_dimension: ordered_at
    columns:
      - name: order_id
        entity:
          type: primary
      - name: customer_id
        entity:
          type: foreign
          name: customer
      - name: order_total
      - name: ordered_at
        granularity: day
        dimension:
          type: time
      - name: customer_order_number
        dimension:
          type: categorical
    metrics:
      - name: order_total
        type: simple
        agg: sum
      - name: new_customer_orders
        type: simple
        agg: sum
        expr: 1
        filter: |
          {{ Dimension('order_id__customer_order_number') }} = 1
```

converts to a dataset like this one:

```yaml
datasets:
  - name: legacy.orders
    source: ref('orders')
    primary_key: [order_id]
    relationships:
      - name: customer
        target: customer
        key: [{ name: id, expr: customer_id }]
    calculations:
      - name: msr_order_total
        expr: SUM(order_total)
      - name: new_customer_orders
        expr: SUM(1) FILTER (WHERE customer_order_number = 1)
```

Query the metrics through `legacy.metrics`, which works however the measures were placed, or a dataset's calculations through the dataset:

```sql
SELECT
  DATE_TRUNC('month', metric_time) AS month,
  AGG(order_total),
  AGG(new_customer_orders)
FROM legacy.metrics
GROUP BY ALL
```

To check what was converted, run `dbt sl2 search --local` (dbt v1: `dbtsl search --local`) and look for the
`legacy.` names.

To rewrite v1 semantics by hand instead, see [MetricFlow v1 vs v2](from_v1.md).
