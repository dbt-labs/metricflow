# SQL extensions

MetricFlow SQL is standard SQL, plus the extensions on this page.

In the syntax blocks, `<name>` is a placeholder, `[ ... ]` is optional, `{ a | b }` is a choice, and
`[ , ... ]` means the item before it can repeat.

## Predefined aggregations

`AGG` runs an aggregation defined in a dataset or constellation: an aggregate calculation or a metric.
It's grouped by the query's `GROUP BY`, or over all rows without one.

```text
AGG( <calculation_or_metric> ) [ FILTER ( WHERE <condition> ) ]
```

- `<calculation_or_metric>`: the name of an aggregate calculation of a dataset, or a metric of a
  constellation.
- `FILTER ( WHERE <condition> )`: aggregates only the rows that match `<condition>`.

For example:

```sql
SELECT
  region,
  AGG(revenue),
  AGG(revenue) FILTER (WHERE status = 'returned') AS returned_revenue
FROM orders
GROUP BY region
```

- `AGG` can go anywhere an aggregate can: `SELECT`, `HAVING`, `ORDER BY`, and inside window functions.
- Aggregate calculations and metrics can only be queried with `AGG`.
- See [Datasets](concepts.md#2-calculations) and [Constellations](concepts.md#7-constellations)
  for more examples.

## Multi-level aggregation

`PER` aggregates in two steps. First the inner aggregate, grouped by the query's `GROUP BY` plus the
`PER` columns. Then the outer aggregate, over those results, grouped by the query's `GROUP BY`.

```text
<outer_aggregate>( <inner_aggregate> PER ( <per_expr> [ WITH FILL [ FROM ( <query> ) ] ] [ , ... ] ) )
```

- `<inner_aggregate>`: any aggregate, or expression of them, e.g. `SUM(amount)`, `AGG(revenue)` or
  `AGG(revenue) - AGG(cost)`. `PER` applies to all of it. It can contain another `PER`, or a window
  function, which runs at the `PER`'s grain.
- `<per_expr>`: a column or expression to also group the inner aggregate by.
- `<outer_aggregate>`: any aggregate function, e.g. `AVG`, `MAX` or `COUNT`, without `OVER`. It can
  only read the `PER` columns, not other columns.
- `WITH FILL`: see [Filling missing values](#filling-missing-values).

For example, this sums each customer's orders, then averages those sums in each region:

```sql
SELECT
  region,
  AVG(SUM(amount) PER (customer_id)) AS avg_spend_per_customer
FROM orders
GROUP BY region
```

- `PER` works on any table, not only datasets, and in calculations and metrics.
- See [Complex metrics](concepts.md#per) for more examples.

## Window functions

Window functions work as in standard SQL, with two extensions: they can run over `AGG`, and
`PARTITION BY` takes an optional `EXCLUDING` keyword.

```text
<window_function> OVER (
  [ PARTITION BY [ EXCLUDING ] <expr> [ , ... ] ]
  [ ORDER BY <expr> [ { ASC | DESC } ] [ , ... ] ]
  [ <frame> ]
)
```

- `<window_function>`: any window function. Its arguments can use `AGG`, e.g. `SUM(AGG(revenue))` or
  `LAG(AGG(revenue))`.
- `EXCLUDING`: partitions by every column in the query's `GROUP BY`, except the `<expr>` columns.
  So one window, e.g. in a calculation, works at any grain. An `<expr>` column the query doesn't
  group by is ignored, unless the window orders by it.
- `ORDER BY` and `<frame>`: as in standard SQL, e.g.
  `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. To read every period, e.g. so `LAG` reads
  the day before even when it has no rows, run the window inside a `PER` that fills them, see
  [Filling missing values](#filling-missing-values).

For example, this is a running total in each region, because the window is partitioned by `region`:

```sql
SELECT
  region,
  day,
  SUM(AGG(revenue)) OVER (PARTITION BY EXCLUDING day ORDER BY day) AS running_revenue
FROM orders
GROUP BY region, day
```

- See [Complex metrics](concepts.md#over) for more examples.
- A window without an aggregate, in a dataset's calculation, runs over the dataset's own rows:
  see [Row-level windows](concepts.md#over).

## Filling missing values

`WITH FILL` adds rows for values that have none, e.g. days without orders. It goes on a `PER` key,
or on a query's `ORDER BY` key.

```text
<outer_aggregate>( <inner_aggregate> PER ( <per_expr> WITH FILL [ FROM ( <query> ) ] [ , ... ] ) )

SELECT ... GROUP BY ... ORDER BY <expr> WITH FILL [ FROM ( <query> ) ] [ , ... ]
```

- `<per_expr>` or `<expr>`: the key to fill. Without `FROM`, it must be a field read through a
  relationship, e.g. `ordered_on.day`, and its values are that field's values in the related
  dataset, e.g. every day of a calendar.
- `FROM ( <query> )`: takes the values from a query of one column instead. Then the key can be
  any column or expression.
- Values are filled between the first and last ones with rows.
- A `PER` fills each combination of its other keys and the query's `GROUP BY`. An `ORDER BY`
  fills each combination of the keys before the filled one.
- Several keys can be filled. Rows are added for each combination of their values.
- A `PER`'s fill changes its values, not the query's rows: a group with only filled rows isn't
  added. To add rows, fill the query's `ORDER BY`.
- Filled rows have NULL values. Their other columns are NULL too, unless they're computed from
  the key, e.g. `DATE_TRUNC('month', ordered_on.day)`, or a calendar's `year` calculation
  written as `YEAR(month)` when the key is `month`.

For example, this is each region's revenue on the last day, 0 for a region without orders that
day:

```sql
SELECT
  region,
  MAX_BY(COALESCE(AGG(revenue), 0) PER (ordered_on.day WITH FILL), ordered_on.day) AS last_day_revenue
FROM orders
GROUP BY region
```

And this lists every weekday's revenue, NULL for a weekday without orders:

```sql
SELECT
  ordered_on.day,
  AGG(revenue)
FROM orders
GROUP BY 1
ORDER BY ordered_on.day WITH FILL FROM (SELECT day FROM calendar WHERE is_weekday)
```

- `COALESCE` gives filled rows a value. Some warehouses' `MAX_BY` skips NULL values.
- An `ORDER BY` key must be in the `GROUP BY`. `WITH FILL` takes no `TO` or `STEP`.
- See [Complex metrics](concepts.md#with-fill) for more examples.

## Reference data types

`REF` is a data type whose value is a row of a dataset or entity. Relationships and roles use it.

```text
REF( <dataset_or_entity> )
```

- `<dataset_or_entity>`: the name of the dataset or entity the value points to.

For example:

```yaml
roles:
  - name: customer
    datatype: REF(customer)
```

- A field with a `REF` type can be followed with [relationship traversal](#relationship-traversal).
- See [Constellations](concepts.md#7-constellations) for more examples.

## Relationship traversal

A dot after a relationship reads a field of the row it points to. MetricFlow adds the join.

Relationships are defined on datasets, but you can follow them from datasets, entities, and
constellations.

```text
<relationship> [ . <relationship> ... ] . <field>
```

- `<relationship>`: a relationship of the dataset, entity, or constellation you're querying, or of
  the one the previous relationship points to. Chain as many as you need.
- `<field>`: a column or calculation of the last dataset or entity.

For example:

```sql
SELECT
  order_id,
  customer.region,
  customer.plan.price
FROM orders
```

- Through a one-to-many relationship, a field can only be read inside `AGG`, e.g.
  `AGG(orders.revenue)` from `customers`. MetricFlow prevents double counting.
- See [Datasets](concepts.md#4-relationships) for more examples.
