# Common patterns

How to model some common patterns in MetricFlow.

These examples name their tables directly, with `source: location:`. In a dbt project, put them under
`knowledge:` and point `source` at a model instead, e.g. `source: ref('orders')`. See [dbt](dbt.md).

Numbers like `(1)` mark the lines the notes below each example refer to.

## Schemas

### Star schema

A star schema has a fact table and many-to-one relationships dimension tables.

```yaml
datasets:
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: customer_id
        - name: product_id
        - name: sold_at
        - name: amount
    primary_key: [order_id]
    calculations:
      - name: revenue
        expr: SUM(amount)
    relationships:
      - name: customer  # (1)
        target: customers
        key: [{ name: customer_id, expr: customer_id }]
      - name: product
        target: products
        key: [{ name: product_id, expr: product_id }]
      - name: sold_on
        target: calendar
        key: [{ name: day, expr: CAST(sold_at AS DATE) }]
  - name: customers
    source:
      location: shop.customers
      columns:
        - name: customer_id
        - name: segment
    primary_key: [customer_id]
  - name: products
    source:
      location: shop.products
      columns:
        - name: product_id
        - name: category
    primary_key: [product_id]
  - name: calendar
    source:
      location: shop.calendar
      columns:
        - name: day
    primary_key: [day]
    calculations:
      - name: month
        expr: DATE_TRUNC('month', day)
```

```sql
SELECT
  sold_on.month,
  customer.segment,
  product.category,
  AGG(revenue)
FROM orders
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  DATE_TRUNC('MONTH', "sold_on"."day") AS "month",
  "customer"."segment" AS "segment",
  "product"."category" AS "category",
  SUM("orders"."amount") AS "revenue"
FROM "shop"."orders" AS "orders"
LEFT JOIN "shop"."calendar" AS "sold_on"
  ON "sold_on"."day" = CAST("orders"."sold_at" AS DATE)
LEFT JOIN "shop"."customers" AS "customer"
  ON "customer"."customer_id" = "orders"."customer_id"
LEFT JOIN "shop"."products" AS "product"
  ON "product"."product_id" = "orders"."product_id"
GROUP BY
  DATE_TRUNC('MONTH', "sold_on"."day"),
  "customer"."segment",
  "product"."category"
```

</details>

**(1)** Each dimension is a relationship from the fact.

A query only joins the dimensions it uses.

See [Relationships](concepts.md#4-relationships).

### Snowflake schema

A snowflake schema splits dimensions into more tables, e.g. products into products and categories.
Here, `orders` reaches `categories` through `products`.

```yaml
datasets:
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: product_id
        - name: amount
    primary_key: [order_id]
    calculations:
      - name: revenue
        expr: SUM(amount)
    relationships:
      - name: product
        target: products
        key: [{ name: product_id, expr: product_id }]
  - name: products
    source:
      location: shop.products
      columns:
        - name: product_id
        - name: name
        - name: category_id
    primary_key: [product_id]
    relationships:
      - name: category  # (1)
        target: categories
        key: [{ name: category_id, expr: category_id }]
  - name: categories
    source:
      location: shop.categories
      columns:
        - name: category_id
        - name: name
        - name: department
    primary_key: [category_id]
```

```sql
SELECT
  product.category.department,  -- (2)
  product.category.name AS category,
  AGG(revenue)
FROM orders
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "product_category"."department" AS "department",
  "product_category"."name" AS "category",
  SUM("orders"."amount") AS "revenue"
FROM "shop"."orders" AS "orders"
LEFT JOIN "shop"."products" AS "product"
  ON "product"."product_id" = "orders"."product_id"
LEFT JOIN "shop"."categories" AS "product_category"
  ON "product_category"."category_id" = "product"."category_id"
GROUP BY
  "product_category"."department",
  "product_category"."name"
```

</details>

**(1)** A dimension can have relationships of its own.

**(2)** A query follows them by name, e.g. `product.category.department`.

See [Multi-hop joins](concepts.md#4-relationships).

### Galaxy schema

A galaxy schema, or fact constellation, has several fact tables that share dimensions.
This is exactly what Constellations are meant for.

```yaml
constellations:
  - name: sales
    metrics:
      - name: revenue
        expr: AGG(orders.revenue)
      - name: refunded
        expr: AGG(returns.refunded)
      - name: refund_rate
        expr: AGG(refunded) / AGG(revenue)  # (1)
    roles:
      - name: customer
        datatype: REF(customers)  # (2)
      - name: day
        datatype: DATE
    facts:
      - dataset: orders
        roles:
          - { name: customer, expr: customer }
          - { name: day, expr: CAST(sold_at AS DATE) }
      - dataset: returns
        roles:
          - { name: customer, expr: customer }
          - { name: day, expr: CAST(returned_at AS DATE) }
datasets:
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: customer_id
        - name: sold_at
        - name: amount
    primary_key: [order_id]
    calculations:
      - name: revenue
        expr: SUM(amount)
    relationships:
      - name: customer
        target: customers
        key: [{ name: customer_id, expr: customer_id }]
  - name: returns
    source:
      location: shop.returns
      columns:
        - name: return_id
        - name: customer_id
        - name: returned_at
        - name: amount
    primary_key: [return_id]
    calculations:
      - name: refunded
        expr: SUM(amount)
    relationships:
      - name: customer
        target: customers
        key: [{ name: customer_id, expr: customer_id }]
  - name: customers
    source:
      location: shop.customers
      columns:
        - name: customer_id
        - name: segment
    primary_key: [customer_id]
```

```sql
SELECT
  DATE_TRUNC('month', day) AS month,
  customer.segment,
  AGG(revenue),
  AGG(refund_rate)
FROM sales
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "sales"."month" AS "month",
  "sales"."customer_segment" AS "segment",
  "sales"."revenue" AS "revenue",
  "sales"."refunded" / NULLIF("sales"."revenue", 0) AS "refund_rate"
FROM (
  SELECT
    COALESCE("orders"."month", "returns"."month") AS "month",
    COALESCE("orders"."customer_segment", "returns"."customer_segment") AS "customer_segment",
    MAX("orders"."revenue") AS "revenue",
    MAX("returns"."refunded") AS "refunded"
  FROM (
    SELECT
      CAST(DATE_TRUNC('MONTH', CAST("orders"."sold_at" AS DATE)) AS DATE) AS "month",
      "customer"."segment" AS "customer_segment",
      SUM("orders"."amount") AS "revenue"
    FROM "shop"."orders" AS "orders"
    LEFT JOIN "shop"."customers" AS "customer"
      ON "customer"."customer_id" = "orders"."customer_id"
    GROUP BY
      CAST(DATE_TRUNC('MONTH', CAST("orders"."sold_at" AS DATE)) AS DATE),
      "customer"."segment"
  ) AS "orders"
  FULL OUTER JOIN (
    SELECT
      CAST(DATE_TRUNC('MONTH', CAST("returns"."returned_at" AS DATE)) AS DATE) AS "month",
      "customer"."segment" AS "customer_segment",
      SUM("returns"."amount") AS "refunded"
    FROM "shop"."returns" AS "returns"
    LEFT JOIN "shop"."customers" AS "customer"
      ON "customer"."customer_id" = "returns"."customer_id"
    GROUP BY
      CAST(DATE_TRUNC('MONTH', CAST("returns"."returned_at" AS DATE)) AS DATE),
      "customer"."segment"
  ) AS "returns"
    ON "returns"."month" = "orders"."month"
    AND "returns"."customer_segment" = "orders"."customer_segment"
  GROUP BY
    COALESCE("orders"."month", "returns"."month"),
    COALESCE("orders"."customer_segment", "returns"."customer_segment")
) AS "sales"
```

</details>

**(1)** Metrics can combine facts.

**(2)** Each shared dimension is a role, so a query can group both facts by `customer.segment`.

Each fact is aggregated on its own, then joined on the roles, so neither fact is repeated by the other.

See [Constellations](concepts.md#7-constellations).

### Data Vault

In a Data Vault, a hub holds a business key, and satellites hold its attributes, often from different systems.
An entity models a hub: its key is the hub's key, and each satellite is a source.

```yaml
entities:
  - name: customer
    key:
      - name: id
        datatype: VARCHAR
      - name: as_of  # (1)
        datatype: TIMESTAMP
    sources:
      - dataset: sat_customer_profile
        on: customer_key = :id AND :as_of >= load_start AND (load_end IS NULL OR :as_of < load_end)  # (2)
      - dataset: sat_customer_billing
        on: customer_key = :id AND :as_of >= load_start AND (load_end IS NULL OR :as_of < load_end)
    attributes:
      - name: segment
        expr: sat_customer_profile.segment
      - name: plan
        expr: sat_customer_billing.plan
datasets:
  - name: sat_customer_profile
    source:
      location: vault.sat_customer_profile
      columns:
        - name: customer_key
        - name: segment
        - name: load_start
        - name: load_end
    primary_key:
      - customer_key
      - on: :as_of >= load_start AND (load_end IS NULL OR :as_of < load_end)  # (3)
  - name: sat_customer_billing
    source:
      location: vault.sat_customer_billing
      columns:
        - name: customer_key
        - name: plan
        - name: load_start
        - name: load_end
    primary_key:
      - customer_key
      - on: :as_of >= load_start AND (load_end IS NULL OR :as_of < load_end)
  - name: orders
    source:
      location: vault.sat_order
      columns:
        - name: order_key
        - name: customer_key
        - name: amount
        - name: sold_at
    primary_key: [order_key]
    calculations:
      - name: revenue
        expr: SUM(amount)
    relationships:
      - name: customer
        target: customer
        key:
          - { name: id, expr: customer_key }
          - { name: as_of, expr: sold_at }  # (4)
```

```sql
SELECT
  customer.segment,
  customer.plan,
  AGG(revenue)
FROM orders
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "customer"."segment" AS "segment",
  "customer_2"."plan" AS "plan",
  SUM("orders"."amount") AS "revenue"
FROM "vault"."sat_order" AS "orders"
LEFT JOIN "vault"."sat_customer_profile" AS "customer"
  ON "customer"."customer_key" = "orders"."customer_key"
  AND "orders"."sold_at" >= "customer"."load_start"
  AND (
    "customer"."load_end" IS NULL OR "orders"."sold_at" < "customer"."load_end"
  )
LEFT JOIN "vault"."sat_customer_billing" AS "customer_2"
  ON "customer_2"."customer_key" = "orders"."customer_key"
  AND "orders"."sold_at" >= "customer_2"."load_start"
  AND (
    "customer_2"."load_end" IS NULL OR "orders"."sold_at" < "customer_2"."load_end"
  )
GROUP BY
  "customer"."segment",
  "customer_2"."plan"
```

</details>

**(1)** Satellites keep a row per change, so the entity's key includes a point in time, `as_of`.

**(2)** Each source picks the satellite row valid at `:as_of`.

**(3)** The satellite's key says the same: one row per customer at a time.

**(4)** Orders pass their own time, so each order reads the customer as of the sale. Pass `CURRENT_TIMESTAMP` for the current version.

This is the same pattern as [SCD Type 2 dimensions](#scd-type-2-dimensions).

See [Entities](concepts.md#9-entities).

## Relationships

### Role-playing dimensions

The same dataset or entity can play several roles, e.g. a user is the buyer of one sale and the seller of another.

```yaml
datasets:
  - name: sales
    source:
      location: market.sales
      columns:
        - name: sale_id
        - name: buyer_id
        - name: seller_id
        - name: amount
    primary_key: [sale_id]
    calculations:
      - name: gmv
        expr: SUM(amount)
      - name: is_cross_border
        expr: buyer.country <> seller.country
    relationships:
      - name: buyer
        target: users
        key: [{ name: user_id, expr: buyer_id }]
      - name: seller  # (1)
        target: users
        key: [{ name: user_id, expr: seller_id }]
  - name: users
    source:
      location: market.users
      columns:
        - name: user_id
        - name: country
    primary_key: [user_id]
```

```sql
SELECT
  buyer.country AS buyer_country,
  seller.country AS seller_country,
  AGG(gmv)
FROM sales
WHERE is_cross_border
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "buyer"."country" AS "buyer_country",
  "seller"."country" AS "seller_country",
  SUM("sales"."amount") AS "gmv"
FROM "market"."sales" AS "sales"
LEFT JOIN "market"."users" AS "buyer"
  ON "buyer"."user_id" = "sales"."buyer_id"
LEFT JOIN "market"."users" AS "seller"
  ON "seller"."user_id" = "sales"."seller_id"
WHERE
  "buyer"."country" <> "seller"."country"
GROUP BY
  "buyer"."country",
  "seller"."country"
```

</details>

**(1)** Each role is its own relationship, with its own name. No copy of `users` is needed.

Constellation roles work the same way: two roles can reference the same dataset or entity.

```yaml
constellations:
  - name: trades
    metrics:
      - name: gmv
        expr: AGG(sales.gmv)
      - name: return_rate
        expr: AGG(returns.returned) / AGG(gmv)
    roles:
      - name: buyer
        datatype: REF(users)
      - name: seller  # (2)
        datatype: REF(users)
    facts:
      - dataset: sales
        roles:
          - { name: buyer, expr: buyer }
          - { name: seller, expr: seller }
      - dataset: returns
        roles:
          - { name: buyer, expr: customer }  # (3)
          - { name: seller, expr: merchant }
datasets:
  - name: returns
    source:
      location: market.returns
      columns:
        - name: return_id
        - name: buyer_id
        - name: seller_id
        - name: amount
    primary_key: [return_id]
    calculations:
      - name: returned
        expr: SUM(amount)
    relationships:
      - name: customer
        target: users
        key: [{ name: user_id, expr: buyer_id }]
      - name: merchant
        target: users
        key: [{ name: user_id, expr: seller_id }]
```

```sql
SELECT
  buyer.country AS buyer_country,
  seller.country AS seller_country,
  AGG(gmv),
  AGG(return_rate)
FROM trades
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "trades"."buyer_country" AS "buyer_country",
  "trades"."seller_country" AS "seller_country",
  "trades"."gmv" AS "gmv",
  "trades"."returned" / NULLIF("trades"."gmv", 0) AS "return_rate"
FROM (
  SELECT
    COALESCE("sales"."buyer_country", "returns"."buyer_country") AS "buyer_country",
    COALESCE("sales"."seller_country", "returns"."seller_country") AS "seller_country",
    MAX("sales"."gmv") AS "gmv",
    MAX("returns"."returned") AS "returned"
  FROM (
    SELECT
      "buyer"."country" AS "buyer_country",
      "seller"."country" AS "seller_country",
      SUM("sales"."amount") AS "gmv"
    FROM "market"."sales" AS "sales"
    LEFT JOIN "market"."users" AS "buyer"
      ON "buyer"."user_id" = "sales"."buyer_id"
    LEFT JOIN "market"."users" AS "seller"
      ON "seller"."user_id" = "sales"."seller_id"
    GROUP BY
      "buyer"."country",
      "seller"."country"
  ) AS "sales"
  FULL OUTER JOIN (
    SELECT
      "customer"."country" AS "buyer_country",
      "merchant"."country" AS "seller_country",
      SUM("returns"."amount") AS "returned"
    FROM "market"."returns" AS "returns"
    LEFT JOIN "market"."users" AS "customer"
      ON "customer"."user_id" = "returns"."buyer_id"
    LEFT JOIN "market"."users" AS "merchant"
      ON "merchant"."user_id" = "returns"."seller_id"
    GROUP BY
      "customer"."country",
      "merchant"."country"
  ) AS "returns"
    ON "returns"."buyer_country" = "sales"."buyer_country"
    AND "returns"."seller_country" = "sales"."seller_country"
  GROUP BY
    COALESCE("sales"."buyer_country", "returns"."buyer_country"),
    COALESCE("sales"."seller_country", "returns"."seller_country")
) AS "trades"
```

</details>

**(2)** Each role is typed as `REF(users)`.

**(3)** Each fact maps the roles to its own relationships: `returns` calls the buyer `customer`, and the seller `merchant`.

See [Relationships](concepts.md#4-relationships) and [Constellations](concepts.md#7-constellations).

### Role-playing facts

The same dataset can be a fact of a constellation more than once, each time with its own `alias` and roles.

```yaml
constellations:
  - name: marketplace
    metrics:
      - name: bought
        expr: AGG(purchases.gmv)
      - name: sold
        expr: AGG(sales.gmv)
      - name: net
        expr: AGG(sold) - AGG(bought)
    roles:
      - name: user
        datatype: REF(users)
    facts:
      - dataset: sales
        alias: purchases  # (1)
        roles:
          - { name: user, expr: buyer }  # (2)
      - dataset: sales
        roles:
          - { name: user, expr: seller }
datasets:
  - name: sales
    source:
      location: market.sales
      columns:
        - name: sale_id
        - name: buyer_id
        - name: seller_id
        - name: amount
    primary_key: [sale_id]
    calculations:
      - name: gmv
        expr: SUM(amount)
    relationships:
      - name: buyer
        target: users
        key: [{ name: user_id, expr: buyer_id }]
      - name: seller
        target: users
        key: [{ name: user_id, expr: seller_id }]
```

```sql
SELECT
  user.country,
  AGG(bought),
  AGG(sold),
  AGG(net)
FROM marketplace
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "marketplace"."user_country" AS "country",
  "marketplace"."gmv" AS "bought",
  "marketplace"."gmv_2" AS "sold",
  COALESCE("marketplace"."gmv_2", 0) - COALESCE("marketplace"."gmv", 0) AS "net"
FROM (
  SELECT
    COALESCE("purchases"."user_country", "sales"."user_country") AS "user_country",
    MAX("purchases"."gmv") AS "gmv",
    MAX("sales"."gmv_2") AS "gmv_2"
  FROM (
    SELECT
      "buyer"."country" AS "user_country",
      SUM("sales"."amount") AS "gmv"
    FROM "market"."sales" AS "sales"
    LEFT JOIN "market"."users" AS "buyer"
      ON "buyer"."user_id" = "sales"."buyer_id"
    GROUP BY
      "buyer"."country"
  ) AS "purchases"
  FULL OUTER JOIN (
    SELECT
      "seller"."country" AS "user_country",
      SUM("sales"."amount") AS "gmv_2"
    FROM "market"."sales" AS "sales"
    LEFT JOIN "market"."users" AS "seller"
      ON "seller"."user_id" = "sales"."seller_id"
    GROUP BY
      "seller"."country"
  ) AS "sales"
    ON "sales"."user_country" = "purchases"."user_country"
  GROUP BY
    COALESCE("purchases"."user_country", "sales"."user_country")
) AS "marketplace"
```

</details>

**(1)** Metrics read a fact by its alias, which defaults to the dataset's name.

**(2)** Each fact sets `user` to a different relationship, so grouping by `user.country` gives what each country bought and sold.

See [Constellations](concepts.md#7-constellations).

### Many-to-many relationships

A bridge table links two datasets many-to-many.

```yaml
datasets:
  - name: accounts
    source:
      location: saas.accounts
      columns:
        - name: account_id
        - name: mrr
    primary_key: [account_id]
    calculations:
      - name: total_mrr
        expr: SUM(mrr)
    relationships:
      - name: members  # (1)
        target: account_users
        key: [{ name: account_id, expr: account_id }]
  - name: account_users
    source:
      location: saas.account_users
      columns:
        - name: account_id
        - name: user_id
    primary_key: [account_id, user_id]
    relationships:
      - name: user  # (2)
        target: users
        key: [{ name: user_id, expr: user_id }]
  - name: users
    source:
      location: saas.users
      columns:
        - name: user_id
        - name: country
    primary_key: [user_id]
```

```sql
SELECT
  members.user.country,
  AGG(total_mrr)
FROM accounts
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "grouped"."country" AS "country",
  SUM("grouped"."total_mrr") AS "total_mrr"
FROM (
  SELECT
    "members_user"."country" AS "country",
    ANY_VALUE("accounts"."mrr") AS "total_mrr"
  FROM "saas"."accounts" AS "accounts"
  LEFT JOIN "saas"."account_users" AS "members"
    ON "members"."account_id" = "accounts"."account_id"
  LEFT JOIN "saas"."users" AS "members_user"
    ON "members_user"."user_id" = "members"."user_id"
  GROUP BY
    "members_user"."country",
    "accounts"."account_id"
) AS "grouped"
GROUP BY
  "grouped"."country"
```

</details>

**(1)** `members` binds only `account_id`, part of the bridge's key, so it's one-to-many.

**(2)** `user` is many-to-one, so `members.user.country` reads like any field.

Fan-out protection counts each account's `mrr` once per country, however many users it has there.
An account with users in two countries is in both countries' totals, so the countries' totals can sum to more than the overall total.

See [One-to-many relationships](concepts.md#5-one-to-many-relationships).

### Relationship keys that depend on other relationships

A relationship's key can read another relationship's fields.

```yaml
datasets:
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: product_id
        - name: store_id
        - name: quantity
    primary_key: [order_id]
    relationships:
      - name: store
        target: stores
        key: [{ name: store_id, expr: store_id }]
      - name: price
        target: regional_prices
        key:
          - { name: product_id, expr: product_id }
          - { name: region_id, expr: store.region_id }  # (1)
    calculations:
      - name: revenue
        expr: SUM(quantity * price.unit_price)  # (2)
  - name: stores
    source:
      location: shop.stores
      columns:
        - name: store_id
        - name: region_id
    primary_key: [store_id]
  - name: regional_prices
    source:
      location: shop.regional_prices
      columns:
        - name: product_id
        - name: region_id
        - name: unit_price
    primary_key: [product_id, region_id]
```

```sql
SELECT
  price.region_id,
  AGG(revenue)
FROM orders
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "price"."region_id" AS "region_id",
  SUM("orders"."quantity" * "price"."unit_price") AS "revenue"
FROM "shop"."orders" AS "orders"
LEFT JOIN "shop"."stores" AS "store"
  ON "store"."store_id" = "orders"."store_id"
LEFT JOIN "shop"."regional_prices" AS "price"
  ON "price"."product_id" = "orders"."product_id"
  AND "price"."region_id" = "store"."region_id"
GROUP BY
  "price"."region_id"
```

</details>

**(1)** The key reads `store.region_id`, so `stores` is joined first.

**(2)** Then `price` works like any other relationship.

### Entity-attribute-value tables

An entity-attribute-value (EAV) table has a row per attribute, instead of a column per attribute.
Here, `user_attributes` holds each user's `plan` and `industry`.

```yaml
datasets:
  - name: users
    source:
      location: app.users
      columns:
        - name: user_id
    primary_key: [user_id]
    calculations:
      - name: plan
        expr: plan_attribute.value  # (1)
      - name: industry
        expr: industry_attribute.value
      - name: user_count
        expr: COUNT(*)
    relationships:
      - name: plan_attribute
        target: user_attributes
        key:
          - { name: user_id, expr: user_id }
          - { name: attribute, expr: "'plan'" }  # (2)
      - name: industry_attribute
        target: user_attributes
        key:
          - { name: user_id, expr: user_id }
          - { name: attribute, expr: "'industry'" }
  - name: user_attributes
    source:
      location: app.user_attributes
      columns:
        - name: user_id
        - name: attribute
        - name: value
    primary_key: [user_id, attribute]  # (3)
```

```sql
SELECT
  plan,
  industry,
  AGG(user_count)
FROM users
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "plan_attribute"."value" AS "plan",
  "industry_attribute"."value" AS "industry",
  COUNT(*) AS "user_count"
FROM "app"."users" AS "users"
LEFT JOIN "app"."user_attributes" AS "plan_attribute"
  ON "plan_attribute"."user_id" = "users"."user_id"
  AND "plan_attribute"."attribute" = 'plan'
LEFT JOIN "app"."user_attributes" AS "industry_attribute"
  ON "industry_attribute"."user_id" = "users"."user_id"
  AND "industry_attribute"."attribute" = 'industry'
GROUP BY
  "plan_attribute"."value",
  "industry_attribute"."value"
```

</details>

**(1)** A calculation per attribute turns it into a column of `users`.

**(2)** Each relationship sets `attribute` to a constant.

**(3)** With `user_id`, that's the whole key, so each relationship joins at most one row.

A query only joins the attributes it uses. Cast values as needed, e.g. `CAST(seats_attribute.value AS INT)`.

See [Relationships](concepts.md#4-relationships).

### SCD Type 2 dimensions

A slowly changing dimension (SCD Type 2) keeps a row per version, each valid for a period.

```yaml
datasets:
  - name: plan_history
    source:
      location: shop.plan_history
      columns:
        - name: customer_id
        - name: plan
        - name: valid_from
        - name: valid_to
    primary_key:
      - customer_id
      - on: :as_of >= valid_from AND (valid_to IS NULL OR :as_of < valid_to)  # (1)
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: customer_id
        - name: amount
        - name: sold_at
    primary_key: [order_id]
    calculations:
      - name: revenue
        expr: SUM(amount)
    relationships:
      - name: plan_at_sale
        target: plan_history
        key:
          - { name: customer_id, expr: customer_id }
          - { name: as_of, expr: sold_at }  # (2)
      - name: current_plan
        target: plan_history
        key:
          - { name: customer_id, expr: customer_id }
          - { name: as_of, expr: CURRENT_TIMESTAMP }  # (3)
```

```sql
SELECT
  plan_at_sale.plan AS plan_at_sale,
  current_plan.plan AS current_plan,
  AGG(revenue)
FROM orders
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "plan_at_sale"."plan" AS "plan_at_sale",
  "current_plan"."plan" AS "current_plan",
  SUM("orders"."amount") AS "revenue"
FROM "shop"."orders" AS "orders"
LEFT JOIN "shop"."plan_history" AS "plan_at_sale"
  ON "plan_at_sale"."customer_id" = "orders"."customer_id"
  AND (
    "orders"."sold_at" >= "plan_at_sale"."valid_from"
    AND (
      "plan_at_sale"."valid_to" IS NULL
      OR "orders"."sold_at" < "plan_at_sale"."valid_to"
    )
  )
LEFT JOIN "shop"."plan_history" AS "current_plan"
  ON "current_plan"."customer_id" = "orders"."customer_id"
  AND (
    CURRENT_TIMESTAMP >= "current_plan"."valid_from"
    AND (
      "current_plan"."valid_to" IS NULL
      OR CURRENT_TIMESTAMP < "current_plan"."valid_to"
    )
  )
GROUP BY
  "plan_at_sale"."plan",
  "current_plan"."plan"
```

</details>

**(1)** The key is `customer_id` and a condition on `:as_of`, so together they pick one version.

**(2)** Setting `as_of` to `sold_at` gives the plan at the time of the sale.

**(3)** Setting it to `CURRENT_TIMESTAMP` gives the current plan. A query can group by either or both.

See [Key conditions](yaml_schema.md#keycondition).

### Propagating time through relationships

A key parameter can pass through a chain of relationships. Here, a time parameter is passed through
a chain of SCD2 dimensions, so each is joined at the point of time of the root table.

```yaml
datasets:
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: customer_id
        - name: amount
        - name: sold_at
    primary_key: [order_id]
    calculations:
      - name: revenue
        expr: SUM(amount)
    relationships:
      - name: customer
        target: customer_history
        key:
          - { name: customer_id, expr: customer_id }
          - { name: as_of, expr: sold_at }  # (1)
  - name: customer_history
    source:
      location: crm.customer_history
      columns:
        - name: customer_id
        - name: account_id
        - name: valid_from
        - name: valid_to
    primary_key:
      - customer_id
      - on: :as_of >= valid_from AND (valid_to IS NULL OR :as_of < valid_to)
    relationships:
      - name: account
        target: account_history
        key:
          - { name: account_id, expr: account_id }
          - { name: as_of, expr: ":as_of" }  # (2)
  - name: account_history
    source:
      location: crm.account_history
      columns:
        - name: account_id
        - name: segment
        - name: owner_id
        - name: valid_from
        - name: valid_to
    primary_key:
      - account_id
      - on: :as_of >= valid_from AND (valid_to IS NULL OR :as_of < valid_to)
    relationships:
      - name: owner
        target: rep_history
        key:
          - { name: rep_id, expr: owner_id }
          - { name: as_of, expr: ":as_of" }
  - name: rep_history
    source:
      location: crm.rep_history
      columns:
        - name: rep_id
        - name: team
        - name: valid_from
        - name: valid_to
    primary_key:
      - rep_id
      - on: :as_of >= valid_from AND (valid_to IS NULL OR :as_of < valid_to)
```

```sql
SELECT
  customer.account.segment,
  customer.account.owner.team,
  AGG(revenue)
FROM orders
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "customer_account"."segment" AS "segment",
  "customer_account_owner"."team" AS "team",
  SUM("orders"."amount") AS "revenue"
FROM "shop"."orders" AS "orders"
LEFT JOIN "crm"."customer_history" AS "customer"
  ON "customer"."customer_id" = "orders"."customer_id"
  AND (
    "orders"."sold_at" >= "customer"."valid_from"
    AND (
      "customer"."valid_to" IS NULL OR "orders"."sold_at" < "customer"."valid_to"
    )
  )
LEFT JOIN "crm"."account_history" AS "customer_account"
  ON "customer_account"."account_id" = "customer"."account_id"
  AND (
    "orders"."sold_at" >= "customer_account"."valid_from"
    AND (
      "customer_account"."valid_to" IS NULL
      OR "orders"."sold_at" < "customer_account"."valid_to"
    )
  )
LEFT JOIN "crm"."rep_history" AS "customer_account_owner"
  ON "customer_account_owner"."rep_id" = "customer_account"."owner_id"
  AND (
    "orders"."sold_at" >= "customer_account_owner"."valid_from"
    AND (
      "customer_account_owner"."valid_to" IS NULL
      OR "orders"."sold_at" < "customer_account_owner"."valid_to"
    )
  )
GROUP BY
  "customer_account"."segment",
  "customer_account_owner"."team"
```

</details>

**(1)** Orders set `as_of` to `sold_at`.

**(2)** Each relationship passes on the `:as_of` it received, so the account and rep are also the ones at the time of the sale.

Another dataset, e.g. shipments, can use the same chain with its own time, e.g. `shipped_at`.

See [Multi-hop joins](concepts.md#4-relationships).

### Fiscal and retail calendars

Report by fiscal year and period, e.g. a retail 4-5-4 calendar.
Here, `fiscal_calendar` has a row per day, with its fiscal year, quarter and period.

```yaml
datasets:
  - name: fiscal_calendar
    source:
      location: finance.fiscal_calendar
      columns:
        - name: day
        - name: fiscal_year
        - name: fiscal_quarter
        - name: fiscal_period  # (1)
    primary_key: [day]
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: amount
        - name: sold_at
    primary_key: [order_id]
    relationships:
      - name: sold_on
        target: fiscal_calendar  # (2)
        key: [{ name: day, expr: CAST(sold_at AS DATE) }]
        always_matches: true
    calculations:
      - name: revenue
        expr: SUM(amount)
      - name: revenue_last_fiscal_year
        expr: >-
          LAG(AGG(revenue)) OVER (
            PARTITION BY EXCLUDING sold_on.fiscal_year  # (3)
            ORDER BY sold_on.fiscal_year
          )
```

```sql
SELECT
  sold_on.fiscal_year,
  sold_on.fiscal_period,
  AGG(revenue),
  AGG(revenue_last_fiscal_year)
FROM orders
WHERE sold_on.fiscal_year = 2025  -- (4)
GROUP BY ALL
ORDER BY sold_on.fiscal_period
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "orders"."fiscal_year" AS "fiscal_year",
  "orders"."fiscal_period" AS "fiscal_period",
  "orders"."revenue" AS "revenue",
  "orders"."revenue_last_fiscal_year" AS "revenue_last_fiscal_year"
FROM (
  SELECT
    "windowed"."fiscal_year" AS "fiscal_year",
    "windowed"."fiscal_period" AS "fiscal_period",
    "windowed"."revenue" AS "revenue",
    "windowed"."revenue_last_fiscal_year" AS "revenue_last_fiscal_year"
  FROM (
    SELECT
      "aggregated"."fiscal_year" AS "fiscal_year",
      "aggregated"."fiscal_period" AS "fiscal_period",
      "aggregated"."revenue" AS "revenue",
      LAG("aggregated"."revenue") OVER (PARTITION BY "aggregated"."fiscal_period" ORDER BY "aggregated"."fiscal_year") AS "revenue_last_fiscal_year"
    FROM (
      SELECT
        "sold_on"."fiscal_year" AS "fiscal_year",
        "sold_on"."fiscal_period" AS "fiscal_period",
        SUM("orders"."amount") AS "revenue"
      FROM "shop"."orders" AS "orders"
      LEFT JOIN "finance"."fiscal_calendar" AS "sold_on"
        ON "sold_on"."day" = CAST("orders"."sold_at" AS DATE)
      GROUP BY
        "sold_on"."fiscal_year",
        "sold_on"."fiscal_period"
    ) AS "aggregated"
  ) AS "windowed"
  WHERE
    "windowed"."fiscal_year" = 2025
) AS "orders"
ORDER BY
  "fiscal_period"
```

</details>

**(1)** The fiscal rules live in one table, not in date math in every query.

**(2)** Orders join it by day, so queries can group by any fiscal column.

**(3)** The window is partitioned by period and ordered by year, so `LAG` reads the same period last year.

**(4)** This filter applies after the window, so 2025 still reads 2024.

See [Window functions: `OVER`](concepts.md#over).

## Metrics

### Filtered metrics

A filtered metric aggregates only some rows.

```yaml
datasets:
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: customer_id
        - name: amount
        - name: status
        - name: sold_at
    primary_key: [order_id]
    relationships:
      - name: customer
        target: customers
        key: [{ name: customer_id, expr: customer_id }]
    calculations:
      - name: revenue
        expr: SUM(amount)
      - name: refunded_revenue
        expr: SUM(amount) FILTER (WHERE status = 'refunded')  # (1)
      - name: refund_rate
        expr: AGG(refunded_revenue) / AGG(revenue)
      - name: enterprise_revenue
        expr: SUM(amount) FILTER (WHERE customer.segment = 'enterprise')  # (2)
      - name: new_customer_revenue
        expr: SUM(CASE WHEN sold_at < customer.signed_up_at + INTERVAL 30 DAY THEN amount END)  # (3)
  - name: customers
    source:
      location: shop.customers
      columns:
        - name: customer_id
        - name: segment
        - name: signed_up_at
    primary_key: [customer_id]
```

```sql
SELECT
  DATE_TRUNC('month', sold_at) AS month,
  AGG(revenue),
  AGG(refund_rate),
  AGG(enterprise_revenue),
  AGG(new_customer_revenue),
  AGG(refund_rate) FILTER (WHERE customer.segment = 'enterprise') AS enterprise_refund_rate  -- (4)
FROM orders
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  DATE_TRUNC('MONTH', "orders"."sold_at") AS "month",
  SUM("orders"."amount") AS "revenue",
  SUM("orders"."amount") FILTER(WHERE
    "orders"."status" = 'refunded') / SUM("orders"."amount") AS "refund_rate",
  SUM("orders"."amount") FILTER(WHERE
    "customer"."segment" = 'enterprise') AS "enterprise_revenue",
  SUM(
    CASE
      WHEN "orders"."sold_at" < "customer"."signed_up_at" + INTERVAL '30' DAY
      THEN "orders"."amount"
    END
  ) AS "new_customer_revenue",
  SUM("orders"."amount") FILTER(WHERE
    "orders"."status" = 'refunded' AND "customer"."segment" = 'enterprise') / SUM("orders"."amount") FILTER(WHERE
    "customer"."segment" = 'enterprise') AS "enterprise_refund_rate"
FROM "shop"."orders" AS "orders"
LEFT JOIN "shop"."customers" AS "customer"
  ON "customer"."customer_id" = "orders"."customer_id"
GROUP BY
  DATE_TRUNC('MONTH', "orders"."sold_at")
```

</details>

**(1)** `FILTER (WHERE ...)` aggregates only matching rows.

**(2)** A filter can read a relationship, like the customer's segment. MetricFlow adds the join.

**(3)** `SUM(CASE ...)` also works, e.g. on warehouses without `FILTER`. Here, revenue in a customer's first 30 days.

**(4)** A query can filter a calculation too. Here, both parts of `refund_rate` count enterprise customers only.

See [Predefined aggregations](sql_extensions.md#predefined-aggregations).

### Share of a subtotal

A product's share of its category is its revenue divided by its category's.
`PARTITION BY EXCLUDING` names what to add up over, and keeps everything else the query groups by.

```yaml
datasets:
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: product_id
        - name: amount
        - name: sold_at
    primary_key: [order_id]
    relationships:
      - name: product
        target: products
        key: [{ name: product_id, expr: product_id }]
    calculations:
      - name: revenue
        expr: SUM(amount)
      - name: share_of_category
        expr: AGG(revenue) / SUM(AGG(revenue)) OVER (PARTITION BY EXCLUDING product.name)  # (1)
      - name: share_of_total
        expr: AGG(revenue) / SUM(AGG(revenue)) OVER (PARTITION BY EXCLUDING product.name, product.category)  # (2)
  - name: products
    source:
      location: shop.products
      columns:
        - name: product_id
        - name: name
        - name: category
    primary_key: [product_id]
```

```sql
SELECT
  DATE_TRUNC('month', sold_at) AS month,
  product.category,
  product.name,
  AGG(revenue),
  AGG(share_of_category),
  AGG(share_of_total)
FROM orders
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "aggregated"."month" AS "month",
  "aggregated"."category" AS "category",
  "aggregated"."name" AS "name",
  "aggregated"."revenue" AS "revenue",
  "aggregated"."revenue" / SUM("aggregated"."revenue") OVER (PARTITION BY "aggregated"."month", "aggregated"."category") AS "share_of_category",
  "aggregated"."revenue" / SUM("aggregated"."revenue") OVER (PARTITION BY "aggregated"."month") AS "share_of_total"
FROM (
  SELECT
    DATE_TRUNC('MONTH', "orders"."sold_at") AS "month",
    "product"."category" AS "category",
    "product"."name" AS "name",
    SUM("orders"."amount") AS "revenue"
  FROM "shop"."orders" AS "orders"
  LEFT JOIN "shop"."products" AS "product"
    ON "product"."product_id" = "orders"."product_id"
  GROUP BY
    DATE_TRUNC('MONTH', "orders"."sold_at"),
    "product"."category",
    "product"."name"
) AS "aggregated"
```

</details>

**(1)** Adds up over products, keeping the category: each product's share of its category.

**(2)** Adds up over categories too: each product's share of the total.
The query's other groups still apply, so here it's the share of each month's total.

See [Window functions](concepts.md#over).

### Semi-additive metrics

A balance is a snapshot. It can be added it up across accounts, but not over time.

```yaml
datasets:
  - name: balances
    source:
      location: finance.daily_balances
      columns:
        - name: account_id
        - name: balance_date
        - name: balance
    primary_key: [account_id, balance_date]
    calculations:
      - name: closing_balance
        expr: MAX_BY(SUM(balance) PER (balance_date), balance_date)  # (1)
      - name: last_balance_per_account
        expr: SUM(MAX_BY(balance, balance_date) PER (account_id))  # (2)
```

```sql
SELECT
  DATE_TRUNC('month', balance_date) AS month,
  AGG(closing_balance),
  AGG(last_balance_per_account)
FROM balances
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "grouped"."month" AS "month",
  ARG_MAX("grouped"."closing_balance", "grouped"."_per_column_1") FILTER(WHERE
    "grouped"."_group_id" = 1) AS "closing_balance",
  SUM("grouped"."last_balance_per_account") FILTER(WHERE
    "grouped"."_group_id" = 2) AS "last_balance_per_account"
FROM (
  SELECT
    DATE_TRUNC('MONTH', "balances"."balance_date") AS "month",
    "balances"."balance_date" AS "_per_column_1",
    SUM("balances"."balance") AS "closing_balance",
    ARG_MAX("balances"."balance", "balances"."balance_date") AS "last_balance_per_account",
    GROUPING("balances"."balance_date") * 2 + GROUPING("balances"."account_id") AS "_group_id"
  FROM "finance"."daily_balances" AS "balances"
  GROUP BY
    GROUPING SETS (
      (DATE_TRUNC('MONTH', "balances"."balance_date"), "balances"."balance_date"),
      (DATE_TRUNC('MONTH', "balances"."balance_date"), "balances"."account_id")
    )
) AS "grouped"
GROUP BY
  "grouped"."month"
```

</details>

**(1)** The total on the period's last day: sum the accounts each day, then keep the last day.

**(2)** Or, each account's latest balance in the period, summed.
This also counts accounts with no row on the last day, e.g. one closed mid-month.

See [Multi-level aggregation](concepts.md#per).

### Ratios across two facts

A conversion rate divides orders by sessions, two datasets that can't be joined row by row.
A constellation aggregates each separately, then joins them on shared roles.

```yaml
constellations:
  - name: web_funnel
    metrics:
      - name: sessions
        expr: AGG(sessions.session_count)
      - name: orders
        expr: AGG(orders.order_count)
      - name: conversion_rate
        expr: COALESCE(AGG(orders), 0) / AGG(sessions)  # (1)
      - name: revenue_per_session
        expr: COALESCE(AGG(orders.revenue), 0) / AGG(sessions)
    roles:
      - name: day  # (2)
        datatype: DATE
      - name: channel
    facts:
      - dataset: sessions
        roles:
          - { name: day, expr: "CAST(started_at AS DATE)" }
          - { name: channel, expr: channel }
      - dataset: orders
        roles:
          - { name: day, expr: "CAST(sold_at AS DATE)" }
          - { name: channel, expr: channel }
datasets:
  - name: sessions
    source:
      location: web.sessions
      columns:
        - name: session_id
        - name: started_at
        - name: channel
    primary_key: [session_id]
    calculations:
      - name: session_count
        expr: COUNT(*)
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: sold_at
        - name: channel
        - name: amount
    primary_key: [order_id]
    calculations:
      - name: order_count
        expr: COUNT(*)
      - name: revenue
        expr: SUM(amount)
```

```sql
SELECT
  DATE_TRUNC('week', day) AS week,
  channel,
  AGG(conversion_rate),
  AGG(revenue_per_session)
FROM web_funnel
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "web_funnel"."week" AS "week",
  "web_funnel"."channel" AS "channel",
  COALESCE("web_funnel"."order_count", 0) / NULLIF("web_funnel"."session_count", 0) AS "conversion_rate",
  COALESCE("web_funnel"."revenue", 0) / NULLIF("web_funnel"."session_count", 0) AS "revenue_per_session"
FROM (
  SELECT
    COALESCE("orders"."week", "sessions"."week") AS "week",
    COALESCE("orders"."channel", "sessions"."channel") AS "channel",
    MAX("orders"."order_count") AS "order_count",
    MAX("sessions"."session_count") AS "session_count",
    MAX("orders"."revenue") AS "revenue"
  FROM (
    SELECT
      CAST(DATE_TRUNC('WEEK', CAST("orders"."sold_at" AS DATE)) AS DATE) AS "week",
      "orders"."channel" AS "channel",
      COUNT(*) AS "order_count",
      SUM("orders"."amount") AS "revenue"
    FROM "shop"."orders" AS "orders"
    GROUP BY
      CAST(DATE_TRUNC('WEEK', CAST("orders"."sold_at" AS DATE)) AS DATE),
      "orders"."channel"
  ) AS "orders"
  FULL OUTER JOIN (
    SELECT
      CAST(DATE_TRUNC('WEEK', CAST("sessions"."started_at" AS DATE)) AS DATE) AS "week",
      "sessions"."channel" AS "channel",
      COUNT(*) AS "session_count"
    FROM "web"."sessions" AS "sessions"
    GROUP BY
      CAST(DATE_TRUNC('WEEK', CAST("sessions"."started_at" AS DATE)) AS DATE),
      "sessions"."channel"
  ) AS "sessions"
    ON "sessions"."week" = "orders"."week" AND "sessions"."channel" = "orders"."channel"
  GROUP BY
    COALESCE("orders"."week", "sessions"."week"),
    COALESCE("orders"."channel", "sessions"."channel")
) AS "web_funnel"
```

</details>

**(1)** A week with sessions but no orders has a NULL order count. `COALESCE` reports its rate as 0 instead.

**(2)** Each fact maps its own time to `day`. Queries can group by any expression of it, e.g. the week.

See [Constellations](concepts.md#7-constellations).

### Average of per-entity totals

Some metrics require multiple stages of aggregation.

```yaml
datasets:
  - name: sales
    source:
      location: food.truck_sales
      columns:
        - name: sale_id
        - name: truck_id
        - name: sold_at
        - name: amount
    primary_key: [sale_id]
    relationships:
      - name: truck
        target: trucks
        key: [{ name: truck_id, expr: truck_id }]
    calculations:
      - name: revenue
        expr: SUM(amount)
      - name: avg_daily_revenue_per_truck
        expr: AVG(AGG(revenue) PER (truck_id, CAST(sold_at AS DATE)))  # (1)
  - name: trucks
    source:
      location: food.trucks
      columns:
        - name: truck_id
        - name: city
    primary_key: [truck_id]
```

```sql
SELECT
  DATE_TRUNC('month', sold_at) AS month,
  truck.city,
  AGG(avg_daily_revenue_per_truck),
  AVG(COUNT(*) PER (truck_id)) AS avg_sales_per_truck  -- (2)
FROM sales
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "grouped"."month" AS "month",
  "grouped"."city" AS "city",
  AVG("grouped"."avg_daily_revenue_per_truck") FILTER(WHERE
    "grouped"."_group_id" = 0) AS "avg_daily_revenue_per_truck",
  AVG("grouped"."avg_sales_per_truck") FILTER(WHERE
    "grouped"."_group_id" = 1) AS "avg_sales_per_truck"
FROM (
  SELECT
    DATE_TRUNC('MONTH', "sales"."sold_at") AS "month",
    "truck"."city" AS "city",
    SUM("sales"."amount") AS "avg_daily_revenue_per_truck",
    COUNT(*) AS "avg_sales_per_truck",
    GROUPING(CAST("sales"."sold_at" AS DATE)) AS "_group_id"
  FROM "food"."truck_sales" AS "sales"
  LEFT JOIN "food"."trucks" AS "truck"
    ON "truck"."truck_id" = "sales"."truck_id"
  GROUP BY
    GROUPING SETS (
      (
        DATE_TRUNC('MONTH', "sales"."sold_at"),
        "truck"."city",
        "sales"."truck_id",
        CAST("sales"."sold_at" AS DATE)
      ),
      (DATE_TRUNC('MONTH', "sales"."sold_at"), "truck"."city", "sales"."truck_id")
    )
) AS "grouped"
GROUP BY
  "grouped"."month",
  "grouped"."city"
```

</details>

**(1)** Sum revenue per truck and day, then average those: the typical truck's daily revenue.

**(2)** Queries can use `PER` too: here, the average number of sales per truck.

Only days with sales count. To count idle days as 0, use `WITH FILL` with a calendar.

See [Multi-level aggregation](concepts.md#per) and [Spines](concepts.md#with-fill).

### Period over period and year to date

Compare each month's revenue with the same month last year, and keep a running total for the year.
Here, `calendar` has a row per day, with `month` computed from the day, and `year` from the month.

```yaml
datasets:
  - name: calendar
    source:
      location: shop.calendar
      columns:
        - name: day
    primary_key: [day]
    calculations:
      - name: month
        expr: DATE_TRUNC('month', day)
      - name: year
        expr: YEAR(month)  # (3)
  - name: orders
    source:
      location: shop.orders
      columns:
        - name: order_id
        - name: amount
        - name: sold_at
    primary_key: [order_id]
    relationships:
      - name: sold_on
        target: calendar
        key: [{ name: day, expr: CAST(sold_at AS DATE) }]
        always_matches: true
    calculations:
      - name: revenue
        expr: SUM(amount)
      - name: revenue_last_year
        expr: >-
          SUM(
            LAG(AGG(revenue), 12) OVER (  # (1)
              PARTITION BY EXCLUDING sold_on.month
              ORDER BY sold_on.month
            )
            PER (sold_on.month WITH FILL)  # (2)
          )
```

```sql
SELECT
  sold_on.year,
  sold_on.month,
  AGG(revenue),
  AGG(revenue_last_year),
  AGG(revenue) / AGG(revenue_last_year) - 1 AS yoy_growth,  -- (4)
  SUM(AGG(revenue)) OVER (PARTITION BY sold_on.year ORDER BY sold_on.month) AS revenue_ytd  -- (5)
FROM orders
WHERE sold_on.month >= DATE '2025-01-01'  -- (6)
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "windowed"."year" AS "year",
  "windowed"."month" AS "month",
  "windowed"."revenue" AS "revenue",
  "windowed"."revenue_last_year" AS "revenue_last_year",
  "windowed"."yoy_growth" AS "yoy_growth",
  SUM("windowed"."_agg") OVER (PARTITION BY "windowed"."year" ORDER BY "windowed"."month") AS "revenue_ytd"
FROM (
  SELECT
    "grouped"."year" AS "year",
    "grouped"."month" AS "month",
    MAX("grouped"."revenue") AS "revenue",
    SUM("grouped"."revenue_last_year") AS "revenue_last_year",
    MAX("grouped"."revenue") / SUM("grouped"."revenue_last_year") - 1 AS "yoy_growth",
    MAX("grouped"."revenue") AS "_agg"
  FROM (
    WITH "_unfilled" AS (
      SELECT
        YEAR(DATE_TRUNC('MONTH', "sold_on"."day")) AS "year",
        DATE_TRUNC('MONTH', "sold_on"."day") AS "month",
        SUM("orders"."amount") AS "revenue",
        COUNT(*) AS "_rows"
      FROM "shop"."orders" AS "orders"
      LEFT JOIN "shop"."calendar" AS "sold_on"
        ON "sold_on"."day" = CAST("orders"."sold_at" AS DATE)
      GROUP BY
        YEAR(DATE_TRUNC('MONTH', "sold_on"."day")),
        DATE_TRUNC('MONTH', "sold_on"."day")
    )
    SELECT
      "filled"."year" AS "year",
      "filled"."month" AS "month",
      "filled"."revenue" AS "revenue",
      LAG("filled"."revenue", 12) OVER (ORDER BY "filled"."month") AS "revenue_last_year",
      "filled"."_rows" AS "_rows"
    FROM (
      SELECT
        COALESCE("_unfilled"."year", "keys"."year") AS "year",
        COALESCE("_unfilled"."month", "keys"."month") AS "month",
        "_unfilled"."revenue" AS "revenue",
        "_unfilled"."_rows" AS "_rows"
      FROM (
        SELECT
          YEAR("spine"."_fill_col") AS "year",
          "spine"."_fill_col" AS "month"
        FROM (
          SELECT DISTINCT
            DATE_TRUNC('MONTH', "sold_on"."day") AS "_fill_col"
          FROM "shop"."calendar" AS "sold_on"
        ) AS "spine"
        WHERE
          "spine"."_fill_col" BETWEEN (
            SELECT
              MIN("month")
            FROM "_unfilled"
          ) AND (
            SELECT
              MAX("month")
            FROM "_unfilled"
          )
      ) AS "keys"
      FULL OUTER JOIN "_unfilled"
        ON "_unfilled"."month" = "keys"."month"
        AND "_unfilled"."year" IS NOT DISTINCT FROM "keys"."year"
    ) AS "filled"
  ) AS "grouped"
  GROUP BY
    "grouped"."year",
    "grouped"."month"
  HAVING
    NOT MAX("grouped"."_rows") IS NULL
) AS "windowed"
WHERE
  "windowed"."month" >= CAST('2025-01-01' AS DATE)
```

</details>

**(1)** `LAG(..., 12)` reads the value 12 months back.

**(2)** `WITH FILL` adds months without orders, so `LAG` always steps back exactly 12 months.

**(3)** Because `year` is computed from `month`, excluding the month excludes the year too, so `LAG` can reach last year.
With `YEAR(day)`, the window would be split by year.

**(4)** Calculations combine like any aggregate: here, growth over last year.

**(5)** A running total, partitioned by year, gives year to date. For month to date, group by day and partition by month.

**(6)** This filter applies after the window, so January 2025 still reads January 2024.

See [Spines: `WITH FILL`](concepts.md#with-fill).

### Daily, weekly and monthly active users

Count distinct active users each day, and over the last 7 and 30 days.
Distinct counts don't add up, so summing daily counts over 7 days counts a user once per active day.
Instead, check each user on each day, then count the users.

```yaml
datasets:
  - name: calendar
    source:
      location: shop.calendar
      columns:
        - name: day
    primary_key: [day]
  - name: events
    source:
      location: web.events
      columns:
        - name: event_id
        - name: user_id
        - name: occurred_at
    primary_key: [event_id]
    relationships:
      - name: active_on
        target: calendar
        key: [{ name: day, expr: CAST(occurred_at AS DATE) }]
        always_matches: true
    calculations:
      - name: event_count
        expr: COUNT(*)
      - name: active_users
        expr: COUNT(DISTINCT user_id)
      - name: active_users_7d
        expr: >-
          COUNT(  # (3)
            MAX(AGG(event_count)) OVER (  # (2)
              PARTITION BY EXCLUDING active_on.day
              ORDER BY active_on.day
              RANGE BETWEEN INTERVAL 6 DAY PRECEDING AND CURRENT ROW
            )
            PER (user_id, active_on.day WITH FILL)  # (1)
          )
      - name: active_users_30d
        expr: >-
          COUNT(
            MAX(AGG(event_count)) OVER (
              PARTITION BY EXCLUDING active_on.day
              ORDER BY active_on.day
              RANGE BETWEEN INTERVAL 29 DAY PRECEDING AND CURRENT ROW
            )
            PER (user_id, active_on.day WITH FILL)
          )
```

```sql
SELECT
  active_on.day,
  AGG(active_users) AS dau,
  AGG(active_users_7d) AS wau,
  AGG(active_users_30d) AS mau
FROM events
GROUP BY ALL
```

<details><summary>Compiled SQL</summary>

```sql
SELECT
  "grouped"."day" AS "day",
  MAX("grouped"."dau") FILTER(WHERE
    "grouped"."_group_id" = 1) AS "dau",
  COUNT("grouped"."wau") FILTER(WHERE
    "grouped"."_group_id" = 0) AS "wau",
  COUNT("grouped"."mau") FILTER(WHERE
    "grouped"."_group_id" = 0) AS "mau"
FROM (
  WITH "_unfilled" AS (
    SELECT
      CAST("events"."occurred_at" AS DATE) AS "day",
      "events"."user_id" AS "user_id",
      COUNT(DISTINCT "events"."user_id") AS "dau",
      COUNT(*) AS "event_count",
      COUNT(*) AS "_rows",
      GROUPING("events"."user_id") AS "_fill_grouping_0",
      GROUPING(CAST("events"."occurred_at" AS DATE)) * 2 + GROUPING("events"."user_id") AS "_fill_set"
    FROM "web"."events" AS "events"
    GROUP BY
      GROUPING SETS (
        (CAST("events"."occurred_at" AS DATE)),
        (CAST("events"."occurred_at" AS DATE), "events"."user_id")
      )
  )
  SELECT
    "filled"."day" AS "day",
    "filled"."dau" AS "dau",
    MAX("filled"."event_count") OVER (
      PARTITION BY "filled"."user_id", "filled"."_fill_grouping_0"
      ORDER BY "filled"."day"
      RANGE BETWEEN INTERVAL '6' DAY PRECEDING AND CURRENT ROW
    ) AS "wau",
    MAX("filled"."event_count") OVER (
      PARTITION BY "filled"."user_id", "filled"."_fill_grouping_0"
      ORDER BY "filled"."day"
      RANGE BETWEEN INTERVAL '29' DAY PRECEDING AND CURRENT ROW
    ) AS "mau",
    "filled"."_rows" AS "_rows",
    "filled"."_fill_grouping_0" AS "_group_id"
  FROM (
    SELECT
      COALESCE("_unfilled"."day", "keys"."day") AS "day",
      COALESCE("_unfilled"."user_id", "keys"."user_id") AS "user_id",
      COALESCE("_unfilled"."_fill_grouping_0", "keys"."_fill_grouping_0") AS "_fill_grouping_0",
      "_unfilled"."dau" AS "dau",
      "_unfilled"."event_count" AS "event_count",
      "_unfilled"."_rows" AS "_rows"
    FROM (
      SELECT
        "spine"."_fill_col" AS "day",
        (
          SELECT
            "user_id"
          FROM "_unfilled"
          WHERE
            FALSE
        ) AS "user_id",
        1 AS "_fill_grouping_0",
        1 AS "_fill_set"
      FROM (
        SELECT DISTINCT
          "active_on"."day" AS "_fill_col"
        FROM "shop"."calendar" AS "active_on"
      ) AS "spine"
      WHERE
        "spine"."_fill_col" BETWEEN (
          SELECT
            MIN("day")
          FROM "_unfilled"
        ) AND (
          SELECT
            MAX("day")
          FROM "_unfilled"
        )
      UNION ALL
      SELECT
        "spine"."_fill_col" AS "day",
        "parts"."user_id",
        0 AS "_fill_grouping_0",
        0 AS "_fill_set"
      FROM (
        SELECT DISTINCT
          "active_on"."day" AS "_fill_col"
        FROM "shop"."calendar" AS "active_on"
      ) AS "spine"
      CROSS JOIN (
        SELECT DISTINCT
          "user_id"
        FROM "_unfilled"
        WHERE
          NOT "day" IS NULL AND "_fill_set" = 0
      ) AS "parts"
      WHERE
        "spine"."_fill_col" BETWEEN (
          SELECT
            MIN("day")
          FROM "_unfilled"
        ) AND (
          SELECT
            MAX("day")
          FROM "_unfilled"
        )
    ) AS "keys"
    FULL OUTER JOIN "_unfilled"
      ON "_unfilled"."day" = "keys"."day"
      AND "_unfilled"."user_id" IS NOT DISTINCT FROM "keys"."user_id"
      AND "_unfilled"."_fill_set" = "keys"."_fill_set"
  ) AS "filled"
) AS "grouped"
GROUP BY
  "grouped"."day"
HAVING
  NOT MAX("grouped"."_rows") FILTER(WHERE
    "grouped"."_group_id" = 0) IS NULL
```

</details>

**(1)** One row per user and day, including days the user wasn't active.

**(2)** For each user and day, this is NULL unless the user had an event in the last 7 days.

**(3)** `COUNT` counts the users that aren't NULL: each active user once.

This makes a row per user per day, so it's costly over many users and a long history. Filtering by day doesn't make it smaller.

See [`OVER`, `PER`, and `WITH FILL` together](concepts.md#with-fill).
