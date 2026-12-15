---
label: Glossary
description: What the jaffle shop's metrics mean, which ones not to confuse, and how to slice them.
---

# Glossary

The jaffle shop sells jaffles (food) and beverages (drinks) out of two active locations,
Brooklyn and Philadelphia. Four more shops exist in the data but have never taken an order.
Everything below is queryable from the [sales](constellation:sales) constellation unless it
says otherwise.

## Money

[Revenue](metric:sales:revenue) is the sum of menu prices across order line items, and it
excludes tax. [Order total](metric:sales:order_total) is what the customer actually paid, so
it **includes** tax. The difference is [tax paid](metric:sales:tax_paid), with
[subtotal](metric:sales:subtotal) being the pre-tax figure at order grain.

If you want "how much did we sell", use revenue. If you want "how much money came in", use
order total.

[Order cost](metric:sales:order_cost) is the supply-side cost of fulfilling orders, rolled up
from [supplies](dataset:supplies) through [order items](dataset:order_items).
[Order gross profit](metric:sales:order_gross_profit) is revenue minus that cost — it reads
two different tables, which is why it has to be a defined metric rather than something you
write in a query.

## Counts

[Orders](metric:sales:orders) counts rows in [orders](dataset:orders).
[New customers](metric:sales:new_customer_orders) counts only the orders that were a
customer's first, so it is a count of *orders*, not of people. For people, use
[customers](metric:sales:customers).

[Large orders](metric:sales:large_orders) is orders of 20 or more. The threshold is part of
the metric, not something you pass in.

## Tweets

[Tweets](metric:sales:tweets) counts tweets about the shop, and
[complaints](metric:sales:complaints) counts the negative ones. A tweet names a customer but
not an order, so tweets can't be joined to orders. Both share a customer and a day, so
[complaints per 100 orders](metric:sales:complaints_per_100_orders) can still compare them.

## Food vs. drink

An order is a [food order](metric:sales:food_orders) if it contains at least one food item,
and a [drink order](metric:sales:drink_orders) if it contains at least one drink item. Most
orders are both, so these two do **not** sum to [orders](metric:sales:orders).

Revenue split by food and drink is not a separate metric — filter
[revenue](metric:sales:revenue) by the `product` role, which does sum correctly:

```sql
SELECT AGG(revenue) FILTER (WHERE product.is_food_item)  AS food_revenue,
       AGG(revenue) FILTER (WHERE product.is_drink_item) AS drink_revenue
FROM sales
```

## Customer lifetime value

There is no separate "lifetime spend" metric, because lifetime spend is not a different
measurement from [order total](metric:sales:order_total) — it is the same sum grouped by
customer:

```sql
SELECT customer.id,
       AGG(orders)                            AS lifetime_orders,
       AGG(order_total)                       AS lifetime_spend,
       AGG(subtotal) / NULLIF(AGG(orders), 0) AS average_order_value
FROM sales GROUP BY ALL
```

Watch the time grain here. Grouping customer metrics by time uses the customer's **first**
order date, not the date of the spend, because that is what the
[customer](entity:customer) concept carries. For a time series of sales, group revenue by
`ordered_on` instead.

## Slicing

Every metric can be grouped by the constellation's roles:

- `ordered_on` — a reference to the [calendar](dataset:calendar), so `ordered_on.day`,
  `.month`, `.quarter` and `.year` all work, and `WITH FILL` can add rows for days with no
  orders.
- `ordered_at` — the raw timestamp, when you want the exact moment.
- `customer` — a reference to the [customer](entity:customer) entity, so `customer.type`
  (`new` or `returning`) and `customer.name` work from any fact.
- `location` — only orders and locations carry one. Tweets don't.
- `product` — only line items carry one.

A fact that does not provide a role contributes NULL when you group by it. That is why
grouping by `location` shows the four dormant shops with a tax rate but no order total, and
why customer metrics sliced by `ordered_on` key off the first order date.
