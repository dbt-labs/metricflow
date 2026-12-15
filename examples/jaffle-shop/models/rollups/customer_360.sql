-- One row per customer: who they are, when they ordered, and what they spent.
{{ config(metricflow=true) }}

SELECT
    customer.id AS customer_id,
    customer.name AS customer_name,
    customer.type AS customer_type,
    customer.first_ordered_at AS first_ordered_at,
    customer.last_ordered_at AS last_ordered_at,

    AGG(orders) AS count_lifetime_orders,
    AGG(subtotal) AS lifetime_spend_pretax,
    AGG(order_total) AS lifetime_spend,

    AGG(subtotal) / NULLIF(AGG(orders), 0) AS average_order_value

FROM sales
GROUP BY ALL
