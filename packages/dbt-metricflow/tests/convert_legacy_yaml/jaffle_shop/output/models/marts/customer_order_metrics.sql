SELECT
  customer.id AS customer,
  AGG(count_lifetime_orders) AS count_lifetime_orders,
  AGG(lifetime_spend_pretax) AS lifetime_spend_pretax,
  AGG(average_order_value) AS average_order_value
FROM legacy.metrics
GROUP BY ALL
