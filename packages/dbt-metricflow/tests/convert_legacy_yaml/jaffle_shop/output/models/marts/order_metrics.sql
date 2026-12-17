SELECT
  DATE_TRUNC('DAY', metric_time) AS metric_time__day,
  AGG(orders) AS orders,
  AGG(new_customer_orders) AS new_customer_orders,
  AGG(order_total) AS order_total,
  AGG(food_orders) AS food_orders,
  AGG(drink_orders) AS drink_orders
FROM legacy.metrics
GROUP BY ALL
