-- One row per day: order counts and order value.
{{ config(metricflow=true) }}

SELECT
    ordered_on.day AS metric_time_day,
    AGG(orders) AS orders,
    AGG(new_customer_orders) AS new_customer_orders,
    AGG(order_total) AS order_total,
    AGG(food_orders) AS food_orders,
    AGG(drink_orders) AS drink_orders
FROM sales
GROUP BY ALL
