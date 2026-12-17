SELECT
  DATE_TRUNC('DAY', metric_time) AS metric_time__day,
  AGG(revenue) AS revenue,
  AGG(food_revenue) AS food_revenue,
  AGG(drink_revenue) AS drink_revenue
FROM legacy.metrics
GROUP BY ALL
