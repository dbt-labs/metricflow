SELECT
  customer.region AS customer__region,
  customer.id AS customer,
  AGG(revenue) AS revenue,
  AGG(revenue_per_order) AS revenue_per_order
FROM legacy.metrics
GROUP BY ALL
