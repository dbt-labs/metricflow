SELECT
  DATE_TRUNC('DAY', metric_time) AS metric_time__day,
  "order".channel AS order__channel,
  AGG(line_count) AS line_count
FROM legacy.metrics
WHERE
  "order".channel = 'web'
GROUP BY ALL
ORDER BY
  line_count DESC
LIMIT 100
