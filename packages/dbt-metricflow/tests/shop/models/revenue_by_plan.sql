{{ config(materialized='table', metricflow=true) }}

SELECT customer.plan, AGG(revenue) AS revenue
FROM sales
GROUP BY ALL
