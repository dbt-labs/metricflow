-- One row per day: revenue, split by food and drink.
{{ config(metricflow=true) }}

SELECT
    ordered_on.day AS metric_time_day,

    AGG(revenue) AS revenue,

    -- `revenue` + a filter, rather than a second metric
    AGG(revenue) FILTER (WHERE product.is_food_item) AS food_revenue,
    AGG(revenue) FILTER (WHERE product.is_drink_item) AS drink_revenue,

    -- `revenue` + a ratio, rather than v1's `type: ratio`
    AGG(revenue) FILTER (WHERE product.is_food_item)
        / NULLIF(AGG(revenue), 0) AS food_revenue_pct,
    AGG(revenue) FILTER (WHERE product.is_drink_item)
        / NULLIF(AGG(revenue), 0) AS drink_revenue_pct

FROM sales
GROUP BY ALL
