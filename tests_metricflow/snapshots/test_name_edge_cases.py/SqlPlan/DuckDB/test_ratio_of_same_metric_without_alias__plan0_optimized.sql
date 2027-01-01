test_name: test_ratio_of_same_metric_without_alias
test_filename: test_name_edge_cases.py
docstring:
  Check the SQL for ratios where both inputs are the same metric with different filters, and have no alias.
sql_engine: DuckDB
---
-- Combine Aggregated Outputs
-- Write to DataTable
WITH sma_32007_cte AS (
  -- Read Elements From Semantic Model 'bookings_source'
  -- Metric Time Dimension 'ds'
  SELECT
    DATE_TRUNC('day', ds) AS metric_time__day
    , is_instant AS booking__is_instant
    , booking_value AS __total_booking_value
  FROM ***************************.fct_bookings bookings_source_src_32000
)

, cm_11_cte AS (
  -- Read From CTE For node_id=sma_32007
  -- Select: ['__total_booking_value', 'metric_time__day']
  -- Select: ['__total_booking_value', 'metric_time__day']
  -- Aggregate Inputs for Simple Metrics
  -- Compute Metrics via Expressions
  SELECT
    metric_time__day
    , SUM(__total_booking_value) AS total_booking_value
  FROM sma_32007_cte
  GROUP BY
    metric_time__day
)

SELECT
  COALESCE(subq_36.metric_time__day, subq_45.metric_time__day) AS metric_time__day
  , MAX(CAST(subq_36.instant_booking_value_share__numerator AS DOUBLE) / CAST(NULLIF(subq_36.total_booking_value, 0) AS DOUBLE)) AS instant_booking_value_share
  , MAX(CAST(subq_45.non_instant_booking_value_share__numerator AS DOUBLE) / CAST(NULLIF(subq_45.total_booking_value, 0) AS DOUBLE)) AS non_instant_booking_value_share
FROM (
  -- Combine Aggregated Outputs
  SELECT
    COALESCE(subq_30.metric_time__day, cm_11_cte.metric_time__day) AS metric_time__day
    , MAX(subq_30.instant_booking_value_share__numerator) AS instant_booking_value_share__numerator
    , MAX(cm_11_cte.total_booking_value) AS total_booking_value
  FROM (
    -- Constrain Output with WHERE
    -- Select: ['__total_booking_value', 'metric_time__day']
    -- Aggregate Inputs for Simple Metrics
    -- Compute Metrics via Expressions
    SELECT
      metric_time__day
      , SUM(total_booking_value) AS instant_booking_value_share__numerator
    FROM (
      -- Read From CTE For node_id=sma_32007
      -- Select: ['__total_booking_value', 'booking__is_instant', 'metric_time__day']
      SELECT
        metric_time__day
        , booking__is_instant
        , __total_booking_value AS total_booking_value
      FROM sma_32007_cte
    ) subq_26
    WHERE booking__is_instant
    GROUP BY
      metric_time__day
  ) subq_30
  FULL OUTER JOIN
    cm_11_cte
  ON
    subq_30.metric_time__day = cm_11_cte.metric_time__day
  GROUP BY
    COALESCE(subq_30.metric_time__day, cm_11_cte.metric_time__day)
) subq_36
FULL OUTER JOIN (
  -- Combine Aggregated Outputs
  SELECT
    COALESCE(subq_43.metric_time__day, cm_11_cte.metric_time__day) AS metric_time__day
    , MAX(subq_43.non_instant_booking_value_share__numerator) AS non_instant_booking_value_share__numerator
    , MAX(cm_11_cte.total_booking_value) AS total_booking_value
  FROM (
    -- Constrain Output with WHERE
    -- Select: ['__total_booking_value', 'metric_time__day']
    -- Aggregate Inputs for Simple Metrics
    -- Compute Metrics via Expressions
    SELECT
      metric_time__day
      , SUM(total_booking_value) AS non_instant_booking_value_share__numerator
    FROM (
      -- Read From CTE For node_id=sma_32007
      -- Select: ['__total_booking_value', 'booking__is_instant', 'metric_time__day']
      SELECT
        metric_time__day
        , booking__is_instant
        , __total_booking_value AS total_booking_value
      FROM sma_32007_cte
    ) subq_39
    WHERE NOT booking__is_instant
    GROUP BY
      metric_time__day
  ) subq_43
  FULL OUTER JOIN
    cm_11_cte
  ON
    subq_43.metric_time__day = cm_11_cte.metric_time__day
  GROUP BY
    COALESCE(subq_43.metric_time__day, cm_11_cte.metric_time__day)
) subq_45
ON
  subq_36.metric_time__day = subq_45.metric_time__day
GROUP BY
  COALESCE(subq_36.metric_time__day, subq_45.metric_time__day)
