test_name: test_ratio_of_same_metric_without_alias
test_filename: test_name_edge_cases.py
docstring:
  Check the SQL for ratios where both inputs are the same metric with different filters, and have no alias.
sql_engine: DuckDB
---
-- Write to DataTable
SELECT
  subq_23.metric_time__day
  , subq_23.instant_booking_value_share
  , subq_23.non_instant_booking_value_share
FROM (
  -- Combine Aggregated Outputs
  SELECT
    COALESCE(subq_13.metric_time__day, subq_22.metric_time__day) AS metric_time__day
    , MAX(subq_13.instant_booking_value_share) AS instant_booking_value_share
    , MAX(subq_22.non_instant_booking_value_share) AS non_instant_booking_value_share
  FROM (
    -- Compute Metrics via Expressions
    SELECT
      subq_12.metric_time__day
      , CAST(subq_12.instant_booking_value_share__numerator AS DOUBLE) / CAST(NULLIF(subq_12.total_booking_value, 0) AS DOUBLE) AS instant_booking_value_share
    FROM (
      -- Combine Aggregated Outputs
      SELECT
        COALESCE(subq_6.metric_time__day, subq_11.metric_time__day) AS metric_time__day
        , MAX(subq_6.instant_booking_value_share__numerator) AS instant_booking_value_share__numerator
        , MAX(subq_11.total_booking_value) AS total_booking_value
      FROM (
        -- Compute Metrics via Expressions
        SELECT
          subq_5.metric_time__day
          , subq_5.__total_booking_value AS instant_booking_value_share__numerator
        FROM (
          -- Aggregate Inputs for Simple Metrics
          SELECT
            subq_4.metric_time__day
            , SUM(subq_4.__total_booking_value) AS __total_booking_value
          FROM (
            -- Select: ['__total_booking_value', 'metric_time__day']
            SELECT
              subq_3.metric_time__day
              , subq_3.__total_booking_value
            FROM (
              -- Constrain Output with WHERE
              SELECT
                subq_2.total_booking_value AS __total_booking_value
                , subq_2.booking__is_instant
                , subq_2.metric_time__day
              FROM (
                -- Select: ['__total_booking_value', 'booking__is_instant', 'metric_time__day']
                SELECT
                  subq_1.metric_time__day
                  , subq_1.booking__is_instant
                  , subq_1.__total_booking_value AS total_booking_value
                FROM (
                  -- Metric Time Dimension 'ds'
                  SELECT
                    subq_0.ds__day
                    , subq_0.ds__week
                    , subq_0.ds__month
                    , subq_0.ds__quarter
                    , subq_0.ds__year
                    , subq_0.ds__extract_year
                    , subq_0.ds__extract_quarter
                    , subq_0.ds__extract_month
                    , subq_0.ds__extract_day
                    , subq_0.ds__extract_dow
                    , subq_0.ds__extract_doy
                    , subq_0.booking__ds__day
                    , subq_0.booking__ds__week
                    , subq_0.booking__ds__month
                    , subq_0.booking__ds__quarter
                    , subq_0.booking__ds__year
                    , subq_0.booking__ds__extract_year
                    , subq_0.booking__ds__extract_quarter
                    , subq_0.booking__ds__extract_month
                    , subq_0.booking__ds__extract_day
                    , subq_0.booking__ds__extract_dow
                    , subq_0.booking__ds__extract_doy
                    , subq_0.homonymous_metric_and_entity__ds__day
                    , subq_0.homonymous_metric_and_entity__ds__week
                    , subq_0.homonymous_metric_and_entity__ds__month
                    , subq_0.homonymous_metric_and_entity__ds__quarter
                    , subq_0.homonymous_metric_and_entity__ds__year
                    , subq_0.homonymous_metric_and_entity__ds__extract_year
                    , subq_0.homonymous_metric_and_entity__ds__extract_quarter
                    , subq_0.homonymous_metric_and_entity__ds__extract_month
                    , subq_0.homonymous_metric_and_entity__ds__extract_day
                    , subq_0.homonymous_metric_and_entity__ds__extract_dow
                    , subq_0.homonymous_metric_and_entity__ds__extract_doy
                    , subq_0.ds__day AS metric_time__day
                    , subq_0.ds__week AS metric_time__week
                    , subq_0.ds__month AS metric_time__month
                    , subq_0.ds__quarter AS metric_time__quarter
                    , subq_0.ds__year AS metric_time__year
                    , subq_0.ds__extract_year AS metric_time__extract_year
                    , subq_0.ds__extract_quarter AS metric_time__extract_quarter
                    , subq_0.ds__extract_month AS metric_time__extract_month
                    , subq_0.ds__extract_day AS metric_time__extract_day
                    , subq_0.ds__extract_dow AS metric_time__extract_dow
                    , subq_0.ds__extract_doy AS metric_time__extract_doy
                    , subq_0.homonymous_metric_and_entity
                    , subq_0.booking__homonymous_metric_and_entity
                    , subq_0.homonymous_metric_and_dimension
                    , subq_0.is_instant
                    , subq_0.booking__homonymous_metric_and_dimension
                    , subq_0.booking__is_instant
                    , subq_0.homonymous_metric_and_entity__homonymous_metric_and_dimension
                    , subq_0.homonymous_metric_and_entity__is_instant
                    , subq_0.__homonymous_metric_and_dimension
                    , subq_0.__homonymous_metric_and_entity
                    , subq_0.__total_booking_value
                  FROM (
                    -- Read Elements From Semantic Model 'bookings_source'
                    SELECT
                      bookings_source_src_32000.booking_value AS __homonymous_metric_and_dimension
                      , bookings_source_src_32000.booking_value AS __homonymous_metric_and_entity
                      , bookings_source_src_32000.booking_value AS __total_booking_value
                      , 'dummy_dimension_value' AS homonymous_metric_and_dimension
                      , bookings_source_src_32000.is_instant
                      , DATE_TRUNC('day', bookings_source_src_32000.ds) AS ds__day
                      , DATE_TRUNC('week', bookings_source_src_32000.ds) AS ds__week
                      , DATE_TRUNC('month', bookings_source_src_32000.ds) AS ds__month
                      , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS ds__quarter
                      , DATE_TRUNC('year', bookings_source_src_32000.ds) AS ds__year
                      , EXTRACT(year FROM bookings_source_src_32000.ds) AS ds__extract_year
                      , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS ds__extract_quarter
                      , EXTRACT(month FROM bookings_source_src_32000.ds) AS ds__extract_month
                      , EXTRACT(day FROM bookings_source_src_32000.ds) AS ds__extract_day
                      , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS ds__extract_dow
                      , EXTRACT(doy FROM bookings_source_src_32000.ds) AS ds__extract_doy
                      , 'dummy_dimension_value' AS booking__homonymous_metric_and_dimension
                      , bookings_source_src_32000.is_instant AS booking__is_instant
                      , DATE_TRUNC('day', bookings_source_src_32000.ds) AS booking__ds__day
                      , DATE_TRUNC('week', bookings_source_src_32000.ds) AS booking__ds__week
                      , DATE_TRUNC('month', bookings_source_src_32000.ds) AS booking__ds__month
                      , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS booking__ds__quarter
                      , DATE_TRUNC('year', bookings_source_src_32000.ds) AS booking__ds__year
                      , EXTRACT(year FROM bookings_source_src_32000.ds) AS booking__ds__extract_year
                      , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS booking__ds__extract_quarter
                      , EXTRACT(month FROM bookings_source_src_32000.ds) AS booking__ds__extract_month
                      , EXTRACT(day FROM bookings_source_src_32000.ds) AS booking__ds__extract_day
                      , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS booking__ds__extract_dow
                      , EXTRACT(doy FROM bookings_source_src_32000.ds) AS booking__ds__extract_doy
                      , 'dummy_dimension_value' AS homonymous_metric_and_entity__homonymous_metric_and_dimension
                      , bookings_source_src_32000.is_instant AS homonymous_metric_and_entity__is_instant
                      , DATE_TRUNC('day', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__day
                      , DATE_TRUNC('week', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__week
                      , DATE_TRUNC('month', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__month
                      , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__quarter
                      , DATE_TRUNC('year', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__year
                      , EXTRACT(year FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_year
                      , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_quarter
                      , EXTRACT(month FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_month
                      , EXTRACT(day FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_day
                      , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_dow
                      , EXTRACT(doy FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_doy
                      , 'dummy_entity_value' AS homonymous_metric_and_entity
                      , 'dummy_entity_value' AS booking__homonymous_metric_and_entity
                    FROM ***************************.fct_bookings bookings_source_src_32000
                  ) subq_0
                ) subq_1
              ) subq_2
              WHERE booking__is_instant
            ) subq_3
          ) subq_4
          GROUP BY
            subq_4.metric_time__day
        ) subq_5
      ) subq_6
      FULL OUTER JOIN (
        -- Compute Metrics via Expressions
        SELECT
          subq_10.metric_time__day
          , subq_10.__total_booking_value AS total_booking_value
        FROM (
          -- Aggregate Inputs for Simple Metrics
          SELECT
            subq_9.metric_time__day
            , SUM(subq_9.__total_booking_value) AS __total_booking_value
          FROM (
            -- Select: ['__total_booking_value', 'metric_time__day']
            SELECT
              subq_8.metric_time__day
              , subq_8.__total_booking_value
            FROM (
              -- Select: ['__total_booking_value', 'metric_time__day']
              SELECT
                subq_7.metric_time__day
                , subq_7.__total_booking_value
              FROM (
                -- Metric Time Dimension 'ds'
                SELECT
                  subq_0.ds__day
                  , subq_0.ds__week
                  , subq_0.ds__month
                  , subq_0.ds__quarter
                  , subq_0.ds__year
                  , subq_0.ds__extract_year
                  , subq_0.ds__extract_quarter
                  , subq_0.ds__extract_month
                  , subq_0.ds__extract_day
                  , subq_0.ds__extract_dow
                  , subq_0.ds__extract_doy
                  , subq_0.booking__ds__day
                  , subq_0.booking__ds__week
                  , subq_0.booking__ds__month
                  , subq_0.booking__ds__quarter
                  , subq_0.booking__ds__year
                  , subq_0.booking__ds__extract_year
                  , subq_0.booking__ds__extract_quarter
                  , subq_0.booking__ds__extract_month
                  , subq_0.booking__ds__extract_day
                  , subq_0.booking__ds__extract_dow
                  , subq_0.booking__ds__extract_doy
                  , subq_0.homonymous_metric_and_entity__ds__day
                  , subq_0.homonymous_metric_and_entity__ds__week
                  , subq_0.homonymous_metric_and_entity__ds__month
                  , subq_0.homonymous_metric_and_entity__ds__quarter
                  , subq_0.homonymous_metric_and_entity__ds__year
                  , subq_0.homonymous_metric_and_entity__ds__extract_year
                  , subq_0.homonymous_metric_and_entity__ds__extract_quarter
                  , subq_0.homonymous_metric_and_entity__ds__extract_month
                  , subq_0.homonymous_metric_and_entity__ds__extract_day
                  , subq_0.homonymous_metric_and_entity__ds__extract_dow
                  , subq_0.homonymous_metric_and_entity__ds__extract_doy
                  , subq_0.ds__day AS metric_time__day
                  , subq_0.ds__week AS metric_time__week
                  , subq_0.ds__month AS metric_time__month
                  , subq_0.ds__quarter AS metric_time__quarter
                  , subq_0.ds__year AS metric_time__year
                  , subq_0.ds__extract_year AS metric_time__extract_year
                  , subq_0.ds__extract_quarter AS metric_time__extract_quarter
                  , subq_0.ds__extract_month AS metric_time__extract_month
                  , subq_0.ds__extract_day AS metric_time__extract_day
                  , subq_0.ds__extract_dow AS metric_time__extract_dow
                  , subq_0.ds__extract_doy AS metric_time__extract_doy
                  , subq_0.homonymous_metric_and_entity
                  , subq_0.booking__homonymous_metric_and_entity
                  , subq_0.homonymous_metric_and_dimension
                  , subq_0.is_instant
                  , subq_0.booking__homonymous_metric_and_dimension
                  , subq_0.booking__is_instant
                  , subq_0.homonymous_metric_and_entity__homonymous_metric_and_dimension
                  , subq_0.homonymous_metric_and_entity__is_instant
                  , subq_0.__homonymous_metric_and_dimension
                  , subq_0.__homonymous_metric_and_entity
                  , subq_0.__total_booking_value
                FROM (
                  -- Read Elements From Semantic Model 'bookings_source'
                  SELECT
                    bookings_source_src_32000.booking_value AS __homonymous_metric_and_dimension
                    , bookings_source_src_32000.booking_value AS __homonymous_metric_and_entity
                    , bookings_source_src_32000.booking_value AS __total_booking_value
                    , 'dummy_dimension_value' AS homonymous_metric_and_dimension
                    , bookings_source_src_32000.is_instant
                    , DATE_TRUNC('day', bookings_source_src_32000.ds) AS ds__day
                    , DATE_TRUNC('week', bookings_source_src_32000.ds) AS ds__week
                    , DATE_TRUNC('month', bookings_source_src_32000.ds) AS ds__month
                    , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS ds__quarter
                    , DATE_TRUNC('year', bookings_source_src_32000.ds) AS ds__year
                    , EXTRACT(year FROM bookings_source_src_32000.ds) AS ds__extract_year
                    , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS ds__extract_quarter
                    , EXTRACT(month FROM bookings_source_src_32000.ds) AS ds__extract_month
                    , EXTRACT(day FROM bookings_source_src_32000.ds) AS ds__extract_day
                    , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS ds__extract_dow
                    , EXTRACT(doy FROM bookings_source_src_32000.ds) AS ds__extract_doy
                    , 'dummy_dimension_value' AS booking__homonymous_metric_and_dimension
                    , bookings_source_src_32000.is_instant AS booking__is_instant
                    , DATE_TRUNC('day', bookings_source_src_32000.ds) AS booking__ds__day
                    , DATE_TRUNC('week', bookings_source_src_32000.ds) AS booking__ds__week
                    , DATE_TRUNC('month', bookings_source_src_32000.ds) AS booking__ds__month
                    , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS booking__ds__quarter
                    , DATE_TRUNC('year', bookings_source_src_32000.ds) AS booking__ds__year
                    , EXTRACT(year FROM bookings_source_src_32000.ds) AS booking__ds__extract_year
                    , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS booking__ds__extract_quarter
                    , EXTRACT(month FROM bookings_source_src_32000.ds) AS booking__ds__extract_month
                    , EXTRACT(day FROM bookings_source_src_32000.ds) AS booking__ds__extract_day
                    , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS booking__ds__extract_dow
                    , EXTRACT(doy FROM bookings_source_src_32000.ds) AS booking__ds__extract_doy
                    , 'dummy_dimension_value' AS homonymous_metric_and_entity__homonymous_metric_and_dimension
                    , bookings_source_src_32000.is_instant AS homonymous_metric_and_entity__is_instant
                    , DATE_TRUNC('day', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__day
                    , DATE_TRUNC('week', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__week
                    , DATE_TRUNC('month', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__month
                    , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__quarter
                    , DATE_TRUNC('year', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__year
                    , EXTRACT(year FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_year
                    , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_quarter
                    , EXTRACT(month FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_month
                    , EXTRACT(day FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_day
                    , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_dow
                    , EXTRACT(doy FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_doy
                    , 'dummy_entity_value' AS homonymous_metric_and_entity
                    , 'dummy_entity_value' AS booking__homonymous_metric_and_entity
                  FROM ***************************.fct_bookings bookings_source_src_32000
                ) subq_0
              ) subq_7
            ) subq_8
          ) subq_9
          GROUP BY
            subq_9.metric_time__day
        ) subq_10
      ) subq_11
      ON
        subq_6.metric_time__day = subq_11.metric_time__day
      GROUP BY
        COALESCE(subq_6.metric_time__day, subq_11.metric_time__day)
    ) subq_12
  ) subq_13
  FULL OUTER JOIN (
    -- Compute Metrics via Expressions
    SELECT
      subq_21.metric_time__day
      , CAST(subq_21.non_instant_booking_value_share__numerator AS DOUBLE) / CAST(NULLIF(subq_21.total_booking_value, 0) AS DOUBLE) AS non_instant_booking_value_share
    FROM (
      -- Combine Aggregated Outputs
      SELECT
        COALESCE(subq_19.metric_time__day, subq_20.metric_time__day) AS metric_time__day
        , MAX(subq_19.non_instant_booking_value_share__numerator) AS non_instant_booking_value_share__numerator
        , MAX(subq_20.total_booking_value) AS total_booking_value
      FROM (
        -- Compute Metrics via Expressions
        SELECT
          subq_18.metric_time__day
          , subq_18.__total_booking_value AS non_instant_booking_value_share__numerator
        FROM (
          -- Aggregate Inputs for Simple Metrics
          SELECT
            subq_17.metric_time__day
            , SUM(subq_17.__total_booking_value) AS __total_booking_value
          FROM (
            -- Select: ['__total_booking_value', 'metric_time__day']
            SELECT
              subq_16.metric_time__day
              , subq_16.__total_booking_value
            FROM (
              -- Constrain Output with WHERE
              SELECT
                subq_15.total_booking_value AS __total_booking_value
                , subq_15.booking__is_instant
                , subq_15.metric_time__day
              FROM (
                -- Select: ['__total_booking_value', 'booking__is_instant', 'metric_time__day']
                SELECT
                  subq_14.metric_time__day
                  , subq_14.booking__is_instant
                  , subq_14.__total_booking_value AS total_booking_value
                FROM (
                  -- Metric Time Dimension 'ds'
                  SELECT
                    subq_0.ds__day
                    , subq_0.ds__week
                    , subq_0.ds__month
                    , subq_0.ds__quarter
                    , subq_0.ds__year
                    , subq_0.ds__extract_year
                    , subq_0.ds__extract_quarter
                    , subq_0.ds__extract_month
                    , subq_0.ds__extract_day
                    , subq_0.ds__extract_dow
                    , subq_0.ds__extract_doy
                    , subq_0.booking__ds__day
                    , subq_0.booking__ds__week
                    , subq_0.booking__ds__month
                    , subq_0.booking__ds__quarter
                    , subq_0.booking__ds__year
                    , subq_0.booking__ds__extract_year
                    , subq_0.booking__ds__extract_quarter
                    , subq_0.booking__ds__extract_month
                    , subq_0.booking__ds__extract_day
                    , subq_0.booking__ds__extract_dow
                    , subq_0.booking__ds__extract_doy
                    , subq_0.homonymous_metric_and_entity__ds__day
                    , subq_0.homonymous_metric_and_entity__ds__week
                    , subq_0.homonymous_metric_and_entity__ds__month
                    , subq_0.homonymous_metric_and_entity__ds__quarter
                    , subq_0.homonymous_metric_and_entity__ds__year
                    , subq_0.homonymous_metric_and_entity__ds__extract_year
                    , subq_0.homonymous_metric_and_entity__ds__extract_quarter
                    , subq_0.homonymous_metric_and_entity__ds__extract_month
                    , subq_0.homonymous_metric_and_entity__ds__extract_day
                    , subq_0.homonymous_metric_and_entity__ds__extract_dow
                    , subq_0.homonymous_metric_and_entity__ds__extract_doy
                    , subq_0.ds__day AS metric_time__day
                    , subq_0.ds__week AS metric_time__week
                    , subq_0.ds__month AS metric_time__month
                    , subq_0.ds__quarter AS metric_time__quarter
                    , subq_0.ds__year AS metric_time__year
                    , subq_0.ds__extract_year AS metric_time__extract_year
                    , subq_0.ds__extract_quarter AS metric_time__extract_quarter
                    , subq_0.ds__extract_month AS metric_time__extract_month
                    , subq_0.ds__extract_day AS metric_time__extract_day
                    , subq_0.ds__extract_dow AS metric_time__extract_dow
                    , subq_0.ds__extract_doy AS metric_time__extract_doy
                    , subq_0.homonymous_metric_and_entity
                    , subq_0.booking__homonymous_metric_and_entity
                    , subq_0.homonymous_metric_and_dimension
                    , subq_0.is_instant
                    , subq_0.booking__homonymous_metric_and_dimension
                    , subq_0.booking__is_instant
                    , subq_0.homonymous_metric_and_entity__homonymous_metric_and_dimension
                    , subq_0.homonymous_metric_and_entity__is_instant
                    , subq_0.__homonymous_metric_and_dimension
                    , subq_0.__homonymous_metric_and_entity
                    , subq_0.__total_booking_value
                  FROM (
                    -- Read Elements From Semantic Model 'bookings_source'
                    SELECT
                      bookings_source_src_32000.booking_value AS __homonymous_metric_and_dimension
                      , bookings_source_src_32000.booking_value AS __homonymous_metric_and_entity
                      , bookings_source_src_32000.booking_value AS __total_booking_value
                      , 'dummy_dimension_value' AS homonymous_metric_and_dimension
                      , bookings_source_src_32000.is_instant
                      , DATE_TRUNC('day', bookings_source_src_32000.ds) AS ds__day
                      , DATE_TRUNC('week', bookings_source_src_32000.ds) AS ds__week
                      , DATE_TRUNC('month', bookings_source_src_32000.ds) AS ds__month
                      , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS ds__quarter
                      , DATE_TRUNC('year', bookings_source_src_32000.ds) AS ds__year
                      , EXTRACT(year FROM bookings_source_src_32000.ds) AS ds__extract_year
                      , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS ds__extract_quarter
                      , EXTRACT(month FROM bookings_source_src_32000.ds) AS ds__extract_month
                      , EXTRACT(day FROM bookings_source_src_32000.ds) AS ds__extract_day
                      , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS ds__extract_dow
                      , EXTRACT(doy FROM bookings_source_src_32000.ds) AS ds__extract_doy
                      , 'dummy_dimension_value' AS booking__homonymous_metric_and_dimension
                      , bookings_source_src_32000.is_instant AS booking__is_instant
                      , DATE_TRUNC('day', bookings_source_src_32000.ds) AS booking__ds__day
                      , DATE_TRUNC('week', bookings_source_src_32000.ds) AS booking__ds__week
                      , DATE_TRUNC('month', bookings_source_src_32000.ds) AS booking__ds__month
                      , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS booking__ds__quarter
                      , DATE_TRUNC('year', bookings_source_src_32000.ds) AS booking__ds__year
                      , EXTRACT(year FROM bookings_source_src_32000.ds) AS booking__ds__extract_year
                      , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS booking__ds__extract_quarter
                      , EXTRACT(month FROM bookings_source_src_32000.ds) AS booking__ds__extract_month
                      , EXTRACT(day FROM bookings_source_src_32000.ds) AS booking__ds__extract_day
                      , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS booking__ds__extract_dow
                      , EXTRACT(doy FROM bookings_source_src_32000.ds) AS booking__ds__extract_doy
                      , 'dummy_dimension_value' AS homonymous_metric_and_entity__homonymous_metric_and_dimension
                      , bookings_source_src_32000.is_instant AS homonymous_metric_and_entity__is_instant
                      , DATE_TRUNC('day', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__day
                      , DATE_TRUNC('week', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__week
                      , DATE_TRUNC('month', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__month
                      , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__quarter
                      , DATE_TRUNC('year', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__year
                      , EXTRACT(year FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_year
                      , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_quarter
                      , EXTRACT(month FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_month
                      , EXTRACT(day FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_day
                      , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_dow
                      , EXTRACT(doy FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_doy
                      , 'dummy_entity_value' AS homonymous_metric_and_entity
                      , 'dummy_entity_value' AS booking__homonymous_metric_and_entity
                    FROM ***************************.fct_bookings bookings_source_src_32000
                  ) subq_0
                ) subq_14
              ) subq_15
              WHERE NOT booking__is_instant
            ) subq_16
          ) subq_17
          GROUP BY
            subq_17.metric_time__day
        ) subq_18
      ) subq_19
      FULL OUTER JOIN (
        -- Compute Metrics via Expressions
        SELECT
          subq_10.metric_time__day
          , subq_10.__total_booking_value AS total_booking_value
        FROM (
          -- Aggregate Inputs for Simple Metrics
          SELECT
            subq_9.metric_time__day
            , SUM(subq_9.__total_booking_value) AS __total_booking_value
          FROM (
            -- Select: ['__total_booking_value', 'metric_time__day']
            SELECT
              subq_8.metric_time__day
              , subq_8.__total_booking_value
            FROM (
              -- Select: ['__total_booking_value', 'metric_time__day']
              SELECT
                subq_7.metric_time__day
                , subq_7.__total_booking_value
              FROM (
                -- Metric Time Dimension 'ds'
                SELECT
                  subq_0.ds__day
                  , subq_0.ds__week
                  , subq_0.ds__month
                  , subq_0.ds__quarter
                  , subq_0.ds__year
                  , subq_0.ds__extract_year
                  , subq_0.ds__extract_quarter
                  , subq_0.ds__extract_month
                  , subq_0.ds__extract_day
                  , subq_0.ds__extract_dow
                  , subq_0.ds__extract_doy
                  , subq_0.booking__ds__day
                  , subq_0.booking__ds__week
                  , subq_0.booking__ds__month
                  , subq_0.booking__ds__quarter
                  , subq_0.booking__ds__year
                  , subq_0.booking__ds__extract_year
                  , subq_0.booking__ds__extract_quarter
                  , subq_0.booking__ds__extract_month
                  , subq_0.booking__ds__extract_day
                  , subq_0.booking__ds__extract_dow
                  , subq_0.booking__ds__extract_doy
                  , subq_0.homonymous_metric_and_entity__ds__day
                  , subq_0.homonymous_metric_and_entity__ds__week
                  , subq_0.homonymous_metric_and_entity__ds__month
                  , subq_0.homonymous_metric_and_entity__ds__quarter
                  , subq_0.homonymous_metric_and_entity__ds__year
                  , subq_0.homonymous_metric_and_entity__ds__extract_year
                  , subq_0.homonymous_metric_and_entity__ds__extract_quarter
                  , subq_0.homonymous_metric_and_entity__ds__extract_month
                  , subq_0.homonymous_metric_and_entity__ds__extract_day
                  , subq_0.homonymous_metric_and_entity__ds__extract_dow
                  , subq_0.homonymous_metric_and_entity__ds__extract_doy
                  , subq_0.ds__day AS metric_time__day
                  , subq_0.ds__week AS metric_time__week
                  , subq_0.ds__month AS metric_time__month
                  , subq_0.ds__quarter AS metric_time__quarter
                  , subq_0.ds__year AS metric_time__year
                  , subq_0.ds__extract_year AS metric_time__extract_year
                  , subq_0.ds__extract_quarter AS metric_time__extract_quarter
                  , subq_0.ds__extract_month AS metric_time__extract_month
                  , subq_0.ds__extract_day AS metric_time__extract_day
                  , subq_0.ds__extract_dow AS metric_time__extract_dow
                  , subq_0.ds__extract_doy AS metric_time__extract_doy
                  , subq_0.homonymous_metric_and_entity
                  , subq_0.booking__homonymous_metric_and_entity
                  , subq_0.homonymous_metric_and_dimension
                  , subq_0.is_instant
                  , subq_0.booking__homonymous_metric_and_dimension
                  , subq_0.booking__is_instant
                  , subq_0.homonymous_metric_and_entity__homonymous_metric_and_dimension
                  , subq_0.homonymous_metric_and_entity__is_instant
                  , subq_0.__homonymous_metric_and_dimension
                  , subq_0.__homonymous_metric_and_entity
                  , subq_0.__total_booking_value
                FROM (
                  -- Read Elements From Semantic Model 'bookings_source'
                  SELECT
                    bookings_source_src_32000.booking_value AS __homonymous_metric_and_dimension
                    , bookings_source_src_32000.booking_value AS __homonymous_metric_and_entity
                    , bookings_source_src_32000.booking_value AS __total_booking_value
                    , 'dummy_dimension_value' AS homonymous_metric_and_dimension
                    , bookings_source_src_32000.is_instant
                    , DATE_TRUNC('day', bookings_source_src_32000.ds) AS ds__day
                    , DATE_TRUNC('week', bookings_source_src_32000.ds) AS ds__week
                    , DATE_TRUNC('month', bookings_source_src_32000.ds) AS ds__month
                    , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS ds__quarter
                    , DATE_TRUNC('year', bookings_source_src_32000.ds) AS ds__year
                    , EXTRACT(year FROM bookings_source_src_32000.ds) AS ds__extract_year
                    , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS ds__extract_quarter
                    , EXTRACT(month FROM bookings_source_src_32000.ds) AS ds__extract_month
                    , EXTRACT(day FROM bookings_source_src_32000.ds) AS ds__extract_day
                    , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS ds__extract_dow
                    , EXTRACT(doy FROM bookings_source_src_32000.ds) AS ds__extract_doy
                    , 'dummy_dimension_value' AS booking__homonymous_metric_and_dimension
                    , bookings_source_src_32000.is_instant AS booking__is_instant
                    , DATE_TRUNC('day', bookings_source_src_32000.ds) AS booking__ds__day
                    , DATE_TRUNC('week', bookings_source_src_32000.ds) AS booking__ds__week
                    , DATE_TRUNC('month', bookings_source_src_32000.ds) AS booking__ds__month
                    , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS booking__ds__quarter
                    , DATE_TRUNC('year', bookings_source_src_32000.ds) AS booking__ds__year
                    , EXTRACT(year FROM bookings_source_src_32000.ds) AS booking__ds__extract_year
                    , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS booking__ds__extract_quarter
                    , EXTRACT(month FROM bookings_source_src_32000.ds) AS booking__ds__extract_month
                    , EXTRACT(day FROM bookings_source_src_32000.ds) AS booking__ds__extract_day
                    , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS booking__ds__extract_dow
                    , EXTRACT(doy FROM bookings_source_src_32000.ds) AS booking__ds__extract_doy
                    , 'dummy_dimension_value' AS homonymous_metric_and_entity__homonymous_metric_and_dimension
                    , bookings_source_src_32000.is_instant AS homonymous_metric_and_entity__is_instant
                    , DATE_TRUNC('day', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__day
                    , DATE_TRUNC('week', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__week
                    , DATE_TRUNC('month', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__month
                    , DATE_TRUNC('quarter', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__quarter
                    , DATE_TRUNC('year', bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__year
                    , EXTRACT(year FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_year
                    , EXTRACT(quarter FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_quarter
                    , EXTRACT(month FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_month
                    , EXTRACT(day FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_day
                    , EXTRACT(isodow FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_dow
                    , EXTRACT(doy FROM bookings_source_src_32000.ds) AS homonymous_metric_and_entity__ds__extract_doy
                    , 'dummy_entity_value' AS homonymous_metric_and_entity
                    , 'dummy_entity_value' AS booking__homonymous_metric_and_entity
                  FROM ***************************.fct_bookings bookings_source_src_32000
                ) subq_0
              ) subq_7
            ) subq_8
          ) subq_9
          GROUP BY
            subq_9.metric_time__day
        ) subq_10
      ) subq_20
      ON
        subq_19.metric_time__day = subq_20.metric_time__day
      GROUP BY
        COALESCE(subq_19.metric_time__day, subq_20.metric_time__day)
    ) subq_21
  ) subq_22
  ON
    subq_13.metric_time__day = subq_22.metric_time__day
  GROUP BY
    COALESCE(subq_13.metric_time__day, subq_22.metric_time__day)
) subq_23
