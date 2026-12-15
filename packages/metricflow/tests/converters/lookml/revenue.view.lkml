view: revenue {
  derived_table: {
    sql:
      select *
      from `shop`.{{ _user_attributes['schema'] }}.revenue
      where {% parameter since %} is null or month >= {% parameter since %}
    ;;
  }

  parameter: since {
    type: date
  }

  parameter: include_managers {
    type: unquoted
    default_value: "No"
  }

  filter: manager_filter {
    sql: exists (
        select 1 from unnest(${TABLE}.managers) as he
        where {% if include_managers._parameter_value == 'No' %} he.hierarchy_email != ${owner_email} and {% endif %}
          {% condition %} he.hierarchy_email {% endcondition %}
      ) ;;
  }

  dimension: owner_email {
    type: string
    sql: ${TABLE}.owner ;;
  }

  dimension: account_id {
    type: string
    sql: ${TABLE}.account_id ;;
  }

  dimension: primary_key {
    type: string
    hidden: yes
    primary_key: yes
    sql: concat(${account_id}, ' ', ${TABLE}.month) ;;
  }

  dimension: calendar_month {
    type: date
    convert_tz: no
    sql: timestamp(${TABLE}.month) ;;
  }

  dimension_group: month {
    type: time
    timeframes: [month]
    convert_tz: no
    sql: timestamp(${calendar_month}) ;;
  }

  dimension_group: first_started {
    type: time
    timeframes: [month]
    convert_tz: no
    sql: timestamp(${TABLE}.first_started_month) ;;
  }

  dimension: is_first_month {
    type: yesno
    sql: ${first_started_month} = ${month_month} ;;
  }

  dimension: is_cbp {
    type: yesno
    sql: ${TABLE}.is_cbp ;;
  }

  dimension: pricing_type {
    case: {
      when: {
        sql: ${is_cbp} ;;
        label: "CBP"
      }
      else: "Legacy"
    }
    label: "Pricing Type"
  }

  dimension: days_since_onboarded {
    type: number
    sql: date_diff(${TABLE}.month, ${account_facts.onboarded_date}, day) ;;
  }

  dimension: owner_label {
    type: string
    sql: {% if include_managers._parameter_value == 'Yes' %} ${TABLE}.owner {% else %} 'n/a' {% endif %} ;;
  }

  dimension: owner_label_upper {
    type: string
    sql: upper(${owner_label}) ;;
  }

  dimension: _hidden_dimension_revenue_filter {
    type: number
    hidden: yes
    sql: ${TABLE}.revenue ;;
  }

  measure: annual_revenue {
    type: sum
    sql: ${TABLE}.revenue * 12 ;;
    label: "Model ARR"
    value_format_name: usd_0
    filters: [_hidden_dimension_revenue_filter: ">0"]
  }

  measure: Revenue {
    type: sum
    sql: ${TABLE}.revenue ;;
  }

  measure: non_free_rows {
    type: count
    filters: [tier: "-Free_%"]
  }

  # The same filter in both forms, as production LookML has it.
  measure: nonzero_rows {
    type: count
    filters: {
      field: revenue._hidden_dimension_revenue_filter
      value: "<>0"
    }
    filters: [_hidden_dimension_revenue_filter: "<>0"]
    drill_fields: [account_id]
  }

  measure: tiered_rows {
    type: count
    filters: [tier: "-NULL"]
  }

  # `NOT NULL` is a number's syntax, not a string's.
  measure: not_null_text_rows {
    type: count
    filters: [tier: "NOT NULL"]
  }

  measure: obrien_rows {
    type: count
    filters: [owner_email: "O'Brien"]
  }

  measure: empty_filter_rows {
    type: count
    filters: [tier: ""]
  }

  measure: empty_tier_rows {
    type: count
    filters: [tier: "EMPTY"]
  }

  dimension: tier_group {
    case: {
      when: {
        sql: ${tier} = 'Pro' ;;
        label: "Pro"
      }
    }
  }

  measure: free_customers {
    type: count_distinct
    sql: ${account_id} ;;
    filters: [revenue.is_cbp: "no", tier: "Free_%"]
    drill_fields: [account_id, tier]
  }

  measure: recent_rows {
    type: count
    filters: [calendar_month: "3 months ago for 3 months"]
  }

  measure: arr_per_free_customer {
    type: number
    sql: ${annual_revenue} / NULLIF(${free_customers}, 0) ;;
  }

  measure: deduped_revenue {
    type: sum_distinct
    sql_distinct_key: ${account_id} ;;
    sql: ${TABLE}.revenue ;;
  }

  dimension: tier {
    type: string
    sql: ${TABLE}.tier ;;
  }
}
