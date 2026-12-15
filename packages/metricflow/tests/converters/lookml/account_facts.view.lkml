view: account_facts {
  sql_table_name: `shop`.{{ _user_attributes['schema'] }}.account_facts ;;

  dimension: composite_id {
    type: string
    hidden: yes
    sql: ${TABLE}.composite_id ;;
  }

  dimension_group: onboarded {
    type: time
    timeframes: [date]
    convert_tz: no
    sql: ${TABLE}.onboarded_at ;;
  }

  dimension: tier {
    type: string
    sql: ${TABLE}.tier ;;
  }

  measure: fact_count {
    type: count
  }
}
