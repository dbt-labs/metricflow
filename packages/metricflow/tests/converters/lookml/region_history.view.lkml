view: region_history {
  derived_table: {
    sql:
      select *
      from `shop`.{{ _user_attributes['schema'] }}.region_history
      {% if region_history.history_region._in_query %}
      where {% parameter period %} = period
      {% endif %}
    ;;
  }

  parameter: period {
    type: string
    default_value: "FY26-H1"
  }

  dimension: account_id {
    type: string
    hidden: yes
    sql: ${TABLE}.account_id ;;
  }

  dimension_group: aligned {
    type: time
    convert_tz: no
    sql: ${TABLE}.aligned_at ;;
  }

  dimension: history_region {
    type: string
    sql: ${TABLE}.history_region ;;
  }

  dimension: history_label {
    type: string
    sql: {% if region_history.history_region._in_query %} ${history_region} {% else %} 'any' {% endif %} ;;
  }
}
