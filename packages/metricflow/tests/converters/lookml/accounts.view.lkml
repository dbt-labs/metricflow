view: accounts {
  sql_table_name: `shop`.{{ _user_attributes['schema'] }}.accounts ;;

  parameter: min_employees {
    type: number
    default_value: "100"
  }

  dimension: account_id {
    primary_key: yes
    type: string
    sql: ${TABLE}.account_id ;;
  }

  dimension: composite_id {
    type: string
    hidden: yes
    sql: ${TABLE}.composite_id ;;
  }

  dimension: region {
    type: string
    sql: ${TABLE}.region ;;
  }

  dimension: region_label {
    type: string
    sql: {% if _user_attributes['schema'] == 'prod' %} ${region} {% else %} 'test' {% endif %} ;;
  }

  measure: account_count {
    type: count
  }

  dimension: employees {
    type: number
    sql: ${TABLE}.employees ;;
  }

  measure: large_account_count {
    type: count_distinct
    sql: case when ${employees} >= {% parameter min_employees %} then ${account_id} end ;;
  }

  set: core_fields {
    fields: [account_id, region, region_label, account_facts.tier]
  }
}
