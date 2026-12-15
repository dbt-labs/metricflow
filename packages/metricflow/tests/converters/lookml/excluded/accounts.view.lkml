view: accounts {
  sql_table_name: `shop`.private.accounts ;;

  dimension: account_id {
    type: string
    sql: ${TABLE}.account_id ;;
  }

  dimension: salary {
    type: number
    sql: ${TABLE}.salary ;;
  }
}
