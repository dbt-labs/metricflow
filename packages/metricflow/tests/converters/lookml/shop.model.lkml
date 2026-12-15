connection: "warehouse"
case_sensitive: no
fiscal_month_offset: -11

include: "*.view"

explore: revenue {
  group_label: "Finance"

  join: accounts {
    type: left_outer
    sql_on: ${revenue.account_id} = ${accounts.account_id} ;;
    relationship: many_to_one
    fields: [accounts.core_fields*, accounts.account_count]
  }

  join: account_facts {
    sql_on: ${accounts.composite_id} = ${account_facts.composite_id} ;;
    relationship: one_to_one
  }

  join: region_history {
    type: left_outer
    sql_on: ${revenue.account_id} = ${region_history.account_id}
      and ${revenue.calendar_month} <= ${region_history.aligned_date} ;;
  }
}

explore: customers {
  view_name: accounts
}

# Joins region_history like `revenue` does, but without its old regions, sharing the views.
explore: current_regions {
  view_name: revenue

  join: accounts {
    type: left_outer
    sql_on: ${revenue.account_id} = ${accounts.account_id} ;;
    relationship: many_to_one
  }

  join: account_facts {
    sql_on: ${accounts.composite_id} = ${account_facts.composite_id} ;;
    relationship: one_to_one
  }

  join: region_history {
    type: left_outer
    sql_on: ${revenue.account_id} = ${region_history.account_id}
      and ${region_history.history_region} != 'OLD' ;;
  }
}
