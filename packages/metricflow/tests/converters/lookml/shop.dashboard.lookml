---
- dashboard: shop_summary
  title: Shop Summary
  layout: newspaper
  elements:
  - title: Model ARR
    name: Model ARR
    model: shop
    explore: revenue
    type: looker_line
    fields: [revenue.month_month, revenue.annual_revenue, pro_arr]
    dynamic_fields:
    - category: measure
      based_on: revenue.annual_revenue
      measure: pro_arr
      type: sum
      filters:
        revenue.tier: Pro
  - name: ARR vs Goal
    title: ARR vs Goal
    merged_queries:
    - model: shop
      explore: revenue
      type: single_value
      fields: [revenue.annual_revenue, eu_free_customers]
      dynamic_fields:
      - category: measure
        based_on: revenue.free_customers
        measure: eu_free_customers
        type: count_distinct
        filters:
          accounts.region: EU
    - model: shop
      explore: goals
      type: table
      fields: [goals.target]
  filters:
  - name: Region
    title: Region
    type: field_filter
    model: shop
    explore: revenue
    field: accounts.region
