{% test positive(model, column_name) %}
select * from {{ model }} where {{ column_name }} <= 0
{% endtest %}

{# Reads the relation's parts, as package tests do: `model` is a relation, not only a name. It
   queries the warehouse as it renders, as dbt_utils' tests do. #}
{% test has_rows(model) %}
{% set columns = adapter.get_columns_in_relation(model) %}
select 1 where {{ columns | length }} = 0 or (
    select count(*) from {{ model.schema }}.{{ model.identifier }}
) = 0
{% endtest %}

{# Every row is returned, and `fail_calc` counts the failures among them, as dbt_utils'
   equal_rowcount does. #}
{% test at_least(model, column_name, min) %}
{{ config(fail_calc = 'sum(below)') }}
select case when {{ column_name }} < {{ min }} then 1 else 0 end as below from {{ model }}
{% endtest %}
