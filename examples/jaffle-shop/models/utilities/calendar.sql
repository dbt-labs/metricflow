-- A date spine: one row per calendar day.
with days as (

    {{
        dbt.date_spine(
            'day',
            "cast('2000-01-01' as date)",
            "cast('2030-01-01' as date)"
        )
    }}

),

final as (
    select cast(date_day as date) as day
    from days
)

select * from final
