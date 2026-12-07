with spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2020-01-01' as date)",
        end_date="dateadd(day, 1, current_date())"
    ) }}
)

select
    cast(date_day as date)                  as date_day,
    dayname(date_day)                       as day_of_week,
    dayofweekiso(date_day) in (6, 7)        as is_weekend,
    month(date_day)                         as month,
    year(date_day)                          as year,
    case
        when month(date_day) in (12, 1, 2) then 'Winter'
        when month(date_day) in (3, 4, 5)  then 'Spring'
        when month(date_day) in (6, 7, 8)  then 'Summer'
        else 'Fall'
    end                                     as season
from spine