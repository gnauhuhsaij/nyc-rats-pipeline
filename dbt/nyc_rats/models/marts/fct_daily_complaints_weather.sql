{{ config(
    materialized='incremental',
    unique_key='complaint_date'
) }}

with dates as (
    select date_day
    from {{ ref('dim_dates') }}
    where date_day <= (select max(complaint_date) from {{ ref('int_complaints_daily') }})
    {% if is_incremental() %}
      and date_day >= (select dateadd(day, -20, max(complaint_date)) from {{ this }})
    {% endif %}
),

daily as (
    select
        d.date_day                          as complaint_date,
        coalesce(c.complaint_count, 0)      as complaint_count,
        w.temp_mean_f,
        w.temp_max_f,
        w.temp_min_f,
        w.precip_in
    from dates d
    left join {{ ref('int_complaints_daily') }} c on c.complaint_date = d.date_day
    left join {{ ref('stg_openmeteo__weather_daily') }} w on w.weather_date = d.date_day
),

final as (
    select
        *,
        avg(complaint_count) over (
            order by complaint_date
            rows between 6 preceding and current row
        ) as complaints_7day_avg
    from daily
)

select
    complaint_date, complaint_count, complaints_7day_avg,
    temp_mean_f, temp_max_f, temp_min_f, precip_in
from final
{% if is_incremental() %}
where complaint_date >= (select dateadd(day, -14, max(complaint_date)) from {{ this }})
{% endif %}