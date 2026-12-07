with complaints as (
    select
        zip_code,
        date_trunc('month', created_date)   as month_start,
        count(*)                            as complaints
    from {{ ref('stg_311__rat_complaints') }}
    where zip_code is not null
    group by 1, 2
),

inspections as (
    select
        zip_code,
        date_trunc('month', inspection_date)    as month_start,
        count(*)                                as initial_inspections,
        count_if(found_rat_activity)            as rat_activity_inspections
    from {{ ref('stg_dohmh__rodent_inspections') }}
    where is_initial and zip_code is not null
    group by 1, 2
),

zip_borough as (
    select zip_code, mode(borough) as borough
    from (
        select zip_code, borough from {{ ref('stg_311__rat_complaints') }}
        union all
        select zip_code, borough from {{ ref('stg_dohmh__rodent_inspections') }}
    )
    where zip_code is not null and borough is not null
    group by 1
),

combined as (
    select
        coalesce(c.zip_code, i.zip_code)            as zip_code,
        coalesce(c.month_start, i.month_start)      as month_start,
        coalesce(c.complaints, 0)                   as complaints,
        coalesce(i.initial_inspections, 0)          as initial_inspections,
        coalesce(i.rat_activity_inspections, 0)     as rat_activity_inspections
    from complaints c
    full outer join inspections i
        on c.zip_code = i.zip_code and c.month_start = i.month_start
)

select
    cb.zip_code,
    cast(cb.month_start as date)                                    as month_start,
    zb.borough,
    cb.complaints,
    p.population,
    round(cb.complaints / p.population * 10000, 3)                  as complaints_per_10k,
    cb.initial_inspections,
    cb.rat_activity_inspections,
    cb.rat_activity_inspections / nullif(cb.initial_inspections, 0) as failure_rate
from combined cb
join {{ ref('zip_population') }} p on p.zip_code = cb.zip_code
left join zip_borough zb on zb.zip_code = cb.zip_code