select
    created_date  as complaint_date,
    count(*)      as complaint_count
from {{ ref('stg_311__rat_complaints') }}
group by 1