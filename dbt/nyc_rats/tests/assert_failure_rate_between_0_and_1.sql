select *
from {{ ref('fct_zip_month') }}
where failure_rate < 0 or failure_rate > 1