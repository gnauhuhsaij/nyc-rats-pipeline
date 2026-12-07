select
    job_id,
    try_to_timestamp_ntz(inspection_date)               as inspected_at,
    to_date(try_to_timestamp_ntz(inspection_date))      as inspection_date,
    inspection_type,
    result,
    case when left(trim(zip_code), 5) regexp '[0-9]{5}'
         then left(trim(zip_code), 5) end               as zip_code,
    nullif(upper(trim(borough)), '')                    as borough,
    nta,
    try_to_double(latitude)                             as latitude,
    try_to_double(longitude)                            as longitude,
    inspection_type = 'Initial'                         as is_initial,
    result ilike 'Failed for Rat Activity%'             as found_rat_activity,
    _loaded_at
from {{ source('raw', 'rodent_inspections') }}
where try_to_timestamp_ntz(inspection_date) is not null