select
    unique_key                                          as complaint_id,
    try_to_timestamp_ntz(created_date)                  as created_at,
    to_date(try_to_timestamp_ntz(created_date))         as created_date,
    try_to_timestamp_ntz(closed_date)                   as closed_at,
    descriptor,
    case when left(trim(incident_zip), 5) regexp '[0-9]{5}'
         then left(trim(incident_zip), 5) end           as zip_code,
    nullif(nullif(upper(trim(borough)), 'UNSPECIFIED'), '') as borough,
    try_to_double(latitude)                             as latitude,
    try_to_double(longitude)                            as longitude,
    status,
    _loaded_at
from {{ source('raw', 'rat_complaints_311') }}
where try_to_timestamp_ntz(created_date) is not null