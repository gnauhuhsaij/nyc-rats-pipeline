select
    try_to_date(weather_date)                   as weather_date,
    try_to_double(temperature_2m_mean)          as temp_mean_f,
    try_to_double(temperature_2m_max)           as temp_max_f,
    try_to_double(temperature_2m_min)           as temp_min_f,
    try_to_double(precipitation_sum)            as precip_in,
    _loaded_at
from {{ source('raw', 'weather_daily') }}
where try_to_date(weather_date) is not null