select
    s.weather_hourly_id,
    d.city_key,
    s.observed_at,
    s.observed_date,
    s.temperature_c,
    s.humidity_pct,
    s.precipitation_mm,
    s.wind_speed_kmh,
    s.data_source
from {{ ref('stg_weather_hourly') }} as s
inner join {{ ref('dim_city') }} as d
    on s.city_name = d.city_name
