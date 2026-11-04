select
    {{ dbt_utils.generate_surrogate_key(['city_name']) }}  as city_key,
    city_name,
    max(latitude)                                          as latitude,
    max(longitude)                                         as longitude,
    min(observed_at)                                       as first_observed_at,
    max(observed_at)                                       as last_observed_at,
    count(*)                                               as total_observations
from {{ ref('stg_weather_hourly') }}
group by city_name
