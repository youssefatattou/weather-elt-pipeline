-- Agregado diario por ciudad (listo para dashboards).
-- Nota: el día en curso es parcial; observations_count indica cuántas horas lo componen.
select
    f.city_key,
    d.city_name,
    f.observed_date,
    round(avg(f.temperature_c), 2)      as temp_avg_c,
    min(f.temperature_c)                as temp_min_c,
    max(f.temperature_c)                as temp_max_c,
    round(avg(f.humidity_pct), 1)       as humidity_avg_pct,
    round(sum(f.precipitation_mm), 2)   as precipitation_total_mm,
    max(f.wind_speed_kmh)               as wind_speed_max_kmh,
    count(*)                            as observations_count
from {{ ref('fct_weather_hourly') }} as f
inner join {{ ref('dim_city') }} as d
    on f.city_key = d.city_key
group by f.city_key, d.city_name, f.observed_date
