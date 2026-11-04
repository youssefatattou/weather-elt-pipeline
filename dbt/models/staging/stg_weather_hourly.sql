with source as (

    select * from {{ source('raw', 'raw_weather_hourly') }}

),

deduplicated as (

    -- Defensa adicional: una fila por (ciudad, hora), conservando la ingesta más reciente
    select
        *,
        row_number() over (
            partition by city, observed_at
            order by ingested_at desc
        ) as row_num
    from source

)

select
    {{ dbt_utils.generate_surrogate_key(['city', 'observed_at']) }}  as weather_hourly_id,
    trim(city)::varchar                                              as city_name,
    latitude::numeric(8, 5)                                          as latitude,
    longitude::numeric(8, 5)                                         as longitude,
    observed_at::timestamptz                                         as observed_at,
    (observed_at at time zone 'UTC')::date                           as observed_date,
    temperature_2m::numeric(5, 1)                                    as temperature_c,
    relative_humidity_2m::numeric(5, 1)                              as humidity_pct,
    precipitation::numeric(7, 2)                                     as precipitation_mm,
    wind_speed_10m::numeric(6, 1)                                    as wind_speed_kmh,
    source::varchar                                                  as data_source,
    ingested_at::timestamptz                                         as ingested_at
from deduplicated
where row_num = 1
