-- Sample Metabase queries (New > SQL query).
-- Database: weather_dwh. Schema: marts.

-- 1) Daily average temperature by city
SELECT observed_date, city_name, temp_avg_c
FROM marts.agg_weather_daily
ORDER BY observed_date, city_name;

-- 2) Hourly temperatures over the past week
SELECT f.observed_at, d.city_name, f.temperature_c
FROM marts.fct_weather_hourly f
JOIN marts.dim_city d USING (city_key)
WHERE f.observed_at >= now() - interval '7 days'
ORDER BY f.observed_at;

-- 3) Cities ranked by cumulative rainfall
SELECT city_name, SUM(precipitation_total_mm) AS lluvia_mm
FROM marts.agg_weather_daily
GROUP BY city_name
ORDER BY lluvia_mm DESC;
