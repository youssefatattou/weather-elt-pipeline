-- Consultas de ejemplo para Metabase (Nueva > Pregunta SQL nativa).
-- Base de datos: weather_dwh. Esquema: marts

-- 1) Evolución diaria de temperatura media por ciudad
SELECT observed_date, city_name, temp_avg_c
FROM marts.agg_weather_daily
ORDER BY observed_date, city_name;

-- 2) Evolución horaria de la última semana
SELECT f.observed_at, d.city_name, f.temperature_c
FROM marts.fct_weather_hourly f
JOIN marts.dim_city d USING (city_key)
WHERE f.observed_at >= now() - interval '7 days'
ORDER BY f.observed_at;

-- 3) Ranking de ciudades por precipitación acumulada
SELECT city_name, SUM(precipitation_total_mm) AS lluvia_mm
FROM marts.agg_weather_daily
GROUP BY city_name
ORDER BY lluvia_mm DESC;
