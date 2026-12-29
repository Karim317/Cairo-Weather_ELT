SELECT
    city,
    CAST(weather_date AS DATE) AS weather_day,

    ROUND(AVG(temperature), 2) AS avg_temperature,
    ROUND(MIN(temperature), 2) AS min_temperature,
    ROUND(MAX(temperature), 2) AS max_temperature,

    ROUND(AVG(humidity), 2) AS avg_humidity,
    ROUND(SUM(precipitation), 2) AS total_precipitation,
    ROUND(AVG(wind_speed), 2) AS avg_wind_speed,

    COUNT(*) AS hourly_readings

FROM {{ ref('stg_weather') }}

GROUP BY
    city,
    CAST(weather_date AS DATE)