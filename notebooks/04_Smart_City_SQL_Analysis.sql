-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 — Smart City Databricks SQL Analytics & Delta Governance
-- MAGIC Comprehensive Databricks SQL analytical suite covering executive city KPIs, hourly congestion curves, peak rush-hour `QUALIFY` windows, normalized crash exposure rankings, accident severity mix, weather/rainfall Pearson correlations, Silver quarantine rule diagnostics, and Delta `OPTIMIZE` / `VACUUM` maintenance.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'workspace';

-- COMMAND ----------

-- Bind catalog safely via IDENTIFIER() to avoid SQL string interpolation
USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- 1. City-wide executive KPI rollup across traffic, accidents, speed, and weather
SELECT
    SUM(total_vehicles) AS total_vehicles,
    SUM(total_accidents) AS total_accidents,
    SUM(total_casualties) AS total_casualties,
    SUM(high_severity_accidents) AS high_severity_accidents,
    ROUND(AVG(avg_speed_kmph), 2) AS overall_avg_speed,
    ROUND(AVG(avg_temperature_c), 2) AS overall_avg_temp,
    ROUND(SUM(total_rainfall_mm), 2) AS total_rainfall_mm,
    COUNT(DISTINCT location_id) AS total_locations
FROM gold.gold_location_summary;

-- COMMAND ----------

-- 2. Location ranking by total traffic volume and average speed
SELECT
    location_id,
    location_name,
    total_vehicles,
    avg_speed_kmph,
    total_accidents,
    total_casualties
FROM gold.gold_location_summary
ORDER BY total_vehicles DESC;

-- COMMAND ----------

-- 3. Top 5 highest-congestion corridors and slowest bottlenecks
SELECT
    location_id,
    location_name,
    total_vehicles,
    ROUND(avg_speed_kmph, 2) AS avg_speed_kmph
FROM gold.gold_location_summary
ORDER BY total_vehicles DESC
LIMIT 5;

-- COMMAND ----------

-- 4. Accident severity distribution (Low, Medium, High) from clean Silver events
SELECT
    COALESCE(severity, 'Unknown') AS accident_severity,
    COUNT(*) AS total_accidents,
    SUM(casualties) AS total_casualties,
    ROUND(AVG(casualties), 2) AS avg_casualties
FROM silver.silver_accident
GROUP BY COALESCE(severity, 'Unknown')
ORDER BY total_accidents DESC;

-- COMMAND ----------

-- 5. City-wide 24-hour traffic and speed curve (hours 0 to 23)
SELECT
    hour,
    SUM(total_vehicles) AS total_vehicles,
    ROUND(AVG(avg_speed_kmph), 2) AS avg_speed_kmph
FROM gold.gold_traffic_hourly
GROUP BY hour
ORDER BY hour;

-- COMMAND ----------

-- 6. Top 5 peak rush hours city-wide
SELECT
    hour,
    SUM(total_vehicles) AS total_vehicles,
    ROUND(AVG(avg_speed_kmph), 2) AS avg_speed_kmph
FROM gold.gold_traffic_hourly
GROUP BY hour
ORDER BY total_vehicles DESC
LIMIT 5;

-- COMMAND ----------

-- 7. Peak congestion hour per location using QUALIFY instead of a nested subquery
WITH hourly_totals AS (
    SELECT
        location_id,
        location_name,
        hour,
        SUM(total_vehicles) AS total_vehicles,
        ROUND(AVG(avg_speed_kmph), 2) AS avg_speed_kmph
    FROM gold.gold_traffic_hourly
    GROUP BY location_id, location_name, hour
)
SELECT
    location_id,
    location_name,
    hour AS peak_hour,
    total_vehicles,
    avg_speed_kmph
FROM hourly_totals
QUALIFY ROW_NUMBER() OVER (PARTITION BY location_id ORDER BY total_vehicles DESC) = 1
ORDER BY total_vehicles DESC;

-- COMMAND ----------

-- 8. Daily weather correlation and rainfall tier impact on matched daily grain
SELECT
    CASE
        WHEN total_rainfall_mm = 0 THEN 'No Rain'
        WHEN total_rainfall_mm <= 5 THEN 'Light Rain'
        ELSE 'Heavy Rain'
    END AS rainfall_tier,
    COUNT(*) AS observed_days,
    ROUND(AVG(total_vehicles), 2) AS avg_daily_vehicles,
    ROUND(AVG(avg_speed_kmph), 2) AS avg_speed_kmph,
    ROUND(AVG(total_rainfall_mm), 2) AS avg_rainfall_mm,
    ROUND(CORR(total_rainfall_mm, avg_speed_kmph), 3) AS rain_speed_corr,
    ROUND(CORR(total_rainfall_mm, total_vehicles), 3) AS rain_vehicle_corr
FROM gold.gold_traffic_daily_weather
WHERE total_rainfall_mm IS NOT NULL
GROUP BY 1
ORDER BY avg_rainfall_mm ASC;

-- COMMAND ----------

-- 9. Location safety leaderboard ranked by normalized accident exposure
SELECT
    location_id,
    location_name,
    total_vehicles,
    avg_speed_kmph,
    total_accidents,
    total_casualties,
    high_severity_accidents,
    accidents_per_10k_vehicles,
    DENSE_RANK() OVER (ORDER BY accidents_per_10k_vehicles DESC) AS risk_rank
FROM gold.gold_location_summary
ORDER BY risk_rank, location_id;

-- COMMAND ----------

-- 10. Location weather and daily traffic summary from matched daily grain
SELECT
    location_name,
    COUNT(*) AS observed_days,
    SUM(total_vehicles) AS total_vehicles,
    ROUND(AVG(avg_speed_kmph), 2) AS avg_speed_kmph,
    ROUND(AVG(avg_temperature_c), 2) AS avg_temperature_c,
    ROUND(AVG(total_rainfall_mm), 2) AS avg_rainfall_mm
FROM gold.gold_traffic_daily_weather
GROUP BY location_name
ORDER BY total_vehicles DESC;

-- COMMAND ----------

-- 11. Latest Silver data quality pass rates per dataset
SELECT
    dataset,
    run_id,
    raw_count,
    dedup_count,
    valid_count,
    rejected_count,
    pass_rate_pct,
    recorded_at
FROM ops.pipeline_run_metrics
QUALIFY ROW_NUMBER() OVER (PARTITION BY dataset ORDER BY recorded_at DESC) = 1
ORDER BY dataset;

-- COMMAND ----------

-- 12. Breakdown of quarantine failure reasons across all rejected Silver tables
WITH all_rejects AS (
    SELECT 'traffic' AS dataset, failed_rules FROM silver.rejected_traffic
    UNION ALL
    SELECT 'accident' AS dataset, failed_rules FROM silver.rejected_accident
    UNION ALL
    SELECT 'weather' AS dataset, failed_rules FROM silver.rejected_weather
)
SELECT
    dataset,
    rule_name,
    COUNT(*) AS failed_rows
FROM all_rejects
LATERAL VIEW EXPLODE(failed_rules) exploded AS rule_name
GROUP BY dataset, rule_name
ORDER BY failed_rows DESC;

-- COMMAND ----------

-- 13. Catalog metadata inspection and schema check
SHOW TABLES IN gold;
DESCRIBE TABLE gold.gold_traffic_daily_weather;

-- COMMAND ----------

-- 14. Delta Lake maintenance: compact Liquid-Clustered files & prune 7-day stale snapshots
OPTIMIZE bronze.bronze_traffic;
OPTIMIZE bronze.bronze_accident;
OPTIMIZE bronze.bronze_weather;

OPTIMIZE silver.silver_traffic;
OPTIMIZE silver.silver_accident;
OPTIMIZE silver.silver_weather;

OPTIMIZE gold.gold_traffic_hourly;
OPTIMIZE gold.gold_accident_summary;
OPTIMIZE gold.gold_weather_daily;
OPTIMIZE gold.gold_traffic_daily_weather;
OPTIMIZE gold.gold_location_summary;

VACUUM silver.silver_traffic RETAIN 168 HOURS;
VACUUM silver.silver_accident RETAIN 168 HOURS;
VACUUM silver.silver_weather RETAIN 168 HOURS;

-- Audit recent ACID commits and MERGE statistics on Silver traffic
DESCRIBE HISTORY silver.silver_traffic LIMIT 10;
