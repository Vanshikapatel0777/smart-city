-- Databricks notebook source
CREATE WIDGET TEXT catalog DEFAULT 'workspace';

-- COMMAND ----------

-- Bind catalog safely via IDENTIFIER() to avoid SQL string interpolation
USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- 1. Latest Silver data quality pass rates per dataset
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

-- 2. Breakdown of quarantine failure reasons across all rejected Silver tables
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

-- 3. Peak congestion hour per location using QUALIFY instead of a nested subquery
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

-- 4. Daily weather correlation and rainfall tier impact on matched daily grain
SELECT
    CASE
        WHEN total_rainfall_mm = 0 THEN 'No Rain'
        WHEN total_rainfall_mm <= 5 THEN 'Light Rain'
        ELSE 'Heavy Rain'
    END AS rainfall_tier,
    COUNT(*) AS observed_days,
    ROUND(AVG(total_vehicles), 2) AS avg_daily_vehicles,
    ROUND(AVG(avg_speed_kmph), 2) AS avg_speed_kmph,
    ROUND(CORR(total_rainfall_mm, avg_speed_kmph), 3) AS rain_speed_corr
FROM gold.gold_traffic_daily_weather
WHERE total_rainfall_mm IS NOT NULL
GROUP BY 1
ORDER BY avg_daily_vehicles DESC;

-- COMMAND ----------

-- 5. Location safety leaderboard ranked by normalized accident exposure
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

-- 6. City-wide 24-hour congestion profile
SELECT
    hour,
    SUM(total_vehicles) AS total_vehicles,
    ROUND(AVG(avg_speed_kmph), 2) AS avg_speed_kmph
FROM gold.gold_traffic_hourly
GROUP BY hour
ORDER BY hour;

-- COMMAND ----------

-- 7. Delta Lake maintenance: compact Liquid-Clustered files & prune 7-day stale snapshots
OPTIMIZE bronze.bronze_traffic;
OPTIMIZE bronze.bronze_accident;
OPTIMIZE bronze.bronze_weather;

OPTIMIZE silver.silver_traffic;
OPTIMIZE silver.silver_accident;
OPTIMIZE silver.silver_weather;

OPTIMIZE gold.gold_traffic_hourly;
OPTIMIZE gold.gold_traffic_daily_weather;
OPTIMIZE gold.gold_location_summary;

VACUUM silver.silver_traffic RETAIN 168 HOURS;
VACUUM silver.silver_accident RETAIN 168 HOURS;
VACUUM silver.silver_weather RETAIN 168 HOURS;

-- COMMAND ----------

-- Audit recent ACID commits and MERGE statistics on Silver traffic
DESCRIBE HISTORY silver.silver_traffic LIMIT 10;
