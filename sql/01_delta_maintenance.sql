-- Databricks notebook source
CREATE WIDGET TEXT catalog DEFAULT 'workspace';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);

-- COMMAND ----------

-- Compact small files produced by incremental streaming and MERGE runs
OPTIMIZE bronze.bronze_traffic;
OPTIMIZE bronze.bronze_accident;
OPTIMIZE bronze.bronze_weather;

OPTIMIZE silver.silver_traffic;
OPTIMIZE silver.silver_accident;
OPTIMIZE silver.silver_weather;

OPTIMIZE gold.gold_traffic_hourly;
OPTIMIZE gold.gold_traffic_daily_weather;
OPTIMIZE gold.gold_location_summary;

-- COMMAND ----------

-- Prune stale Delta snapshots older than the 7-day time-travel retention window
VACUUM silver.silver_traffic RETAIN 168 HOURS;
VACUUM silver.silver_accident RETAIN 168 HOURS;
VACUUM silver.silver_weather RETAIN 168 HOURS;

-- COMMAND ----------

-- Audit recent ACID commits and MERGE metrics on Silver traffic
DESCRIBE HISTORY silver.silver_traffic LIMIT 10;
