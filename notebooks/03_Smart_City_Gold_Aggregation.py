# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Smart City Gold Business Marts & Grain Validation
# MAGIC Builds five Liquid-Clustered Delta Gold tables (`gold_traffic_hourly`, `gold_accident_summary`, `gold_weather_daily`, `gold_traffic_daily_weather`, `gold_location_summary`), inspects every table visually, and executes the complete Gold data quality & grain-uniqueness audit suite.

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace", "Unity Catalog")
catalog = dbutils.widgets.get("catalog").strip()
spark.sql(f"USE CATALOG {catalog}")
print("Starting Gold Layer Development | Catalog:", catalog)


def write_gold_mart(df: DataFrame, table_fqn: str, cluster_cols: tuple[str, ...]) -> None:
    # Gold summaries are compact marts, so atomic overwrite + Liquid Clustering keeps updates simple
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_fqn)
    spark.sql(f"ALTER TABLE {table_fqn} CLUSTER BY ({', '.join(cluster_cols)})")

# COMMAND ----------

traffic = spark.table(f"{catalog}.silver.silver_traffic")
accidents = spark.table(f"{catalog}.silver.silver_accident")
weather = spark.table(f"{catalog}.silver.silver_weather")

print(f"Silver Input Counts -> traffic: {traffic.count()} | accident: {accidents.count()} | weather: {weather.count()}")
traffic.printSchema()
accidents.printSchema()
weather.printSchema()

# COMMAND ----------

# 1. Gold Hourly Traffic Summary
traffic_hourly = traffic.groupBy("location_id", "record_date", "hour").agg(
    F.first("location_name", ignorenulls=True).alias("location_name"),
    F.sum("vehicle_count").alias("total_vehicles"),
    F.round(F.avg("avg_speed_kmph"), 2).alias("avg_speed_kmph"),
    F.count("*").alias("reading_count"),
)
write_gold_mart(traffic_hourly, f"{catalog}.gold.gold_traffic_hourly", ("location_id", "record_date"))
display(spark.table(f"{catalog}.gold.gold_traffic_hourly").limit(50))

# COMMAND ----------

# 2. Gold Accident Summary (with High/Medium/Low severity splits)
accident_summary = accidents.groupBy("location_id").agg(
    F.first("location_name", ignorenulls=True).alias("location_name"),
    F.count("accident_id").alias("total_accidents"),
    F.sum("casualties").alias("total_casualties"),
    F.round(F.avg("casualties"), 2).alias("avg_casualties"),
    F.count_if(F.col("severity") == "High").alias("high_severity_accidents"),
    F.count_if(F.col("severity") == "Medium").alias("medium_severity_accidents"),
    F.count_if(F.col("severity") == "Low").alias("low_severity_accidents"),
)
write_gold_mart(accident_summary, f"{catalog}.gold.gold_accident_summary", ("location_id",))
display(spark.table(f"{catalog}.gold.gold_accident_summary"))

# COMMAND ----------

# 3. Gold Daily Weather Summary
weather_daily = weather.groupBy("location_id", "weather_date").agg(
    F.first("location_name", ignorenulls=True).alias("location_name"),
    F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
    F.round(F.sum("rainfall_mm"), 2).alias("total_rainfall_mm"),
    F.round(F.max("rainfall_mm"), 2).alias("max_rainfall_mm"),
    F.count("weather_id").alias("weather_observations"),
)
write_gold_mart(weather_daily, f"{catalog}.gold.gold_weather_daily", ("location_id", "weather_date"))
display(spark.table(f"{catalog}.gold.gold_weather_daily").limit(50))

# COMMAND ----------

# 4. Gold Matched Daily Traffic & Weather Impact Mart
# Roll traffic up to daily grain before joining daily weather so rainfall isn't multiplied across 24 hours
traffic_daily = traffic.groupBy("location_id", "record_date").agg(
    F.first("location_name", ignorenulls=True).alias("location_name"),
    F.sum("vehicle_count").alias("total_vehicles"),
    F.round(F.avg("avg_speed_kmph"), 2).alias("avg_speed_kmph"),
)
traffic_daily_weather = (
    traffic_daily.alias("t")
    .join(
        weather_daily.alias("w"),
        (F.col("t.location_id") == F.col("w.location_id"))
        & (F.col("t.record_date") == F.col("w.weather_date")),
        "left",
    )
    .select(
        F.col("t.location_id"),
        F.col("t.location_name"),
        F.col("t.record_date"),
        F.col("t.total_vehicles"),
        F.col("t.avg_speed_kmph"),
        F.col("w.avg_temperature_c"),
        F.col("w.total_rainfall_mm"),
    )
)
write_gold_mart(
    traffic_daily_weather, f"{catalog}.gold.gold_traffic_daily_weather", ("location_id", "record_date")
)
combined_df = spark.table(f"{catalog}.gold.gold_traffic_daily_weather")
print("gold_traffic_daily_weather rows:", combined_df.count())
display(combined_df)

# COMMAND ----------

# 5. Unified Location Summary Mart (Traffic + Accidents + Weather + Normalized Risk Exposure)
traffic_loc = traffic.groupBy("location_id").agg(
    F.first("location_name", ignorenulls=True).alias("location_name"),
    F.sum("vehicle_count").alias("total_vehicles"),
    F.round(F.avg("avg_speed_kmph"), 2).alias("avg_speed_kmph"),
)
weather_loc = weather.groupBy("location_id").agg(
    F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
    F.round(F.sum("rainfall_mm"), 2).alias("total_rainfall_mm"),
)

# Join all domain summaries strictly on location_id instead of location_name
location_summary = (
    traffic_loc.alias("t")
    .join(accident_summary.alias("a"), "location_id", "left")
    .join(weather_loc.alias("w"), "location_id", "left")
    .select(
        F.col("t.location_id"),
        F.col("t.location_name"),
        F.col("t.total_vehicles"),
        F.col("t.avg_speed_kmph"),
        F.coalesce(F.col("a.total_accidents"), F.lit(0)).alias("total_accidents"),
        F.coalesce(F.col("a.total_casualties"), F.lit(0)).alias("total_casualties"),
        F.coalesce(F.col("a.high_severity_accidents"), F.lit(0)).alias("high_severity_accidents"),
        # Use try_divide to prevent ANSI zero-division failures on low-volume locations
        F.round(
            F.try_divide(
                F.coalesce(F.col("a.total_accidents"), F.lit(0)) * F.lit(10000.0),
                F.col("t.total_vehicles"),
            ),
            2,
        ).alias("accidents_per_10k_vehicles"),
        F.col("w.avg_temperature_c"),
        F.col("w.total_rainfall_mm"),
    )
)
write_gold_mart(location_summary, f"{catalog}.gold.gold_location_summary", ("location_id",))
display(spark.table(f"{catalog}.gold.gold_location_summary").orderBy(F.col("accidents_per_10k_vehicles").desc()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Tables Existence & Audit Verification Suite

# COMMAND ----------

gold_tables = [
    "gold_traffic_hourly",
    "gold_accident_summary",
    "gold_weather_daily",
    "gold_traffic_daily_weather",
    "gold_location_summary",
]
for tbl in gold_tables:
    fqn = f"{catalog}.gold.{tbl}"
    exists = spark.catalog.tableExists(fqn)
    cnt = spark.table(fqn).count() if exists else 0
    print(f"Table: {fqn} | Status: {'CREATED' if exists else 'MISSING'} | Rows: {cnt}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Executive Rollup Reconciliation Check
# MAGIC SELECT
# MAGIC     (SELECT SUM(total_vehicles) FROM gold.gold_location_summary) AS total_vehicles,
# MAGIC     (SELECT SUM(total_accidents) FROM gold.gold_accident_summary) AS total_accidents,
# MAGIC     (SELECT ROUND(AVG(avg_speed_kmph), 2) FROM gold.gold_location_summary) AS avg_speed_kmph,
# MAGIC     (SELECT COUNT(DISTINCT location_id) FROM gold.gold_location_summary) AS total_locations;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Weather Match Completeness Audit on Matched Daily Grain
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(avg_temperature_c) AS valid_temperature_records,
# MAGIC     COUNT(*) - COUNT(avg_temperature_c) AS missing_temperature_records
# MAGIC FROM gold.gold_traffic_daily_weather;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Daily Grain Duplicate Assert (expected: 0 rows)
# MAGIC SELECT
# MAGIC     location_id,
# MAGIC     record_date,
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC FROM gold.gold_traffic_daily_weather
# MAGIC GROUP BY location_id, record_date
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Column-by-Column Null Check on gold_traffic_daily_weather
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     SUM(CASE WHEN location_id IS NULL THEN 1 ELSE 0 END) AS missing_location_id,
# MAGIC     SUM(CASE WHEN record_date IS NULL THEN 1 ELSE 0 END) AS missing_record_date,
# MAGIC     SUM(CASE WHEN total_vehicles IS NULL THEN 1 ELSE 0 END) AS missing_vehicles,
# MAGIC     SUM(CASE WHEN avg_speed_kmph IS NULL THEN 1 ELSE 0 END) AS missing_speed,
# MAGIC     SUM(CASE WHEN avg_temperature_c IS NULL THEN 1 ELSE 0 END) AS missing_temperature,
# MAGIC     SUM(CASE WHEN total_rainfall_mm IS NULL THEN 1 ELSE 0 END) AS missing_rainfall
# MAGIC FROM gold.gold_traffic_daily_weather;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Negative & Out-of-Bounds Value Assert Across Gold Marts (all counts should be 0)
# MAGIC SELECT
# MAGIC     (SELECT COUNT_IF(total_vehicles < 0) FROM gold.gold_traffic_hourly) AS negative_vehicles,
# MAGIC     (SELECT COUNT_IF(avg_speed_kmph < 0) FROM gold.gold_traffic_hourly) AS negative_speed,
# MAGIC     (SELECT COUNT_IF(hour < 0 OR hour > 23) FROM gold.gold_traffic_hourly) AS invalid_hour,
# MAGIC     (SELECT COUNT_IF(total_rainfall_mm < 0) FROM gold.gold_traffic_daily_weather) AS negative_rainfall,
# MAGIC     (SELECT COUNT_IF(avg_temperature_c < -50 OR avg_temperature_c > 60) FROM gold.gold_traffic_daily_weather) AS unusual_temperature;
