# Databricks notebook source
import sys
from pathlib import Path

for src_dir in (Path.cwd() / "src", Path.cwd().parent / "src"):
    if src_dir.exists() and str(src_dir) not in sys.path:
        sys.path.insert(0, str(src_dir))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from smart_city import PipelineConfig


def write_gold_mart(df: DataFrame, table_fqn: str, cluster_cols: tuple[str, ...]) -> None:
    # Gold summaries are small aggregated marts, so atomic overwrite + Liquid Clustering stays clean
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        table_fqn
    )
    spark.sql(f"ALTER TABLE {table_fqn} CLUSTER BY ({', '.join(cluster_cols)})")


# COMMAND ----------

cfg = PipelineConfig.from_widgets(dbutils)

traffic = spark.table(cfg.fqn("silver", "silver_traffic"))
accidents = spark.table(cfg.fqn("silver", "silver_accident"))
weather = spark.table(cfg.fqn("silver", "silver_weather"))

traffic_hourly = traffic.groupBy("location_id", "record_date", "hour").agg(
    F.first("location_name", ignorenulls=True).alias("location_name"),
    F.sum("vehicle_count").alias("total_vehicles"),
    F.round(F.avg("avg_speed_kmph"), 2).alias("avg_speed_kmph"),
    F.count("*").alias("reading_count"),
)
write_gold_mart(
    traffic_hourly, cfg.fqn("gold", "gold_traffic_hourly"), ("location_id", "record_date")
)

accident_summary = accidents.groupBy("location_id").agg(
    F.first("location_name", ignorenulls=True).alias("location_name"),
    F.count("accident_id").alias("total_accidents"),
    F.sum("casualties").alias("total_casualties"),
    F.round(F.avg("casualties"), 2).alias("avg_casualties"),
    F.count_if(F.col("severity") == "High").alias("high_severity_accidents"),
    F.count_if(F.col("severity") == "Medium").alias("medium_severity_accidents"),
    F.count_if(F.col("severity") == "Low").alias("low_severity_accidents"),
)
write_gold_mart(accident_summary, cfg.fqn("gold", "gold_accident_summary"), ("location_id",))

weather_daily = weather.groupBy("location_id", "weather_date").agg(
    F.first("location_name", ignorenulls=True).alias("location_name"),
    F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
    F.round(F.sum("rainfall_mm"), 2).alias("total_rainfall_mm"),
    F.round(F.max("rainfall_mm"), 2).alias("max_rainfall_mm"),
    F.count("weather_id").alias("weather_observations"),
)
write_gold_mart(weather_daily, cfg.fqn("gold", "gold_weather_daily"), ("location_id", "weather_date"))

# Aggregate traffic to daily grain before joining daily weather so rainfall isn't multiplied across hours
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
    traffic_daily_weather,
    cfg.fqn("gold", "gold_traffic_daily_weather"),
    ("location_id", "record_date"),
)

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
        # Normalize accidents per 10k vehicles with try_divide to prevent zero-division failures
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
write_gold_mart(location_summary, cfg.fqn("gold", "gold_location_summary"), ("location_id",))
print("[gold] all 5 marts materialized")
