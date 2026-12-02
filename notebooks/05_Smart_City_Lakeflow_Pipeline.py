# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Smart City Lakeflow Spark Declarative Pipeline (SDP / DLT)
# MAGIC Declarative `pyspark.pipelines` counterpart to Notebooks 01–03 using `@dp.table`, `@dp.expect_all_or_drop`, and `@dp.materialized_view` for serverless Databricks Workflows → Pipelines.

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Pull landing volume from Lakeflow pipeline configuration so dev and prod stay decoupled
RAW_VOLUME_PATH = spark.conf.get("raw_volume_path", "/Volumes/workspace/default/raw_files")

TRAFFIC_VALID_RULES = {
    "no_rescued_data": "_rescued_data IS NULL",
    "valid_pk": "traffic_id IS NOT NULL",
    "valid_location": "location_id IS NOT NULL AND location_name IS NOT NULL",
    "valid_record_date": "record_date IS NOT NULL",
    "valid_hour": "hour BETWEEN 0 AND 23",
    "non_negative_vehicles": "vehicle_count >= 0",
    "non_negative_speed": "avg_speed_kmph >= 0",
}

ACCIDENT_VALID_RULES = {
    "no_rescued_data": "_rescued_data IS NULL",
    "valid_pk": "accident_id IS NOT NULL",
    "valid_location": "location_id IS NOT NULL AND location_name IS NOT NULL",
    "valid_accident_date": "accident_date IS NOT NULL",
    "valid_hour": "hour BETWEEN 0 AND 23",
    "valid_severity": "severity IN ('Low', 'Medium', 'High')",
    "non_negative_casualties": "casualties >= 0",
}

WEATHER_VALID_RULES = {
    "no_rescued_data": "_rescued_data IS NULL",
    "valid_pk": "weather_id IS NOT NULL",
    "valid_location": "location_id IS NOT NULL AND location_name IS NOT NULL",
    "valid_weather_date": "weather_date IS NOT NULL",
    "valid_temperature": "temperature_c BETWEEN -50 AND 60",
    "non_negative_rainfall": "rainfall_mm >= 0",
}


def _read_autoloader(file_glob: str, schema_hints: str):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.schemaHints", schema_hints)
        .option("header", "true")
        .option("pathGlobFilter", file_glob)
        .option("rescuedDataColumn", "_rescued_data")
        .load(RAW_VOLUME_PATH)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def _parse_date(df, col_name: str):
    raw_str = F.col(col_name).cast("string")
    parsed = F.coalesce(
        F.try_to_timestamp(raw_str, F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(raw_str, F.lit("dd/MM/yyyy")),
    ).cast("date")
    return df.withColumn(col_name, parsed)


@dp.table(name="bronze_traffic_sdp", comment="Raw traffic CSV landings via Auto Loader")
def bronze_traffic_sdp():
    return _read_autoloader(
        "traffic*.csv",
        "traffic_id STRING, location_id STRING, location_name STRING, "
        "record_date STRING, hour INT, vehicle_count INT, avg_speed_kmph DOUBLE",
    )


@dp.table(name="bronze_accident_sdp", comment="Raw accident CSV landings via Auto Loader")
def bronze_accident_sdp():
    return _read_autoloader(
        "accident*.csv",
        "accident_id STRING, location_id STRING, location_name STRING, "
        "accident_date STRING, hour INT, severity STRING, casualties INT",
    )


@dp.table(name="bronze_weather_sdp", comment="Raw weather CSV landings via Auto Loader")
def bronze_weather_sdp():
    return _read_autoloader(
        "weather*.csv",
        "weather_id STRING, location_id STRING, location_name STRING, "
        "weather_date STRING, temperature_c DOUBLE, rainfall_mm DOUBLE",
    )


# Declarative expectations drop invalid rows automatically and log metrics to the pipeline event log
@dp.table(name="silver_traffic_sdp", comment="Validated traffic telemetry")
@dp.expect_all_or_drop(TRAFFIC_VALID_RULES)
def silver_traffic_sdp():
    df = spark.readStream.table("bronze_traffic_sdp")
    return _parse_date(df, "record_date").withColumn(
        "location_name", F.expr("nullif(trim(location_name), '')")
    )


@dp.table(name="silver_accident_sdp", comment="Validated traffic accident events")
@dp.expect_all_or_drop(ACCIDENT_VALID_RULES)
def silver_accident_sdp():
    df = spark.readStream.table("bronze_accident_sdp")
    return (
        _parse_date(df, "accident_date")
        .withColumn("location_name", F.expr("nullif(trim(location_name), '')"))
        .withColumn("severity", F.expr("nullif(trim(severity), '')"))
    )


@dp.table(name="silver_weather_sdp", comment="Validated weather observations")
@dp.expect_all_or_drop(WEATHER_VALID_RULES)
def silver_weather_sdp():
    df = spark.readStream.table("bronze_weather_sdp")
    return _parse_date(df, "weather_date").withColumn(
        "location_name", F.expr("nullif(trim(location_name), '')")
    )


@dp.materialized_view(
    name="gold_traffic_daily_weather_sdp",
    comment="Daily matched traffic and weather grain view",
)
def gold_traffic_daily_weather_sdp():
    # Aggregate hourly traffic up to daily grain before joining weather observations
    traffic_daily = spark.read.table("silver_traffic_sdp").groupBy("location_id", "record_date").agg(
        F.first("location_name", ignorenulls=True).alias("location_name"),
        F.sum("vehicle_count").alias("total_vehicles"),
        F.round(F.avg("avg_speed_kmph"), 2).alias("avg_speed_kmph"),
    )
    weather_daily = spark.read.table("silver_weather_sdp").groupBy("location_id", "weather_date").agg(
        F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
        F.round(F.sum("rainfall_mm"), 2).alias("total_rainfall_mm"),
    )
    return (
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


@dp.materialized_view(
    name="gold_location_summary_sdp", comment="Location KPIs across traffic, accidents, and weather"
)
def gold_location_summary_sdp():
    # Materialized views read upstream streaming tables in batch for incremental BI refresh
    traffic = spark.read.table("silver_traffic_sdp").groupBy("location_id").agg(
        F.first("location_name", ignorenulls=True).alias("location_name"),
        F.sum("vehicle_count").alias("total_vehicles"),
        F.round(F.avg("avg_speed_kmph"), 2).alias("avg_speed_kmph"),
    )
    accidents = spark.read.table("silver_accident_sdp").groupBy("location_id").agg(
        F.count("accident_id").alias("total_accidents"),
        F.sum("casualties").alias("total_casualties"),
        F.count_if(F.col("severity") == "High").alias("high_severity_accidents"),
    )
    weather = spark.read.table("silver_weather_sdp").groupBy("location_id").agg(
        F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
        F.round(F.sum("rainfall_mm"), 2).alias("total_rainfall_mm"),
    )
    return (
        traffic.join(accidents, "location_id", "left")
        .join(weather, "location_id", "left")
        .withColumn("total_accidents", F.coalesce(F.col("total_accidents"), F.lit(0)))
        .withColumn("total_casualties", F.coalesce(F.col("total_casualties"), F.lit(0)))
        .withColumn("high_severity_accidents", F.coalesce(F.col("high_severity_accidents"), F.lit(0)))
        .withColumn(
            "accidents_per_10k_vehicles",
            F.round(F.try_divide(F.col("total_accidents") * F.lit(10000.0), F.col("total_vehicles")), 2),
        )
    )
