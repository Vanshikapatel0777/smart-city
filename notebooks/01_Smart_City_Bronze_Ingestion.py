# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Smart City Bronze Ingestion (Auto Loader)
# MAGIC Reads raw `traffic*.csv`, `accident*.csv`, and `weather*.csv` files from Unity Catalog Volumes incrementally via Databricks Auto Loader (`cloudFiles`), attaches lineage metadata (`_ingested_at`, `_source_file`, `_batch_id`), isolates malformed fields into `_rescued_data`, and persists Liquid-Clustered Delta Bronze tables.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F

print("Spark Version:", spark.version)

dbutils.widgets.text("catalog", "workspace", "Unity Catalog")
dbutils.widgets.text("raw_volume_path", "/Volumes/workspace/default/raw_files", "Raw CSV Volume Path")
dbutils.widgets.text("ops_volume_path", "/Volumes/workspace/ops/checkpoints", "Checkpoint Volume Path")

catalog = dbutils.widgets.get("catalog").strip()
raw_volume_path = dbutils.widgets.get("raw_volume_path").strip().rstrip("/")
ops_volume_path = dbutils.widgets.get("ops_volume_path").strip().rstrip("/")
run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

print(f"[config] catalog={catalog}, raw_volume_path={raw_volume_path}, run_id={run_id}")

# COMMAND ----------

# Ensure target schemas and Volumes exist even if Notebook 00 was skipped
spark.sql(f"USE CATALOG {catalog}")
for schema_name in ("bronze", "silver", "gold", "ops"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_name}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.default.raw_files")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.ops.checkpoints")

# COMMAND ----------

# List landed CSV files inside the Unity Catalog Volume
display(dbutils.fs.ls(raw_volume_path))

# COMMAND ----------

# Keep raw dates as STRING in Bronze so mixed date formats (yyyy-MM-dd / dd/MM/yyyy) never fail ingestion
BRONZE_SOURCES = {
    "traffic": {
        "file_glob": "traffic*.csv",
        "schema_hints": (
            "traffic_id STRING, location_id STRING, location_name STRING, "
            "record_date STRING, hour INT, vehicle_count INT, avg_speed_kmph DOUBLE"
        ),
        "cluster_cols": ("location_id", "record_date"),
    },
    "accident": {
        "file_glob": "accident*.csv",
        "schema_hints": (
            "accident_id STRING, location_id STRING, location_name STRING, "
            "accident_date STRING, hour INT, severity STRING, casualties INT"
        ),
        "cluster_cols": ("location_id", "accident_date"),
    },
    "weather": {
        "file_glob": "weather*.csv",
        "schema_hints": (
            "weather_id STRING, location_id STRING, location_name STRING, "
            "weather_date STRING, temperature_c DOUBLE, rainfall_mm DOUBLE"
        ),
        "cluster_cols": ("location_id", "weather_date"),
    },
}

# COMMAND ----------

for name, spec in BRONZE_SOURCES.items():
    target_table = f"{catalog}.bronze.bronze_{name}"
    checkpoint_dir = f"{ops_volume_path}/autoloader/checkpoints/{name}"
    schema_dir = f"{ops_volume_path}/autoloader/schemas/{name}"

    # Auto Loader tracks processed files incrementally and isolates malformed columns in _rescued_data
    raw_stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", schema_dir)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.schemaHints", spec["schema_hints"])
        .option("header", "true")
        .option("pathGlobFilter", spec["file_glob"])
        .option("rescuedDataColumn", "_rescued_data")
        .load(raw_volume_path)
        .withColumn("_ingested_at", F.current_timestamp())
        # _metadata.file_path replaces deprecated input_file_name() on Unity Catalog compute
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_id", F.lit(run_id))
    )

    # Drain all pending files in one serverless batch then stop cleanly
    query = (
        raw_stream.writeStream.format("delta")
        .option("checkpointLocation", checkpoint_dir)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target_table)
    )
    query.awaitTermination()

    # Apply Liquid Clustering after table creation so streaming writers stay compatible across DBR versions
    spark.sql(f"ALTER TABLE {target_table} CLUSTER BY ({', '.join(spec['cluster_cols'])})")
    print(f"[bronze] {target_table} synced (batch={run_id})")

# COMMAND ----------

# Inspect Bronze Traffic schema, record count, and sample rows
bronze_traffic_df = spark.table(f"{catalog}.bronze.bronze_traffic")
bronze_traffic_df.printSchema()
print("Traffic Records:", bronze_traffic_df.count())
display(bronze_traffic_df.limit(100))

# COMMAND ----------

# Inspect Bronze Accident schema, record count, and sample rows
bronze_accident_df = spark.table(f"{catalog}.bronze.bronze_accident")
bronze_accident_df.printSchema()
print("Accident Records:", bronze_accident_df.count())
display(bronze_accident_df.limit(100))

# COMMAND ----------

# Inspect Bronze Weather schema, record count, and sample rows
bronze_weather_df = spark.table(f"{catalog}.bronze.bronze_weather")
bronze_weather_df.printSchema()
print("Weather Records:", bronze_weather_df.count())
display(bronze_weather_df.limit(100))

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze_traffic' AS table_name, COUNT(*) AS row_count FROM bronze.bronze_traffic
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_accident' AS table_name, COUNT(*) AS row_count FROM bronze.bronze_accident
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_weather' AS table_name, COUNT(*) AS row_count FROM bronze.bronze_weather;
