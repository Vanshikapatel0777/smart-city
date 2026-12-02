# Databricks notebook source
import sys
from pathlib import Path

# Make src/ importable whether the job launches from repo root or notebooks/
for src_dir in (Path.cwd() / "src", Path.cwd().parent / "src"):
    if src_dir.exists() and str(src_dir) not in sys.path:
        sys.path.insert(0, str(src_dir))

from pyspark.sql import functions as F

from smart_city import DATASET_SPECS, PipelineConfig
from smart_city.quality import ensure_delta_table

# COMMAND ----------

cfg = PipelineConfig.from_widgets(dbutils)

for name, spec in DATASET_SPECS.items():
    target_table = cfg.fqn("bronze", f"bronze_{name}")
    checkpoint_dir = f"{cfg.ops_volume_path}/autoloader/checkpoints/{name}"
    schema_dir = f"{cfg.ops_volume_path}/autoloader/schemas/{name}"

    # Auto Loader tracks already-ingested files incrementally while capturing bad fields in _rescued_data
    raw_stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", schema_dir)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.schemaHints", spec.schema_hints)
        .option("header", "true")
        .option("pathGlobFilter", spec.file_glob)
        .option("rescuedDataColumn", "_rescued_data")
        .load(cfg.raw_volume_path)
        .withColumn("_ingested_at", F.current_timestamp())
        # _metadata.file_path replaces input_file_name() on Unity Catalog compute
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_id", F.lit(cfg.run_id))
    )

    ensure_delta_table(spark, raw_stream, target_table, spec.cluster_cols)

    # Process all pending files in one serverless batch then stop, avoiding idle cluster costs
    query = (
        raw_stream.writeStream.format("delta")
        .option("checkpointLocation", checkpoint_dir)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target_table)
    )
    query.awaitTermination()
    print(f"[bronze] {target_table} synced (batch={cfg.run_id})")
