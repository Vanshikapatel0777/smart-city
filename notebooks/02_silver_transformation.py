# Databricks notebook source
import sys
from pathlib import Path

for src_dir in (Path.cwd() / "src", Path.cwd().parent / "src"):
    if src_dir.exists() and str(src_dir) not in sys.path:
        sys.path.insert(0, str(src_dir))

from pyspark.sql import functions as F

from smart_city import DATASET_SPECS, PipelineConfig
from smart_city.quality import (
    dedup_latest,
    ensure_delta_table,
    log_run_metrics,
    merge_to_delta,
    parse_mixed_date,
    split_by_rules,
)

# COMMAND ----------

cfg = PipelineConfig.from_widgets(dbutils)
ops_table = cfg.fqn("ops", "pipeline_run_metrics")

for name, spec in DATASET_SPECS.items():
    bronze_table = cfg.fqn("bronze", f"bronze_{name}")
    silver_table = cfg.fqn("silver", f"silver_{name}")
    rejected_table = cfg.fqn("silver", f"rejected_{name}")

    bronze_df = spark.table(bronze_table)

    # Process only newly landed Bronze rows based on Silver's high-water mark
    if spark.catalog.tableExists(silver_table):
        last_ts = spark.table(silver_table).agg(F.max("_ingested_at")).collect()[0][0]
        if last_ts is not None:
            bronze_df = bronze_df.filter(F.col("_ingested_at") > F.lit(last_ts))

    raw_count = bronze_df.count()
    if raw_count == 0:
        log_run_metrics(spark, ops_table, cfg.run_id, name, 0, 0, 0, 0)
        print(f"[silver] {name}: no new rows to process")
        continue

    standardized = parse_mixed_date(bronze_df, spec.date_col)
    for txt_col in spec.trim_cols:
        # Collapse blank whitespace strings to NULL so DQ checks catch empty values
        standardized = standardized.withColumn(txt_col, F.expr(f"nullif(trim({txt_col}), '')"))

    deduped = dedup_latest(standardized, spec.pk)
    dedup_count = deduped.count()

    valid_df, rejected_df = split_by_rules(deduped, spec.dq_rules)
    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    # Always initialize both Silver and Quarantine tables so downstream SQL never hits missing-table errors
    ensure_delta_table(spark, rejected_df, rejected_table, spec.cluster_cols)
    if rejected_count > 0:
        rejected_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(
            rejected_table
        )

    ensure_delta_table(spark, valid_df, silver_table, spec.cluster_cols, enable_cdf=True)
    if valid_count > 0:
        # Upsert clean rows by primary key so batch re-runs stay idempotent
        merge_to_delta(spark, valid_df, silver_table, spec.pk, spec.cluster_cols)

    log_run_metrics(
        spark, ops_table, cfg.run_id, name, raw_count, dedup_count, valid_count, rejected_count
    )
    print(f"[silver] {name}: raw={raw_count}, valid={valid_count}, quarantined={rejected_count}")
