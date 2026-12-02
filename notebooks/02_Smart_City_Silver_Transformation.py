# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Smart City Silver Transformation & Quarantine Engine
# MAGIC Profiles Bronze data quality per domain, parses mixed ISO/slash dates safely via `F.try_to_timestamp`, performs deterministic Window deduplication while preserving null-PK records for quarantine, routes every invalid row into `silver.rejected_*` with full `failed_rules` diagnostics, upserts clean rows idempotently via Delta `MERGE INTO`, and logs telemetry into `ops.pipeline_run_metrics`.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace", "Unity Catalog")
catalog = dbutils.widgets.get("catalog").strip()
run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
spark.sql(f"USE CATALOG {catalog}")
print(f"[silver] Active catalog={catalog}, run_id={run_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Exploratory Inspection of Bronze Tables
# MAGIC Restores full table, schema, count, duplicate, and column-level null profiling prior to Silver cleansing.

# COMMAND ----------

# Inspect Bronze tables currently registered in Unity Catalog
display(spark.sql(f"SHOW TABLES IN {catalog}.bronze"))

# COMMAND ----------

traffic_bronze = spark.table(f"{catalog}.bronze.bronze_traffic")
accident_bronze = spark.table(f"{catalog}.bronze.bronze_accident")
weather_bronze = spark.table(f"{catalog}.bronze.bronze_weather")

traffic_bronze.printSchema()
accident_bronze.printSchema()
weather_bronze.printSchema()

# COMMAND ----------

display(traffic_bronze.limit(25))

# COMMAND ----------

display(accident_bronze.limit(25))

# COMMAND ----------

display(weather_bronze.limit(25))

# COMMAND ----------


def profile_bronze_dataset(df: DataFrame, pk_col: str, date_col: str, numeric_cols: tuple[str, ...], domain_label: str) -> None:
    # Compute total rows, unique primary keys, duplicates, per-column NULL audit, and numeric summary
    total_rows = df.count()
    distinct_pks = df.select(pk_col).distinct().count()
    dup_rows = total_rows - distinct_pks
    print(f"=== {domain_label.upper()} PROFILE ===")
    print(f"Total Records: {total_rows} | Unique {pk_col}: {distinct_pks} | Duplicates/Null-Key Collisions: {dup_rows}")
    df.select(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).show(truncate=False)
    df.select(*numeric_cols).describe().show()
    invalid_dates = df.filter(
        F.coalesce(
            F.try_to_timestamp(F.col(date_col).cast("string"), F.lit("yyyy-MM-dd")),
            F.try_to_timestamp(F.col(date_col).cast("string"), F.lit("dd/MM/yyyy")),
        ).isNull()
    ).count()
    print(f"Unparseable `{date_col}` count: {invalid_dates}\n")


profile_bronze_dataset(traffic_bronze, "traffic_id", "record_date", ("hour", "vehicle_count", "avg_speed_kmph"), "traffic")
profile_bronze_dataset(accident_bronze, "accident_id", "accident_date", ("hour", "casualties"), "accident")
profile_bronze_dataset(weather_bronze, "weather_id", "weather_date", ("temperature_c", "rainfall_mm"), "weather")

# Check distinct accident severities (spots rogue values such as 'Severe' or blanks before Silver rules run)
accident_bronze.select("severity").distinct().show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Reusable Silver Transformation, Deduplication, Quarantine & Merge Helpers

# COMMAND ----------


def parse_mixed_date(df: DataFrame, col_name: str) -> DataFrame:
    # Upstream exports mix ISO and slash dates; try_to_timestamp returns NULL instead of crashing
    raw_str = F.col(col_name).cast("string")
    parsed = F.coalesce(
        F.try_to_timestamp(raw_str, F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(raw_str, F.lit("dd/MM/yyyy")),
    ).cast("date")
    return df.withColumn(col_name, parsed)


def dedup_latest(df: DataFrame, pk_col: str) -> DataFrame:
    # Break duplicate-key ties deterministically using latest ingestion timestamp
    win = Window.partitionBy(pk_col).orderBy(
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
    )
    non_null = (
        df.filter(F.col(pk_col).isNotNull())
        .withColumn("_rn", F.row_number().over(win))
        .filter("_rn = 1")
        .drop("_rn")
    )
    # Keep null-PK rows separate so every malformed row hits quarantine rather than collapsing
    return non_null.unionByName(df.filter(F.col(pk_col).isNull()))


def split_by_rules(df: DataFrame, rules: dict[str, str]) -> tuple[DataFrame, DataFrame]:
    active_rules = {
        name: expr
        for name, expr in rules.items()
        if name != "corrupt_rescued_data" or "_rescued_data" in df.columns
    }
    # Collect every violated rule per row into failed_rules instead of stopping on the first failure
    checks = [F.when(F.expr(expr), F.lit(name)) for name, expr in active_rules.items()]
    flagged = df.withColumn(
        "failed_rules",
        F.filter(F.array(*checks), lambda rule: rule.isNotNull()),
    )
    drop_cols = [c for c in ("failed_rules", "_rescued_data") if c in flagged.columns]
    valid_df = flagged.filter(F.size("failed_rules") == 0).drop(*drop_cols)
    rejected_df = flagged.filter(F.size("failed_rules") > 0).withColumn(
        "_quarantined_at", F.current_timestamp()
    )
    return valid_df, rejected_df


def ensure_delta_table(
    df: DataFrame, target_table: str, cluster_cols: tuple[str, ...], enable_cdf: bool = False
) -> None:
    if spark.catalog.tableExists(target_table):
        return
    # Pre-create an empty Delta table so Liquid Clustering and CDF apply before data lands
    df.limit(0).write.format("delta").saveAsTable(target_table)
    spark.sql(f"ALTER TABLE {target_table} CLUSTER BY ({', '.join(cluster_cols)})")
    if enable_cdf:
        spark.sql(f"ALTER TABLE {target_table} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")


def merge_to_delta(source_df: DataFrame, target_table: str, key_col: str, cluster_cols: tuple[str, ...]) -> None:
    # Allow Bronze schema evolution to flow cleanly into Silver during MERGE
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
    ensure_delta_table(source_df, target_table, cluster_cols, enable_cdf=True)
    staging_view = f"_stg_{target_table.replace('.', '_')}"
    source_df.createOrReplaceTempView(staging_view)
    spark.sql(f"""
        MERGE INTO {target_table} AS t
        USING {staging_view} AS s
        ON t.{key_col} = s.{key_col}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def log_run_metrics(ops_table: str, dataset: str, raw_cnt: int, dedup_cnt: int, valid_cnt: int, rej_cnt: int) -> None:
    pass_rate = round((valid_cnt * 100.0 / dedup_cnt), 2) if dedup_cnt else 100.0
    metrics_df = spark.createDataFrame(
        [(run_id, dataset, raw_cnt, dedup_cnt, valid_cnt, rej_cnt, pass_rate)],
        "run_id STRING, dataset STRING, raw_count LONG, dedup_count LONG, "
        "valid_count LONG, rejected_count LONG, pass_rate_pct DOUBLE",
    ).withColumn("recorded_at", F.current_timestamp())
    ensure_delta_table(metrics_df, ops_table, ("dataset", "recorded_at"))
    metrics_df.write.format("delta").mode("append").saveAsTable(ops_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Declarative Silver Quality Contracts & Incremental Execution

# COMMAND ----------

# SQL fail predicates used by Silver quarantine; each rule key becomes the audit label in failed_rules
SILVER_SPECS = {
    "traffic": {
        "pk": "traffic_id",
        "date_col": "record_date",
        "trim_cols": ("location_name",),
        "cluster_cols": ("location_id", "record_date"),
        "rules": {
            "corrupt_rescued_data": "_rescued_data IS NOT NULL",
            "missing_pk": "traffic_id IS NULL",
            "missing_location": "location_id IS NULL OR location_name IS NULL",
            "invalid_record_date": "record_date IS NULL",
            "invalid_hour": "hour IS NULL OR hour < 0 OR hour > 23",
            "invalid_vehicle_count": "vehicle_count IS NULL OR vehicle_count < 0",
            "invalid_speed": "avg_speed_kmph IS NULL OR avg_speed_kmph < 0",
        },
    },
    "accident": {
        "pk": "accident_id",
        "date_col": "accident_date",
        "trim_cols": ("location_name", "severity"),
        "cluster_cols": ("location_id", "accident_date"),
        "rules": {
            "corrupt_rescued_data": "_rescued_data IS NOT NULL",
            "missing_pk": "accident_id IS NULL",
            "missing_location": "location_id IS NULL OR location_name IS NULL",
            "invalid_accident_date": "accident_date IS NULL",
            "invalid_hour": "hour IS NULL OR hour < 0 OR hour > 23",
            "invalid_severity": "severity IS NULL OR severity NOT IN ('Low', 'Medium', 'High')",
            "invalid_casualties": "casualties IS NULL OR casualties < 0",
        },
    },
    "weather": {
        "pk": "weather_id",
        "date_col": "weather_date",
        "trim_cols": ("location_name",),
        "cluster_cols": ("location_id", "weather_date"),
        "rules": {
            "corrupt_rescued_data": "_rescued_data IS NOT NULL",
            "missing_pk": "weather_id IS NULL",
            "missing_location": "location_id IS NULL OR location_name IS NULL",
            "invalid_weather_date": "weather_date IS NULL",
            "invalid_temperature": "temperature_c IS NULL OR temperature_c < -50 OR temperature_c > 60",
            "invalid_rainfall": "rainfall_mm IS NULL OR rainfall_mm < 0",
        },
    },
}

# COMMAND ----------

ops_table = f"{catalog}.ops.pipeline_run_metrics"

for name, spec in SILVER_SPECS.items():
    bronze_table = f"{catalog}.bronze.bronze_{name}"
    silver_table = f"{catalog}.silver.silver_{name}"
    rejected_table = f"{catalog}.silver.rejected_{name}"

    bronze_df = spark.table(bronze_table)

    # Incremental filter: process only Bronze batches newer than Silver's high-water mark
    if spark.catalog.tableExists(silver_table):
        last_ts = spark.table(silver_table).agg(F.max("_ingested_at")).collect()[0][0]
        if last_ts is not None:
            bronze_df = bronze_df.filter(F.col("_ingested_at") > F.lit(last_ts))

    raw_count = bronze_df.count()
    if raw_count == 0:
        log_run_metrics(ops_table, name, 0, 0, 0, 0)
        print(f"[silver] {name}: no new rows to process")
        continue

    standardized = parse_mixed_date(bronze_df, spec["date_col"])
    for txt_col in spec["trim_cols"]:
        # Collapse whitespace-only strings to NULL so DQ checks catch blank values
        standardized = standardized.withColumn(txt_col, F.expr(f"nullif(trim({txt_col}), '')"))

    deduped = dedup_latest(standardized, spec["pk"])
    dedup_count = deduped.count()

    valid_df, rejected_df = split_by_rules(deduped, spec["rules"])
    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    # Initialize both Silver and Quarantine tables even on 0-reject runs so SQL queries never break
    ensure_delta_table(rejected_df, rejected_table, spec["cluster_cols"])
    if rejected_count > 0:
        rejected_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(rejected_table)

    ensure_delta_table(valid_df, silver_table, spec["cluster_cols"], enable_cdf=True)
    if valid_count > 0:
        # Upsert clean rows by primary key so batch re-runs remain idempotent
        merge_to_delta(valid_df, silver_table, spec["pk"], spec["cluster_cols"])

    log_run_metrics(ops_table, name, raw_count, dedup_count, valid_count, rejected_count)
    print(f"[silver] {name}: raw={raw_count}, dedup={dedup_count}, valid={valid_count}, quarantined={rejected_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Post-Load Silver, Quarantine & Observability Audits

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {catalog}.silver"))
print("Clean Silver Row Counts ->",
      "Traffic:", spark.table(f"{catalog}.silver.silver_traffic").count(),
      "| Accidents:", spark.table(f"{catalog}.silver.silver_accident").count(),
      "| Weather:", spark.table(f"{catalog}.silver.silver_weather").count())

# COMMAND ----------

display(spark.table(f"{catalog}.silver.silver_traffic").limit(50))

# COMMAND ----------

display(spark.table(f"{catalog}.silver.rejected_traffic"))

# COMMAND ----------

display(spark.table(f"{catalog}.silver.silver_accident").limit(50))

# COMMAND ----------

display(spark.table(f"{catalog}.silver.rejected_accident"))

# COMMAND ----------

display(spark.table(f"{catalog}.silver.silver_weather").limit(50))

# COMMAND ----------

display(spark.table(f"{catalog}.silver.rejected_weather"))

# COMMAND ----------

display(spark.table(ops_table).orderBy(F.col("recorded_at").desc()))
