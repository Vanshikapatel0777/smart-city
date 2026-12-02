from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def parse_mixed_date(df: DataFrame, col_name: str) -> DataFrame:
    # Upstream exports mix ISO and slash dates, so parse both before casting to DATE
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
    # Evaluate every rule per row so quarantine records show all failing checks, not just the first
    checks = [F.when(F.expr(expr), F.lit(name)) for name, expr in active_rules.items()]
    flagged = df.withColumn(
        "failed_rules",
        F.filter(F.array(*checks), lambda rule: rule.isNotNull()),
    )

    valid_drop_cols = [c for c in ("failed_rules", "_rescued_data") if c in flagged.columns]
    valid_df = flagged.filter(F.size("failed_rules") == 0).drop(*valid_drop_cols)
    rejected_df = flagged.filter(F.size("failed_rules") > 0).withColumn(
        "_quarantined_at", F.current_timestamp()
    )
    return valid_df, rejected_df


def ensure_delta_table(
    spark: SparkSession,
    df: DataFrame,
    target_table: str,
    cluster_cols: tuple[str, ...],
    enable_cdf: bool = False,
) -> None:
    if spark.catalog.tableExists(target_table):
        return
    # Create an empty Delta shell first so Liquid Clustering and CDF apply before data lands
    df.limit(0).write.format("delta").saveAsTable(target_table)
    spark.sql(f"ALTER TABLE {target_table} CLUSTER BY ({', '.join(cluster_cols)})")
    if enable_cdf:
        spark.sql(
            f"ALTER TABLE {target_table} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )


def merge_to_delta(
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str,
    key_col: str,
    cluster_cols: tuple[str, ...],
) -> None:
    # Allow Bronze schema evolution to flow smoothly into Silver during MERGE
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
    ensure_delta_table(spark, source_df, target_table, cluster_cols, enable_cdf=True)

    staging_view = f"_stg_{target_table.replace('.', '_')}"
    source_df.createOrReplaceTempView(staging_view)
    spark.sql(
        f"""
        MERGE INTO {target_table} AS t
        USING {staging_view} AS s
        ON t.{key_col} = s.{key_col}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def log_run_metrics(
    spark: SparkSession,
    ops_table: str,
    run_id: str,
    dataset: str,
    raw_count: int,
    dedup_count: int,
    valid_count: int,
    rejected_count: int,
) -> None:
    pass_rate = round((valid_count * 100.0 / dedup_count), 2) if dedup_count else 100.0
    metrics_df = spark.createDataFrame(
        [(run_id, dataset, raw_count, dedup_count, valid_count, rejected_count, pass_rate)],
        "run_id STRING, dataset STRING, raw_count LONG, dedup_count LONG, "
        "valid_count LONG, rejected_count LONG, pass_rate_pct DOUBLE",
    ).withColumn("recorded_at", F.current_timestamp())

    ensure_delta_table(spark, metrics_df, ops_table, ("dataset", "recorded_at"))
    metrics_df.write.format("delta").mode("append").saveAsTable(ops_table)
