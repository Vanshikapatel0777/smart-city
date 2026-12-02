# Smart City Traffic Lakehouse

Production-structured Databricks Medallion pipeline analyzing urban traffic, accidents, and weather telemetry.

## Architecture
- **Unity Catalog Governance (`sql/00_unity_catalog_setup.sql`)**: Isolated `bronze`, `silver`, `gold`, and `ops` schemas with managed Volumes and schema tags.
- **Incremental Bronze (`notebooks/01_bronze_ingestion.py`)**: Auto Loader (`cloudFiles`) ingestion with explicit schema hints, schema evolution, `_rescued_data`, and `_metadata.file_path` lineage.
- **Idempotent Silver (`notebooks/02_silver_transformation.py`)**: High-watermark incremental reads, deterministic `Window` deduplication, data-driven quarantine (`silver.rejected_*` with `failed_rules`), Delta `MERGE INTO` upserts with Change Data Feed, and run metrics in `ops.pipeline_run_metrics`.
- **Grain-Accurate Gold (`notebooks/03_gold_aggregation.py`)**: Five Liquid-Clustered analytical marts separating hourly traffic from daily rainfall grain and joining strictly on `location_id`.
- **Databricks SQL Analytics (`notebooks/04_sql_analytics.sql`)**: Parameterized SQL (`IDENTIFIER(:catalog)`) featuring `QUALIFY`, `LATERAL VIEW EXPLODE`, Pearson correlation, and `DENSE_RANK`.
- **Declarative Alternative (`pipelines/smart_city_sdp.py`)**: Lakeflow Spark Declarative Pipeline (`pyspark.pipelines`) counterpart using `@dp.table` and `@dp.expect_all_or_drop`.
- **Databricks Asset Bundle (`databricks.yml`)**: Multi-target (`dev` / `prod`) serverless workflow orchestration.
- **Executive Dashboards (`dashboards/` & `dashboard/`)**: Native Databricks AI/BI Lakeview bundle asset (`smart_city_executive.lvdash.json`) plus a standalone interactive HTML command center (`dashboard/smart_city_dashboard.html`).

## Repository Layout
```text
smart_city_lakehouse/
├── databricks.yml
├── resources/
│   ├── smart_city_job.yml
│   ├── smart_city_pipeline.yml
│   └── smart_city_dashboard.yml
├── dashboards/
│   └── smart_city_executive.lvdash.json
├── dashboard/
│   └── smart_city_dashboard.html
├── src/smart_city/
│   ├── config.py
│   ├── schemas.py
│   └── quality.py
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformation.py
│   ├── 03_gold_aggregation.py
│   └── 04_sql_analytics.sql
├── pipelines/
│   └── smart_city_sdp.py
├── sql/
│   ├── 00_unity_catalog_setup.sql
│   └── 01_delta_maintenance.sql
└── docs/
    └── code_customization_and_learning_guide.html
```

## Quickstart (Databricks CLI)
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run smart_city_etl_job -t dev
```
