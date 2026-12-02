# Smart City Traffic Lakehouse (Databricks Native)

End-to-end **Databricks Medallion Lakehouse** pipeline written as **standalone Databricks Notebooks** (import or paste directly into your Databricks Workspace UI or connect via Databricks Git Folders — zero external local setup required).

## Databricks Architecture
- **Unity Catalog Governance (`notebooks/00_Unity_Catalog_Setup.sql`)**: Isolated `bronze`, `silver`, `gold`, and `ops` schemas, managed UC Volumes, schema tags, and RBAC `GRANT` template.
- **Incremental Auto Loader Bronze (`notebooks/01_Smart_City_Bronze_Ingestion.py`)**: Streaming `cloudFiles` CSV ingestion with explicit `schemaHints`, schema evolution (`addNewColumns`), `_rescued_data`, `_metadata.file_path`, `.trigger(availableNow=True)`, and Liquid Clustering (`CLUSTER BY`).
- **Idempotent Silver & Quarantine (`notebooks/02_Smart_City_Silver_Transformation.py`)**: High-watermark incremental processing, mixed ISO/slash date parsing (`try_to_timestamp`), deterministic `Window` deduplication, multi-rule quarantine logging (`silver.rejected_*` with `failed_rules`), Delta `MERGE INTO` upserts with Change Data Feed, and run metrics in `ops.pipeline_run_metrics`.
- **Grain-Accurate Gold Marts (`notebooks/03_Smart_City_Gold_Aggregation.py`)**: Five Liquid-Clustered marts resolving the hourly-vs-daily rainfall grain bug (`gold_traffic_daily_weather`), joining strictly on `location_id`, and normalizing risk via `try_divide`.
- **Databricks SQL Analytics & Delta Maintenance (`notebooks/04_Smart_City_SQL_Analysis.sql`)**: Injection-safe `USE CATALOG IDENTIFIER(:catalog)`, `QUALIFY`, `LATERAL VIEW EXPLODE`, Pearson `CORR`, `DENSE_RANK`, `OPTIMIZE`, `VACUUM RETAIN 168 HOURS`, and `DESCRIBE HISTORY`.
- **Optional Declarative Pipeline (`notebooks/05_Smart_City_Lakeflow_Pipeline.py`)**: Lakeflow Spark Declarative Pipeline (`pyspark.pipelines`) counterpart using `@dp.table`, `@dp.expect_all_or_drop`, and `@dp.materialized_view`.
- **Dashboards & Learning Guide**: Native Databricks AI/BI Dashboard definition (`dashboards/smart_city_executive.lvdash.json`), interactive light-mode demo dashboard (`dashboard/smart_city_dashboard.html`), and code customization guide (`docs/code_customization_and_learning_guide.html`).

## Run Directly on Databricks
1. Upload `traffic_data.csv`, `accident_data.csv`, and `weather_data.csv` to your Unity Catalog Volume (`/Volumes/workspace/default/raw_files/`).
2. Import the `notebooks/` folder into Databricks (**Workspace → Import** or **Git Folders**).
3. Run notebooks in order: `00` → `01` → `02` → `03` → `04` (or orchestrate them as Tasks in a **Databricks Workflow Job**).
4. Optional: attach `05_Smart_City_Lakeflow_Pipeline.py` inside **Workflows → Pipelines** to run the declarative Lakeflow version.
