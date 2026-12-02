# Smart City Traffic Lakehouse (Databricks Platform Edition)

Complete end-to-end **Databricks Medallion Lakehouse** solution written natively for **Databricks Notebooks**, **Unity Catalog**, **Lakeflow / Delta Live Tables**, and **Databricks AI/BI Dashboards (Lakeview)**.

---

## Databricks Notebooks & Execution Order

| Order | Notebook | Databricks Capabilities |
| :--- | :--- | :--- |
| `00` | [notebooks/00_Unity_Catalog_Setup.sql](notebooks/00_Unity_Catalog_Setup.sql) | Creates Unity Catalog schemas (`bronze`, `silver`, `gold`, `ops`, `gold_sdp`), managed Volumes, RBAC `GRANT` template, schema tags, and optional self-contained sample CSV seeder (`seed_sample_data = auto/force/skip`). |
| `01` | [notebooks/01_Smart_City_Bronze_Ingestion.py](notebooks/01_Smart_City_Bronze_Ingestion.py) | Streaming Auto Loader (`cloudFiles`) ingestion with `schemaHints`, `addNewColumns`, `_rescued_data`, `_metadata.file_path`, `.trigger(availableNow=True)`, Liquid Clustering (`CLUSTER BY`), plus full per-domain schema/row previews. |
| `02` | [notebooks/02_Smart_City_Silver_Transformation.py](notebooks/02_Smart_City_Silver_Transformation.py) | Full Bronze profiling (total/distinct/duplicates, per-column NULL audits, numeric `.describe()`, distinct severity check), mixed-date parsing (`F.try_to_timestamp`), deterministic `Window` dedup, multi-rule quarantine (`silver.rejected_*`), CDF + `autoMerge` `MERGE INTO`, and `ops.pipeline_run_metrics`. |
| `03` | [notebooks/03_Smart_City_Gold_Aggregation.py](notebooks/03_Smart_City_Gold_Aggregation.py) | Builds 5 Liquid-Clustered Gold marts (`gold_traffic_hourly`, `gold_accident_summary`, `gold_weather_daily`, grain-matched `gold_traffic_daily_weather`, `gold_location_summary`) and runs an 8-part Gold quality & grain-uniqueness SQL audit. |
| `04` | [notebooks/04_Smart_City_SQL_Analysis.sql](notebooks/04_Smart_City_SQL_Analysis.sql) | Parameterized Databricks SQL suite (`IDENTIFIER(:catalog)`): executive KPIs, congestion rankings, accident severity mix, 24h profile, `QUALIFY` rush hour, rainfall `CORR`, normalized `DENSE_RANK`, DQ pass rates, `LATERAL VIEW EXPLODE(failed_rules)`, `OPTIMIZE`, `VACUUM RETAIN 168 HOURS`, and `DESCRIBE HISTORY`. |
| `05` | [notebooks/05_Smart_City_Lakeflow_Pipeline.py](notebooks/05_Smart_City_Lakeflow_Pipeline.py) | Optional Lakeflow Spark Declarative Pipeline (`pyspark.pipelines`) counterpart using `@dp.table`, `@dp.expect_all_or_drop`, and `@dp.materialized_view`. |
| `06` | [notebooks/06_Smart_City_Databricks_Visuals.py](notebooks/06_Smart_City_Databricks_Visuals.py) | Native Databricks notebook charting suite rendering 6 luxury bright-palette Matplotlib figures (Executive KPI strip, 24h congestion + speed dual curve, daily corridor trends, severity donut, exposure risk ranking, weather correlation, DQ & quarantine bars). |

---

## Databricks AI/BI Dashboard (Lakeview)
- **[dashboards/smart_city_executive.lvdash.json](dashboards/smart_city_executive.lvdash.json)** — Ready-to-import 3-page Databricks AI/BI Dashboard styled with a **bright luxury alabaster & jewel theme**:
  - **Page 1 — Mobility & Congestion**: Interactive Corridor & Rainfall Tier multi-select filters, KPI counters, 24h Congestion bar chart, 24h Speed line chart, Daily Corridor Trend multi-line chart, and Corridor Volume leaderboard.
  - **Page 2 — Safety & Weather Impact**: Casualties/High-Severity/Rainfall KPIs, Normalized Risk Exposure bars, Accident Severity Mix pie/donut, Rainfall Tier speed bars, Rainfall vs. Speed scatter plot, and full `gold_location_summary` scorecard table.
  - **Page 3 — Data Quality & Quarantine**: Pass rate & valid/rejected counters, Batch Pass Rate bars, stacked Quarantine Rule Violations (`failed_rules`), Quarantine Share pie chart, and `ops.pipeline_run_metrics` table.

---

## Run Directly on Databricks Workspace
1. Open your Databricks Workspace → **Workspace → Git Folders → Add Git folder** and link `https://github.com/Vanshikapatel0777/smart-city` (or import `notebooks/` directly via **Workspace → Import**).
2. Run **Notebooks `00` → `01` → `02` → `03` → `04` → `06`** in sequence on Serverless compute (or wire `00`–`04` as tasks in **Workflows → Jobs**). If `/Volumes/workspace/default/raw_files` has no CSVs yet, Notebook `00` (`seed_sample_data = auto`) automatically seeds clean + malformed sample data for testing.
3. Import **[dashboards/smart_city_executive.lvdash.json](dashboards/smart_city_executive.lvdash.json)** under **Dashboards → Import dashboard from file**, select catalog `workspace` (or your chosen catalog), and click **Publish**.

---

## Optional Offline Reference Guides
- **[dashboard/smart_city_dashboard.html](dashboard/smart_city_dashboard.html)** — Self-contained light-mode browser preview matching the Databricks Lakeview schema.
- **[docs/code_customization_and_learning_guide.html](docs/code_customization_and_learning_guide.html)** — Keyword rename safety inventory and comment-by-comment Databricks learning guide.
