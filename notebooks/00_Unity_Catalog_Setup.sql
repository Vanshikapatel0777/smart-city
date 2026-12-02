-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 — Unity Catalog Governance & Sample Volume Bootstrap
-- MAGIC Configures Medallion schemas (`bronze`, `silver`, `gold`, `ops`, `gold_sdp`), managed Unity Catalog Volumes, RBAC permissions, governance tags, and an optional self-contained CSV seeder so the pipeline runs end-to-end on any Databricks workspace (including Free Edition).

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'workspace';
CREATE WIDGET DROPDOWN seed_sample_data DEFAULT 'auto' CHOICES ('auto', 'force', 'skip');

-- COMMAND ----------

-- Isolate Medallion layers and pipeline telemetry under separate Unity Catalog schemas
USE CATALOG IDENTIFIER(:catalog);

CREATE SCHEMA IF NOT EXISTS bronze COMMENT 'Raw Auto Loader landings with rescued data and audit columns';
CREATE SCHEMA IF NOT EXISTS silver COMMENT 'Deduplicated, schema-enforced tables and quarantine rejects';
CREATE SCHEMA IF NOT EXISTS gold COMMENT 'Business-grain aggregations ready for BI and SQL analytics';
CREATE SCHEMA IF NOT EXISTS ops COMMENT 'Pipeline observability metrics and Auto Loader checkpoints';
CREATE SCHEMA IF NOT EXISTS gold_sdp COMMENT 'Target schema for optional Lakeflow declarative pipeline';

-- COMMAND ----------

-- Managed UC Volumes keep raw CSV drops and Auto Loader checkpoints inside governance boundaries
CREATE VOLUME IF NOT EXISTS default.raw_files;
CREATE VOLUME IF NOT EXISTS bronze.raw_files;
CREATE VOLUME IF NOT EXISTS ops.checkpoints;

-- COMMAND ----------

-- Least-privilege governance baseline (replace group names with your workspace groups before running)
-- GRANT USE CATALOG ON CATALOG workspace TO `data_engineers`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `bi_analysts`;
-- GRANT ALL PRIVILEGES ON SCHEMA bronze TO `data_engineers`;
-- GRANT ALL PRIVILEGES ON SCHEMA silver TO `data_engineers`;
-- GRANT ALL PRIVILEGES ON SCHEMA gold TO `data_engineers`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA ops TO `data_engineers`;

-- Optional Unity Catalog tags for discovery and cost/lineage tracking
ALTER SCHEMA gold SET TAGS ('domain' = 'smart_city', 'tier' = 'curated');
ALTER SCHEMA silver SET TAGS ('domain' = 'smart_city', 'tier' = 'validated');
ALTER SCHEMA bronze SET TAGS ('domain' = 'smart_city', 'tier' = 'raw');

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Optional self-contained sample CSV seeder for empty Databricks Volumes (preserves real uploaded CSVs under 'auto')
-- MAGIC import csv
-- MAGIC from datetime import date, timedelta
-- MAGIC from pathlib import Path
-- MAGIC
-- MAGIC catalog = dbutils.widgets.get("catalog").strip()
-- MAGIC seed_mode = dbutils.widgets.get("seed_sample_data").strip().lower()
-- MAGIC raw_dir = Path(f"/Volumes/{catalog}/default/raw_files")
-- MAGIC existing_csvs = [p.name for p in raw_dir.glob("*.csv")] if raw_dir.exists() else []
-- MAGIC
-- MAGIC if seed_mode == "skip" or (seed_mode == "auto" and len(existing_csvs) >= 3):
-- MAGIC     print(f"[setup] Skipping seed (mode={seed_mode}); found CSVs: {existing_csvs}")
-- MAGIC else:
-- MAGIC     locations = [
-- MAGIC         ("LOC-01", "Downtown Ring Rd", 420, 26.5, 2),
-- MAGIC         ("LOC-02", "Harbor Bridge", 365, 34.0, 1),
-- MAGIC         ("LOC-03", "Tech Park Expressway", 390, 41.5, 0),
-- MAGIC         ("LOC-04", "Central Station Junction", 340, 24.0, 3),
-- MAGIC         ("LOC-05", "Airport Arterial", 310, 46.0, 1),
-- MAGIC         ("LOC-06", "Riverside Bypass", 230, 39.0, 0),
-- MAGIC     ]
-- MAGIC     start_dt = date(2026, 11, 19)
-- MAGIC     rain_schedule = [0.0, 0.0, 2.4, 14.8, 3.6, 0.0, 18.2]
-- MAGIC     hour_curve = [0.38, 0.30, 0.25, 0.24, 0.28, 0.42, 0.68, 0.92, 1.35, 1.28, 1.05, 1.00,
-- MAGIC                   1.04, 1.02, 1.08, 1.15, 1.28, 1.45, 1.40, 1.12, 0.88, 0.72, 0.56, 0.44]
-- MAGIC
-- MAGIC     traffic_rows, accident_rows, weather_rows = [], [], []
-- MAGIC     t_id, a_id, w_id = 1001, 5001, 8001
-- MAGIC
-- MAGIC     for day_idx, day_rain in enumerate(rain_schedule):
-- MAGIC         cur_dt = start_dt + timedelta(days=day_idx)
-- MAGIC         iso_dt = cur_dt.strftime("%Y-%m-%d")
-- MAGIC         slash_dt = cur_dt.strftime("%d/%m/%Y")
-- MAGIC         rain_speed_factor = 1.0 if day_rain == 0 else (0.91 if day_rain <= 5 else 0.78)
-- MAGIC
-- MAGIC         for loc_idx, (loc_id, loc_name, base_veh, base_spd, base_risk) in enumerate(locations):
-- MAGIC             # Weather observation (daily station reading with realistic variation)
-- MAGIC             temp_c = round(17.5 + (loc_idx * 0.4) + (day_idx % 3) * 0.9 - (2.1 if day_rain > 5 else 0.0), 1)
-- MAGIC             loc_rain = round(day_rain * (0.85 + 0.07 * loc_idx), 1) if day_rain > 0 else 0.0
-- MAGIC             w_date_str = slash_dt if (day_idx == 2 and loc_idx % 2 == 0) else iso_dt
-- MAGIC             weather_rows.append([f"W-{w_id}", loc_id, loc_name, w_date_str, temp_c, loc_rain])
-- MAGIC             w_id += 1
-- MAGIC
-- MAGIC             for hr in range(24):
-- MAGIC                 rush_slowdown = 0.68 if hr in (8, 9, 17, 18, 19) else (0.88 if 7 <= hr <= 20 else 1.08)
-- MAGIC                 veh = int(round(base_veh * hour_curve[hr] * (0.94 if day_rain > 5 else 1.0) + ((loc_idx * 7 + hr * 3) % 19)))
-- MAGIC                 spd = round(base_spd * rush_slowdown * rain_speed_factor + ((hr % 5) - 2) * 0.6, 2)
-- MAGIC                 t_date_str = slash_dt if (day_idx == 0 and hr == 4) or (day_idx == 4 and hr == 14) else iso_dt
-- MAGIC                 traffic_rows.append([f"T-{t_id}", loc_id, loc_name, t_date_str, hr, veh, spd])
-- MAGIC                 t_id += 1
-- MAGIC
-- MAGIC             # Accidents correlate with heavy corridors, rush hours, and rain
-- MAGIC             n_acc = 1 + (1 if day_rain > 5 else 0) + (1 if base_risk >= 2 else 0)
-- MAGIC             for k in range(n_acc):
-- MAGIC                 hr = (8 + k * 9 + loc_idx * 2) % 24
-- MAGIC                 sev = "High" if (day_rain > 10 and k == 0) or (base_risk == 3 and k == 1) else ("Medium" if (k + day_idx) % 2 == 0 else "Low")
-- MAGIC                 cas = 2 if sev == "High" else (1 if sev == "Medium" else 0)
-- MAGIC                 a_date_str = slash_dt if (day_idx == 1 and k == 0) else iso_dt
-- MAGIC                 accident_rows.append([f"A-{a_id}", loc_id, loc_name, a_date_str, hr, sev, cas])
-- MAGIC                 a_id += 1
-- MAGIC
-- MAGIC     # Inject intentional duplicates & Silver DQ quarantine edge cases for observability validation
-- MAGIC     traffic_rows.append(["T-1001", "LOC-01", "Downtown Ring Rd", "2026-11-19", 0, 310, 30.80])  # Duplicate PK
-- MAGIC     traffic_rows.append(["T-9901", "LOC-01", "Downtown Ring Rd", "2026-11-31", 18, 410, 29.40])  # Invalid calendar date
-- MAGIC     traffic_rows.append(["T-9902", "LOC-02", "Harbor Bridge", "2026-11-22", 12, -42, 38.50])  # Negative vehicle count
-- MAGIC     traffic_rows.append(["T-9903", "LOC-03", "   ", "2026-11-23", 27, 290, -5.0])  # Blank location, hour=27, negative speed
-- MAGIC     traffic_rows.append([None, "LOC-04", "Central Station Junction", "2026-11-24", 9, 500, 22.1])  # Missing PK
-- MAGIC
-- MAGIC     accident_rows.append(["A-5001", "LOC-01", "Downtown Ring Rd", "2026-11-19", 8, "Low", 0])  # Duplicate PK
-- MAGIC     accident_rows.append(["A-9901", "LOC-02", "Harbor Bridge", "2026-11-21", 15, "Severe", 1])  # Invalid severity enum
-- MAGIC     accident_rows.append(["A-9902", "LOC-04", "Central Station Junction", "2026-11-22", 19, "High", -2])  # Negative casualties
-- MAGIC     accident_rows.append([None, "LOC-05", "Airport Arterial", "2026-11-23", 10, "Medium", 1])  # Missing PK
-- MAGIC
-- MAGIC     weather_rows.append(["W-8001", "LOC-01", "Downtown Ring Rd", "2026-11-19", 17.5, 0.0])  # Duplicate PK
-- MAGIC     weather_rows.append(["W-9901", "LOC-03", "Tech Park Expressway", "2026-11-22", 99.9, 0.0])  # Extreme out-of-range temp
-- MAGIC     weather_rows.append(["W-9902", "LOC-06", "", "2026-11-24", 20.1, -3.5])  # Blank location + negative rainfall
-- MAGIC
-- MAGIC     def write_csv(filename, header, rows):
-- MAGIC         out_path = raw_dir / filename
-- MAGIC         with out_path.open("w", newline="", encoding="utf-8") as fh:
-- MAGIC             writer = csv.writer(fh)
-- MAGIC             writer.writerow(header)
-- MAGIC             writer.writerows(rows)
-- MAGIC         print(f"[setup] Seeded {out_path} ({len(rows)} rows)")
-- MAGIC
-- MAGIC     write_csv("traffic_data.csv", ["traffic_id", "location_id", "location_name", "record_date", "hour", "vehicle_count", "avg_speed_kmph"], traffic_rows)
-- MAGIC     write_csv("accident_data.csv", ["accident_id", "location_id", "location_name", "accident_date", "hour", "severity", "casualties"], accident_rows)
-- MAGIC     write_csv("weather_data.csv", ["weather_id", "location_id", "location_name", "weather_date", "temperature_c", "rainfall_mm"], weather_rows)

-- COMMAND ----------

-- MAGIC %sql
-- MAGIC SHOW SCHEMAS IN IDENTIFIER(:catalog);
