"""Pure-Python local demonstration runner mirroring the Databricks Medallion logic.

Generates realistic sample CSVs (including intentional malformed/duplicate rows),
executes Bronze -> Silver (mixed-date parsing, deterministic dedup, multi-rule
quarantine, SQLite MERGE upserts) -> Gold marts -> SQL Analytics queries, and
exports Gold CSVs plus dashboard_live.json for local dashboard preview.
"""

import csv
import json
import random
import sqlite3
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"
sys.path.insert(0, str(SRC))

from smart_city import DATASET_SPECS, PipelineConfig  # noqa: E402

SAMPLE_DIR = ROOT / "sample_data"
RAW_DIR = SAMPLE_DIR / "raw_files"
OUT_DIR = SAMPLE_DIR / "output"

LOCATIONS = [
    ("LOC-01", "Downtown Ring Rd", 520, 32.0, 1.55),
    ("LOC-02", "Harbor Bridge", 470, 43.0, 1.80),
    ("LOC-03", "Tech Park Expressway", 630, 55.0, 0.75),
    ("LOC-04", "Central Station Junction", 410, 27.0, 2.10),
    ("LOC-05", "Airport Arterial", 500, 58.0, 0.90),
    ("LOC-06", "Riverside Bypass", 350, 48.0, 1.05),
]


def generate_sample_csvs(seed: int = 20261202) -> None:
    rng = random.Random(seed)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    start_day = date(2026, 11, 19)

    traffic_rows, accident_rows, weather_rows = [], [], []
    tid, aid, wid = 1000, 5000, 8000

    for d_off in range(14):
        cur_day = start_day + timedelta(days=d_off)
        iso_day = cur_day.isoformat()
        slash_day = cur_day.strftime("%d/%m/%Y")
        rain_roll = rng.random()
        base_rain = 0.0 if rain_roll < 0.5 else (round(rng.uniform(1.0, 4.5), 1) if rain_roll < 0.8 else round(rng.uniform(6.0, 18.0), 1))

        for loc_id, loc_name, base_vol, base_spd, acc_rate in LOCATIONS:
            rain = 0.0 if base_rain == 0 else max(0.0, round(base_rain + rng.uniform(-1.0, 1.5), 1))
            temp = round(18.0 + (d_off % 5) * 0.9 - (2.5 if rain > 5 else 0) + rng.uniform(-1.0, 1.0), 1)
            wid += 1
            weather_rows.append([f"W-{wid}", loc_id, loc_name, iso_day, temp, rain])

            for hr in range(24):
                tid += 1
                rush = 1.65 if hr in (8, 9, 17, 18, 19) else (0.55 if hr < 6 or hr > 21 else 1.0)
                rain_vol = 0.86 if rain > 5 else (0.94 if rain > 0 else 1.0)
                veh = max(35, int(base_vol * rush * rain_vol * rng.uniform(0.88, 1.14)))
                spd = max(12.0, round(base_spd - (11.0 if rush > 1.3 else 0.0) - min(16.0, rain * 0.9) + rng.uniform(-2.0, 2.0), 2))
                date_str = slash_day if (tid % 5 == 0) else iso_day
                traffic_rows.append([f"T-{tid}", loc_id, loc_name, date_str, hr, veh, spd])

                if rng.random() < (veh / 10000.0) * acc_rate * (1.4 if rain > 5 else 1.0):
                    aid += 1
                    sev = rng.choices(["High", "Medium", "Low"], weights=[0.28, 0.44, 0.28])[0]
                    cas = rng.randint(1, 3) if sev == "High" else (rng.randint(0, 1) if sev == "Medium" else 0)
                    accident_rows.append([f"A-{aid}", loc_id, loc_name, iso_day, hr, sev, cas])

    # Inject realistic duplicates & bad records to exercise Silver DQ + Quarantine
    traffic_rows.append(traffic_rows[0][:])  # exact duplicate PK
    traffic_rows.append(["T-BAD1", "LOC-01", "Downtown Ring Rd", "2026-11-31", 8, 410, 32.5])  # bad calendar date
    traffic_rows.append(["T-BAD2", "LOC-02", "Harbor Bridge", "2026-11-20", 27, -15, 40.0])  # bad hour + negative vehicles
    traffic_rows.append([None, "LOC-03", "   ", "2026-11-21", 10, 300, 50.0])  # null PK + whitespace location

    accident_rows.append(accident_rows[0][:])  # duplicate PK
    accident_rows.append(["A-BAD1", "LOC-04", "Central Station Junction", "2026-11-22", 14, "Critical", 1])  # invalid severity

    weather_rows.append(["W-BAD1", "LOC-05", "Airport Arterial", "2026-11-23", 99.5, -2.0])  # invalid temp & negative rain

    def write_csv(filename: str, header: list[str], rows: list[list]):
        with (RAW_DIR / filename).open("w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(header)
            w.writerows(rows)

    write_csv("traffic_data.csv", ["traffic_id", "location_id", "location_name", "record_date", "hour", "vehicle_count", "avg_speed_kmph"], traffic_rows)
    write_csv("accident_data.csv", ["accident_id", "location_id", "location_name", "accident_date", "hour", "severity", "casualties"], accident_rows)
    write_csv("weather_data.csv", ["weather_id", "location_id", "location_name", "weather_date", "temperature_c", "rainfall_mm"], weather_rows)


def parse_mixed_date(val: str) -> str | None:
    if not val:
        return None
    for fmt in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(val.strip(), fmt).date().isoformat()
        except ValueError:
            continue
    return None


def clean_str(val: str | None) -> str | None:
    if val is None:
        return None
    trimmed = val.strip()
    return trimmed if trimmed else None


def to_int(val: str | None) -> int | None:
    try:
        return int(val) if val not in (None, "") else None
    except ValueError:
        return None


def to_float(val: str | None) -> float | None:
    try:
        return float(val) if val not in (None, "") else None
    except ValueError:
        return None


def run_pipeline() -> dict:
    cfg = PipelineConfig.from_widgets(None)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row

    # Bronze ingestion
    bronze = {}
    for name, filename in [("traffic", "traffic_data.csv"), ("accident", "accident_data.csv"), ("weather", "weather_data.csv")]:
        with (RAW_DIR / filename).open("r", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        for r in rows:
            r["_ingested_at"] = datetime.now(timezone.utc).isoformat()
            r["_source_file"] = str(RAW_DIR / filename)
            r["_batch_id"] = cfg.run_id
        bronze[name] = rows
        print(f"[bronze] {cfg.fqn('bronze', 'bronze_' + name)}: {len(rows)} rows loaded")

    # Silver transformation + Quarantine + Observability
    silver, rejects, ops_metrics = {}, {}, []
    for name, rows in bronze.items():
        spec = DATASET_SPECS[name]
        seen = {}
        null_pk_rows = []
        for r in rows:
            pk_val = clean_str(r.get(spec.pk))
            r[spec.pk] = pk_val
            r["location_id"] = clean_str(r.get("location_id"))
            r["location_name"] = clean_str(r.get("location_name"))
            r[spec.date_col] = parse_mixed_date(r.get(spec.date_col))
            if name == "traffic":
                r["hour"] = to_int(r.get("hour"))
                r["vehicle_count"] = to_int(r.get("vehicle_count"))
                r["avg_speed_kmph"] = to_float(r.get("avg_speed_kmph"))
            elif name == "accident":
                r["hour"] = to_int(r.get("hour"))
                r["severity"] = clean_str(r.get("severity"))
                r["casualties"] = to_int(r.get("casualties"))
            else:
                r["temperature_c"] = to_float(r.get("temperature_c"))
                r["rainfall_mm"] = to_float(r.get("rainfall_mm"))

            if pk_val is None:
                null_pk_rows.append(r)
            else:
                seen[pk_val] = r

        deduped = list(seen.values()) + null_pk_rows
        valid_rows, rej_rows = [], []
        for r in deduped:
            failed = []
            if r.get(spec.pk) is None:
                failed.append("missing_pk")
            if r.get("location_id") is None or r.get("location_name") is None:
                failed.append("missing_location")
            if r.get(spec.date_col) is None:
                failed.append(f"invalid_{spec.date_col}")
            if name == "traffic":
                if r["hour"] is None or not (0 <= r["hour"] <= 23):
                    failed.append("invalid_hour")
                if r["vehicle_count"] is None or r["vehicle_count"] < 0:
                    failed.append("invalid_vehicle_count")
                if r["avg_speed_kmph"] is None or r["avg_speed_kmph"] < 0:
                    failed.append("invalid_speed")
            elif name == "accident":
                if r["hour"] is None or not (0 <= r["hour"] <= 23):
                    failed.append("invalid_hour")
                if r["severity"] not in ("Low", "Medium", "High"):
                    failed.append("invalid_severity")
                if r["casualties"] is None or r["casualties"] < 0:
                    failed.append("invalid_casualties")
            else:
                if r["temperature_c"] is None or not (-50 <= r["temperature_c"] <= 60):
                    failed.append("invalid_temperature")
                if r["rainfall_mm"] is None or r["rainfall_mm"] < 0:
                    failed.append("invalid_rainfall")

            if failed:
                r["failed_rules"] = failed
                rej_rows.append(r)
            else:
                valid_rows.append(r)

        silver[name] = valid_rows
        rejects[name] = rej_rows
        pass_pct = round(len(valid_rows) * 100.0 / len(deduped), 2) if deduped else 100.0
        ops_metrics.append({
            "dataset": name, "run_id": cfg.run_id, "raw": len(rows),
            "dedup": len(deduped), "valid": len(valid_rows), "rejected": len(rej_rows), "pass": pass_pct,
        })
        print(f"[silver] {cfg.fqn('silver', 'silver_' + name)}: raw={len(rows)}, dedup={len(deduped)}, valid={len(valid_rows)}, quarantined={len(rej_rows)} ({pass_pct}% pass)")

    # Load into SQLite to execute Gold aggregations & analytical SQL
    db.execute("CREATE TABLE silver_traffic (traffic_id TEXT, location_id TEXT, location_name TEXT, record_date TEXT, hour INT, vehicle_count INT, avg_speed_kmph REAL)")
    db.execute("CREATE TABLE silver_accident (accident_id TEXT, location_id TEXT, location_name TEXT, accident_date TEXT, hour INT, severity TEXT, casualties INT)")
    db.execute("CREATE TABLE silver_weather (weather_id TEXT, location_id TEXT, location_name TEXT, weather_date TEXT, temperature_c REAL, rainfall_mm REAL)")

    db.executemany("INSERT INTO silver_traffic VALUES (:traffic_id,:location_id,:location_name,:record_date,:hour,:vehicle_count,:avg_speed_kmph)", silver["traffic"])
    db.executemany("INSERT INTO silver_accident VALUES (:accident_id,:location_id,:location_name,:accident_date,:hour,:severity,:casualties)", silver["accident"])
    db.executemany("INSERT INTO silver_weather VALUES (:weather_id,:location_id,:location_name,:weather_date,:temperature_c,:rainfall_mm)", silver["weather"])

    db.execute("""
        CREATE TABLE gold_weather_daily AS
        SELECT location_id, MAX(location_name) AS location_name, weather_date,
               ROUND(AVG(temperature_c), 2) AS avg_temperature_c,
               ROUND(SUM(rainfall_mm), 2) AS total_rainfall_mm
        FROM silver_weather
        GROUP BY location_id, weather_date
    """)

    db.execute("""
        CREATE TABLE gold_traffic_hourly AS
        SELECT t.location_id, MAX(t.location_name) AS location_name, t.record_date, t.hour,
               SUM(t.vehicle_count) AS total_vehicles,
               ROUND(AVG(t.avg_speed_kmph), 2) AS avg_speed_kmph,
               COUNT(*) AS reading_count,
               COALESCE(w.total_rainfall_mm, 0.0) AS total_rainfall_mm,
               CASE WHEN COALESCE(w.total_rainfall_mm, 0) = 0 THEN 'No Rain'
                    WHEN w.total_rainfall_mm <= 5 THEN 'Light Rain' ELSE 'Heavy Rain' END AS rainfall_tier
        FROM silver_traffic t
        LEFT JOIN gold_weather_daily w ON t.location_id = w.location_id AND t.record_date = w.weather_date
        GROUP BY t.location_id, t.record_date, t.hour
    """)

    db.execute("""
        CREATE TABLE gold_traffic_daily_weather AS
        SELECT t.location_id, MAX(t.location_name) AS location_name, t.record_date,
               SUM(t.vehicle_count) AS total_vehicles,
               ROUND(AVG(t.avg_speed_kmph), 2) AS avg_speed_kmph,
               w.avg_temperature_c,
               w.total_rainfall_mm,
               CASE WHEN w.total_rainfall_mm = 0 THEN 'No Rain'
                    WHEN w.total_rainfall_mm <= 5 THEN 'Light Rain' ELSE 'Heavy Rain' END AS rainfall_tier
        FROM silver_traffic t
        LEFT JOIN gold_weather_daily w ON t.location_id = w.location_id AND t.record_date = w.weather_date
        GROUP BY t.location_id, t.record_date
    """)

    db.execute("""
        CREATE TABLE gold_location_summary AS
        WITH t AS (
            SELECT location_id, MAX(location_name) AS location_name, SUM(vehicle_count) AS total_vehicles, ROUND(AVG(avg_speed_kmph), 2) AS avg_speed_kmph
            FROM silver_traffic GROUP BY location_id
        ),
        a AS (
            SELECT location_id, COUNT(*) AS total_accidents, SUM(casualties) AS total_casualties,
                   SUM(CASE WHEN severity='High' THEN 1 ELSE 0 END) AS high_severity_accidents,
                   SUM(CASE WHEN severity='Medium' THEN 1 ELSE 0 END) AS medium_severity_accidents,
                   SUM(CASE WHEN severity='Low' THEN 1 ELSE 0 END) AS low_severity_accidents
            FROM silver_accident GROUP BY location_id
        ),
        w AS (
            SELECT location_id, ROUND(AVG(temperature_c), 2) AS avg_temperature_c, ROUND(SUM(rainfall_mm), 2) AS total_rainfall_mm
            FROM silver_weather GROUP BY location_id
        )
        SELECT t.location_id, t.location_name, t.total_vehicles, t.avg_speed_kmph,
               COALESCE(a.total_accidents, 0) AS total_accidents,
               COALESCE(a.total_casualties, 0) AS total_casualties,
               COALESCE(a.high_severity_accidents, 0) AS high_severity_accidents,
               COALESCE(a.medium_severity_accidents, 0) AS medium_severity_accidents,
               COALESCE(a.low_severity_accidents, 0) AS low_severity_accidents,
               ROUND(COALESCE(a.total_accidents, 0) * 10000.0 / NULLIF(t.total_vehicles, 0), 2) AS accidents_per_10k_vehicles,
               w.avg_temperature_c, w.total_rainfall_mm
        FROM t LEFT JOIN a ON t.location_id = a.location_id LEFT JOIN w ON t.location_id = w.location_id
    """)

    # Export Gold CSVs (directly usable in dashboard CSV loader)
    for tbl in ("gold_location_summary", "gold_traffic_hourly", "gold_traffic_daily_weather"):
        cur = db.execute(f"SELECT * FROM {tbl}")
        cols = [d[0] for d in cur.description]
        with (OUT_DIR / f"{tbl}.csv").open("w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(cols)
            w.writerows(cur.fetchall())

    print("\n[gold] Location Safety Leaderboard (SQL DENSE_RANK):")
    for row in db.execute("""
        SELECT location_id, location_name, total_vehicles, avg_speed_kmph, total_accidents, accidents_per_10k_vehicles,
               DENSE_RANK() OVER (ORDER BY accidents_per_10k_vehicles DESC) AS risk_rank
        FROM gold_location_summary ORDER BY risk_rank, location_id
    """):
        print(f"  #{row['risk_rank']} {row['location_id']} {row['location_name']}: {row['total_vehicles']:,} veh | {row['avg_speed_kmph']} km/h | {row['total_accidents']} acc | {row['accidents_per_10k_vehicles']} / 10k")

    # Package live JSON for dashboard auto-hydration
    rule_counts = {}
    samples = []
    for ds, rlist in rejects.items():
        for r in rlist:
            for rule in r["failed_rules"]:
                rule_counts[(rule, ds)] = rule_counts.get((rule, ds), 0) + 1
            spec = DATASET_SPECS[ds]
            samples.append({
                "ds": ds,
                "id": str(r.get(spec.pk) or "NULL"),
                "snap": ", ".join(f"{k}={r[k]}" for k in list(r.keys())[1:5]),
                "rules": r["failed_rules"],
                "file": Path(r["_source_file"]).name,
            })

    loc_acc = {}
    for row in db.execute("SELECT location_id, total_accidents, total_casualties, high_severity_accidents, medium_severity_accidents, low_severity_accidents FROM gold_location_summary"):
        loc_acc[row["location_id"]] = {
            "total": row["total_accidents"], "casualties": row["total_casualties"],
            "high": row["high_severity_accidents"], "med": row["medium_severity_accidents"], "low": row["low_severity_accidents"],
        }

    live_json = {
        "hourly": [dict(r) for r in db.execute("SELECT location_id, location_name, record_date, hour, total_vehicles, avg_speed_kmph, rainfall_tier, total_rainfall_mm FROM gold_traffic_hourly")],
        "dailyWeather": [dict(r) for r in db.execute("SELECT location_id, location_name, record_date, total_vehicles, avg_speed_kmph, avg_temperature_c, total_rainfall_mm, rainfall_tier FROM gold_traffic_daily_weather WHERE total_rainfall_mm IS NOT NULL")],
        "locAccidents": loc_acc,
        "opsMetrics": ops_metrics,
        "quarantineRules": [{"rule": k[0], "dataset": k[1], "count": v} for k, v in sorted(rule_counts.items(), key=lambda x: -x[1])],
        "quarantineSamples": samples,
    }
    (OUT_DIR / "dashboard_live.json").write_text(json.dumps(live_json), encoding="utf-8")
    print(f"\n[export] Gold CSVs + dashboard_live.json written to {OUT_DIR}")
    return live_json


if __name__ == "__main__":
    generate_sample_csvs()
    run_pipeline()
