# Databricks notebook source
# MAGIC %md
# MAGIC # 06 — Smart City Native Databricks Visual Analytics (Luxury Bright Palette)
# MAGIC Renders crisp, high-resolution, bright luxury-palette charts directly inside Databricks notebook cell outputs using live Silver, Gold, and Ops Delta tables (paired with `dashboards/smart_city_executive.lvdash.json` for Databricks AI/BI).

# COMMAND ----------

import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace", "Unity Catalog")
catalog = dbutils.widgets.get("catalog").strip()
spark.sql(f"USE CATALOG {catalog}")

# Royal Alabaster & Bright Jewel Luxury Palette (White, Champagne Beige, Black text, Royal Purple, Cyan, Gold, Emerald, Coral Red)
PALETTE = {
    "bg": "#FFFFFF",
    "panel": "#FAF6EE",
    "border": "#DFD3BE",
    "text": "#000000",
    "muted": "#3F3F46",
    "purple": "#6D28D9",
    "deep_purple": "#3B0764",
    "cyan": "#06B6D4",
    "gold": "#F59E0B",
    "green": "#10B981",
    "red": "#EF4444",
    "orchid": "#A855F7",
}
SERIES_COLORS = [PALETTE["purple"], PALETTE["cyan"], PALETTE["gold"], PALETTE["green"], PALETTE["red"], PALETTE["orchid"]]

plt.rcParams.update({
    "figure.facecolor": PALETTE["bg"],
    "axes.facecolor": PALETTE["panel"],
    "axes.edgecolor": PALETTE["border"],
    "axes.labelcolor": PALETTE["text"],
    "text.color": PALETTE["text"],
    "xtick.color": PALETTE["text"],
    "ytick.color": PALETTE["text"],
    "axes.titlecolor": PALETTE["deep_purple"],
    "axes.titleweight": "bold",
    "font.size": 11,
})


def style_axes(ax, title: str, xlabel: str = "", ylabel: str = "") -> None:
    ax.set_title(title, fontsize=13, pad=12, color=PALETTE["deep_purple"], fontweight="bold")
    if xlabel:
        ax.set_xlabel(xlabel, fontsize=10, color=PALETTE["text"], labelpad=8)
    if ylabel:
        ax.set_ylabel(ylabel, fontsize=10, color=PALETTE["text"], labelpad=8)
    ax.grid(True, linestyle="--", linewidth=0.6, alpha=0.65, color=PALETTE["border"])
    ax.set_axisbelow(True)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

# COMMAND ----------

# 1. Executive KPI Scorecard Banner (Rendered Inside Databricks Notebook Output)
kpi_row = spark.table(f"{catalog}.gold.gold_location_summary").agg(
    F.sum("total_vehicles").alias("total_vehicles"),
    F.round(F.avg("avg_speed_kmph"), 2).alias("avg_speed"),
    F.sum("total_accidents").alias("total_accidents"),
    F.sum("total_casualties").alias("total_casualties"),
    F.round(F.sum("total_rainfall_mm"), 1).alias("total_rainfall"),
    F.count("location_id").alias("locations"),
).collect()[0]

dq_avg = spark.sql(f"""
    SELECT ROUND(AVG(pass_rate_pct), 2) AS avg_pass
    FROM {catalog}.ops.pipeline_run_metrics
    QUALIFY ROW_NUMBER() OVER (PARTITION BY dataset ORDER BY recorded_at DESC) = 1
""").collect()[0]["avg_pass"]

cards = [
    ("TOTAL VEHICLES", f"{int(kpi_row['total_vehicles'] or 0):,}", PALETTE["cyan"]),
    ("AVG SPEED (KM/H)", f"{kpi_row['avg_speed'] or 0:.1f}", PALETTE["purple"]),
    ("TOTAL ACCIDENTS", f"{int(kpi_row['total_accidents'] or 0):,}", PALETTE["red"]),
    ("TOTAL CASUALTIES", f"{int(kpi_row['total_casualties'] or 0):,}", PALETTE["gold"]),
    ("TOTAL RAINFALL (MM)", f"{kpi_row['total_rainfall'] or 0:.1f}", PALETTE["orchid"]),
    ("SILVER DQ PASS %", f"{dq_avg or 100.0:.2f}%", PALETTE["green"]),
]

fig, axes = plt.subplots(1, 6, figsize=(18, 2.6), facecolor=PALETTE["bg"])
for ax, (label, val, accent) in zip(axes, cards):
    ax.set_facecolor(PALETTE["panel"])
    ax.set_xticks([])
    ax.set_yticks([])
    for spine in ax.spines.values():
        spine.set_edgecolor(accent)
        spine.set_linewidth(2.2)
    ax.text(0.5, 0.68, label, ha="center", va="center", fontsize=9.5, fontweight="bold", color=PALETTE["muted"], transform=ax.transAxes)
    ax.text(0.5, 0.34, val, ha="center", va="center", fontsize=17, fontweight="bold", color=accent, transform=ax.transAxes)

fig.suptitle("Smart City Traffic Lakehouse — Executive KPI Snapshot", fontsize=15, fontweight="bold", color=PALETTE["deep_purple"], y=1.02)
plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# 2. 24-Hour Congestion Profile (Volume Bars + Speed Line Dual Chart)
hourly_pdf = (
    spark.table(f"{catalog}.gold.gold_traffic_hourly")
    .groupBy("hour")
    .agg(F.sum("total_vehicles").alias("total_vehicles"), F.round(F.avg("avg_speed_kmph"), 2).alias("avg_speed"))
    .orderBy("hour")
    .toPandas()
)

fig, ax1 = plt.subplots(figsize=(13, 5.2))
ax1.bar(hourly_pdf["hour"], hourly_pdf["total_vehicles"], color=PALETTE["cyan"], alpha=0.88, width=0.68, label="Vehicle Volume")
style_axes(ax1, "24-Hour City Traffic Congestion Volume vs. Average Speed", "Hour of Day (0-23)", "Total Vehicles")
ax1.set_xticks(hourly_pdf["hour"])
ax1.yaxis.set_major_formatter(ticker.StrMethodFormatter("{x:,.0f}"))

ax2 = ax1.twinx()
ax2.plot(hourly_pdf["hour"], hourly_pdf["avg_speed"], color=PALETTE["purple"], marker="o", linewidth=2.8, markersize=6, label="Avg Speed (km/h)")
ax2.set_ylabel("Avg Speed (km/h)", fontsize=10, color=PALETTE["purple"], fontweight="bold")
ax2.tick_params(axis="y", colors=PALETTE["purple"])
ax2.spines["top"].set_visible(False)

lines1, labels1 = ax1.get_legend_handles_labels()
lines2, labels2 = ax2.get_legend_handles_labels()
ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper left", frameon=True, facecolor=PALETTE["bg"], edgecolor=PALETTE["border"])
plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# 3. Daily Traffic Trend Across All Corridors & Corridor Leaderboard
daily_loc_pdf = (
    spark.table(f"{catalog}.gold.gold_traffic_daily_weather")
    .orderBy("record_date", "location_name")
    .toPandas()
)
loc_pdf = spark.table(f"{catalog}.gold.gold_location_summary").orderBy(F.col("total_vehicles").desc()).toPandas()

fig, (ax_left, ax_right) = plt.subplots(1, 2, figsize=(15, 5.4))

for idx, (loc_name, grp) in enumerate(daily_loc_pdf.groupby("location_name")):
    c = SERIES_COLORS[idx % len(SERIES_COLORS)]
    ax_left.plot(grp["record_date"].astype(str), grp["total_vehicles"], marker="o", linewidth=2.4, color=c, label=loc_name)
style_axes(ax_left, "Daily Traffic Volume Trend by Corridor", "Date", "Daily Vehicles")
ax_left.tick_params(axis="x", rotation=25)
ax_left.yaxis.set_major_formatter(ticker.StrMethodFormatter("{x:,.0f}"))
ax_left.legend(fontsize=8.5, frameon=True, facecolor=PALETTE["bg"], edgecolor=PALETTE["border"])

ordered_loc = loc_pdf.iloc[::-1]
bars = ax_right.barh(ordered_loc["location_name"], ordered_loc["total_vehicles"], color=SERIES_COLORS[:len(ordered_loc)][::-1], height=0.6)
style_axes(ax_right, "Corridor Congestion Leaderboard", "Cumulative Vehicle Count")
ax_right.xaxis.set_major_formatter(ticker.StrMethodFormatter("{x:,.0f}"))
for bar, spd in zip(bars, ordered_loc["avg_speed_kmph"]):
    ax_right.text(bar.get_width() * 1.01, bar.get_y() + bar.get_height() / 2, f"{spd:.1f} km/h", va="center", fontsize=9.5, fontweight="bold", color=PALETTE["deep_purple"])
ax_right.set_xlim(0, ordered_loc["total_vehicles"].max() * 1.22)

plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# 4. Road Safety: Accident Severity Donut + Normalized Accident Exposure Rate
sev_pdf = (
    spark.table(f"{catalog}.silver.silver_accident")
    .groupBy("severity")
    .agg(F.count("*").alias("cnt"), F.sum("casualties").alias("casualties"))
    .toPandas()
)
risk_pdf = spark.table(f"{catalog}.gold.gold_location_summary").orderBy(F.col("accidents_per_10k_vehicles").desc()).toPandas()

fig, (ax_donut, ax_risk) = plt.subplots(1, 2, figsize=(14.5, 5.4))

sev_color_map = {"Low": PALETTE["green"], "Medium": PALETTE["gold"], "High": PALETTE["red"]}
donut_colors = [sev_color_map.get(s, PALETTE["cyan"]) for s in sev_pdf["severity"]]
wedges, texts, autotexts = ax_donut.pie(
    sev_pdf["cnt"],
    labels=sev_pdf["severity"],
    autopct="%1.1f%%",
    startangle=140,
    colors=donut_colors,
    wedgeprops={"width": 0.44, "edgecolor": PALETTE["bg"], "linewidth": 2.5},
    textprops={"color": PALETTE["text"], "fontweight": "bold"},
)
for at in autotexts:
    at.set_color("#FFFFFF")
ax_donut.set_title("Accident Severity Share (Low / Medium / High)", fontsize=13, fontweight="bold", color=PALETTE["deep_purple"])

ordered_risk = risk_pdf.iloc[::-1]
risk_colors = [PALETTE["red"] if v >= ordered_risk["accidents_per_10k_vehicles"].quantile(0.66) else (PALETTE["gold"] if v >= ordered_risk["accidents_per_10k_vehicles"].quantile(0.33) else PALETTE["green"]) for v in ordered_risk["accidents_per_10k_vehicles"]]
ax_risk.barh(ordered_risk["location_name"], ordered_risk["accidents_per_10k_vehicles"], color=risk_colors, height=0.6)
style_axes(ax_risk, "Normalized Accident Risk (per 10k Vehicles)", "Accidents per 10,000 Vehicles")

plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# 5. Weather Impact: Rainfall Tiers & Daily Rainfall vs Speed Scatter
weather_pdf = (
    spark.table(f"{catalog}.gold.gold_traffic_daily_weather")
    .filter(F.col("total_rainfall_mm").isNotNull())
    .withColumn(
        "rainfall_tier",
        F.when(F.col("total_rainfall_mm") == 0, "No Rain")
        .when(F.col("total_rainfall_mm") <= 5, "Light Rain")
        .otherwise("Heavy Rain"),
    )
    .toPandas()
)

tier_order = ["No Rain", "Light Rain", "Heavy Rain"]
tier_agg = weather_pdf.groupby("rainfall_tier", as_index=False)["avg_speed_kmph"].mean()
tier_agg = tier_agg.set_index("rainfall_tier").reindex(tier_order).dropna().reset_index()

fig, (ax_tier, ax_scat) = plt.subplots(1, 2, figsize=(14.5, 5.2))

tier_colors = [PALETTE["green"], PALETTE["cyan"], PALETTE["purple"]][:len(tier_agg)]
bars = ax_tier.bar(tier_agg["rainfall_tier"], tier_agg["avg_speed_kmph"], color=tier_colors, width=0.52)
style_axes(ax_tier, "Mean Daily Corridor Speed by Rainfall Tier", "Rainfall Intensity", "Avg Speed (km/h)")
for b in bars:
    ax_tier.text(b.get_x() + b.get_width() / 2, b.get_height() + 0.5, f"{b.get_height():.1f}", ha="center", fontweight="bold", color=PALETTE["deep_purple"])

for idx, (loc_name, grp) in enumerate(weather_pdf.groupby("location_name")):
    ax_scat.scatter(grp["total_rainfall_mm"], grp["avg_speed_kmph"], s=75, alpha=0.88, color=SERIES_COLORS[idx % len(SERIES_COLORS)], edgecolors=PALETTE["text"], linewidth=0.5, label=loc_name)
style_axes(ax_scat, "Daily Rainfall (mm) vs. Speed (km/h)", "Daily Rainfall (mm)", "Avg Speed (km/h)")
ax_scat.legend(fontsize=8.5, frameon=True, facecolor=PALETTE["bg"], edgecolor=PALETTE["border"])

plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# 6. Silver Data Quality Pass Rates & Quarantine Rule Violations
dq_pdf = spark.sql(f"""
    SELECT dataset, valid_count, rejected_count, pass_rate_pct
    FROM {catalog}.ops.pipeline_run_metrics
    QUALIFY ROW_NUMBER() OVER (PARTITION BY dataset ORDER BY recorded_at DESC) = 1
    ORDER BY dataset
""").toPandas()

rules_pdf = spark.sql(f"""
    WITH all_rejects AS (
        SELECT 'traffic' AS dataset, failed_rules FROM {catalog}.silver.rejected_traffic
        UNION ALL
        SELECT 'accident' AS dataset, failed_rules FROM {catalog}.silver.rejected_accident
        UNION ALL
        SELECT 'weather' AS dataset, failed_rules FROM {catalog}.silver.rejected_weather
    )
    SELECT rule_name, COUNT(*) AS failed_rows
    FROM all_rejects
    LATERAL VIEW EXPLODE(failed_rules) exploded AS rule_name
    GROUP BY rule_name
    ORDER BY failed_rows ASC
""").toPandas()

fig, (ax_pass, ax_rules) = plt.subplots(1, 2, figsize=(14.5, 4.8))

x_idx = range(len(dq_pdf))
ax_pass.bar(x_idx, dq_pdf["valid_count"], color=PALETTE["green"], width=0.5, label="Valid Rows")
ax_pass.bar(x_idx, dq_pdf["rejected_count"], bottom=dq_pdf["valid_count"], color=PALETTE["red"], width=0.5, label="Quarantined Rows")
ax_pass.set_xticks(list(x_idx))
ax_pass.set_xticklabels(dq_pdf["dataset"].str.upper())
style_axes(ax_pass, "Silver Ingestion Yield & Pass Rate (%)", "Domain", "Record Count")
for idx, row in dq_pdf.iterrows():
    ax_pass.text(idx, row["valid_count"] + row["rejected_count"] + 2, f"{row['pass_rate_pct']:.1f}%", ha="center", fontweight="bold", color=PALETTE["deep_purple"])
ax_pass.legend(frameon=True, facecolor=PALETTE["bg"], edgecolor=PALETTE["border"])

if not rules_pdf.empty:
    ax_rules.barh(rules_pdf["rule_name"], rules_pdf["failed_rows"], color=PALETTE["gold"], height=0.58)
else:
    ax_rules.text(0.5, 0.5, "Zero Quarantine Violations Detected", ha="center", va="center", transform=ax_rules.transAxes, fontweight="bold", color=PALETTE["green"])
style_axes(ax_rules, "Top Violated Silver DQ Contracts", "Rejected Record Count")

plt.tight_layout()
display(fig)
plt.close(fig)
