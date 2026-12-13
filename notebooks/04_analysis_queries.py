# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Analysis Queries (Q1–Q9)
# MAGIC The nine required Spark SQL queries from Brief 6.1, run against the Gold tables. Each output is screenshotted to `grading-artifacts/queries/` (file name in each heading) and every statistic in the slide deck traces back to one of them. The final cell exports the CSVs that feed the Streamlit app (`app/data/`).

# COMMAND ----------

GOLD = "workspace.retail_gold"
spark.sql("USE CATALOG workspace")
assert spark.conf.get("spark.sql.session.timeZone") in ("UTC", "Etc/UTC"), "session time zone must be UTC"

def q(sql):
    df = spark.sql(sql.format(GOLD=GOLD))
    display(df)
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1 · Channel Revenue Share → Q1_channel_revenue.png
# MAGIC Powers Chart 1. Net revenue, units and share of total by channel.

# COMMAND ----------

q1 = q("""
SELECT Channel,
       COUNT(*)                                             AS lines,
       SUM(net_quantity)                                    AS units,
       ROUND(SUM(revenue), 2)                               AS revenue,
       ROUND(SUM(revenue) / SUM(SUM(revenue)) OVER () * 100, 1) AS pct
FROM {GOLD}.retail_analytics
GROUP BY Channel
ORDER BY revenue DESC
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2 · Monthly Revenue by Year → Q2_monthly_trend.png
# MAGIC Powers Chart 2 (one line per year).

# COMMAND ----------

q2 = q("""
SELECT invoice_year, invoice_month, invoice_month_name,
       ROUND(SUM(revenue), 2) AS monthly_revenue
FROM {GOLD}.retail_analytics
GROUP BY 1, 2, 3
ORDER BY 1, 2
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3 · Revenue by Hour & Channel → Q3_hourly_demand.png
# MAGIC Powers Chart 3. invoice_hour is local shopping time (session time zone UTC).

# COMMAND ----------

q3 = q("""
SELECT invoice_hour, Channel,
       COUNT(*)               AS transactions,
       ROUND(SUM(revenue), 2) AS revenue
FROM {GOLD}.retail_analytics
GROUP BY 1, 2
ORDER BY 1, 2
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4 · Top 10 Categories → Q4_top_categories.png
# MAGIC Powers Chart 4. Non-merchandise codes (NULL Category) are excluded.

# COMMAND ----------

q4 = q("""
SELECT Category,
       ROUND(SUM(revenue), 2) AS revenue,
       SUM(net_quantity)      AS units
FROM {GOLD}.retail_analytics
WHERE Category IS NOT NULL
GROUP BY 1
ORDER BY revenue DESC
LIMIT 10
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5 · Revenue by Region & StoreType → Q5_store_performance.png
# MAGIC Powers Chart 5 (heatmap). Reads the pre-aggregated store_performance table.

# COMMAND ----------

q5 = q("""
SELECT Region, StoreType,
       ROUND(SUM(monthly_revenue), 2) AS revenue
FROM {GOLD}.store_performance
GROUP BY 1, 2
ORDER BY 1, 2
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6 · Return Rate by Category & Channel → Q6_return_rates.png
# MAGIC Powers Chart 6. Return rate = share of sales lines with at least one return.

# COMMAND ----------

q6 = q("""
SELECT Category, Channel,
       ROUND(SUM(CAST(is_return AS INT)) / COUNT(*), 4) AS return_rate
FROM {GOLD}.retail_analytics
WHERE Category IS NOT NULL
GROUP BY 1, 2
ORDER BY return_rate DESC
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7 · Weekly Revenue — Anomaly → Q7_anomaly_weekly.png
# MAGIC Powers Chart 7. Weekly Gifts & Seasonal revenue from category_trends; the anomalous week is annotated in the app.

# COMMAND ----------

q7 = q("""
SELECT DATE_TRUNC('week', week_start) AS wk, Category,
       ROUND(SUM(weekly_revenue), 2)  AS revenue
FROM {GOLD}.category_trends
WHERE Category = 'Gifts & Seasonal'
GROUP BY 1, 2
ORDER BY 1
""")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Q7 supporting view · How big is the spike?
# MAGIC Peak weeks compared with the category's average week and its 4-week rolling average. Backs the anomaly slide and the Executive Summary numbers.

# COMMAND ----------

q7_peaks = q("""
WITH g AS (
  SELECT week_start, weekly_revenue, rolling_4wk_avg_revenue,
         AVG(weekly_revenue) OVER () AS avg_week
  FROM {GOLD}.category_trends
  WHERE Category = 'Gifts & Seasonal'
)
SELECT week_start, weekly_revenue, rolling_4wk_avg_revenue,
       ROUND(avg_week, 2)                  AS avg_weekly_revenue,
       ROUND(weekly_revenue / avg_week, 2) AS x_avg_week
FROM g
ORDER BY weekly_revenue DESC
LIMIT 5
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8 · SKUs at Reorder Point → Q8_reorder_alerts.png
# MAGIC Presentation slide. SKUs where StockOnHand ≤ ReorderPoint, slowest sellers first. at_reorder_point is NULL for unmatched codes, so `= TRUE` excludes them.

# COMMAND ----------

q8 = q("""
SELECT StockCode, Description, Category, ReorderPoint,
       SUM(net_quantity) AS net_sold
FROM {GOLD}.retail_analytics
WHERE at_reorder_point = TRUE
GROUP BY 1, 2, 3, 4
ORDER BY net_sold ASC
LIMIT 20
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9 · Year-over-Year Comparison → Q9_yoy_comparison.png
# MAGIC Presentation slide. Monthly net revenue 2025 vs 2024.

# COMMAND ----------

q9 = q("""
SELECT a.invoice_month, a.invoice_month_name,
       ROUND(a.r, 2)                 AS rev_2024,
       ROUND(b.r, 2)                 AS rev_2025,
       ROUND((b.r - a.r) / a.r * 100, 1) AS yoy_pct
FROM (SELECT invoice_month, invoice_month_name, SUM(revenue) r
      FROM {GOLD}.retail_analytics WHERE invoice_year = 2024 GROUP BY 1, 2) a
JOIN (SELECT invoice_month, SUM(revenue) r
      FROM {GOLD}.retail_analytics WHERE invoice_year = 2025 GROUP BY 1) b
  ON a.invoice_month = b.invoice_month
ORDER BY 1
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Export · CSVs for the Streamlit app (Brief 5.1)
# MAGIC Exported one grain finer than each chart, keeping invoice_year, Channel and Category as columns so the app's filters re-aggregate in pandas. The row-level retail_analytics table is never exported.
# MAGIC
# MAGIC | File | Grain | Charts |
# MAGIC |---|---|---|
# MAGIC | channel_month.csv | year × month × channel | 1, 2 |
# MAGIC | hourly_channel.csv | year × hour × channel | 3 |
# MAGIC | category_channel.csv | year × category × channel | 4, 6 |
# MAGIC | store_region_type.csv | year × month × region × store type | 5 |
# MAGIC | category_weekly.csv | category × week | 7 |
# MAGIC | reorder_alerts.csv | SKU (Q8) | slide |
# MAGIC | yoy_monthly.csv | month (Q9) | slide |
# MAGIC
# MAGIC Download from Catalog → workspace → retail → Volumes → raw → app_exports and commit to `app/data/` through a pull request.

# COMMAND ----------

import os
EXPORT = "/Volumes/workspace/retail/raw/app_exports"
os.makedirs(EXPORT, exist_ok=True)

exports = {
    "channel_month": f"""
        SELECT invoice_year, invoice_month, invoice_month_name, Channel,
               COUNT(*) AS lines, SUM(net_quantity) AS units, ROUND(SUM(revenue), 2) AS revenue
        FROM {GOLD}.retail_analytics GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 4""",
    "hourly_channel": f"""
        SELECT invoice_year, invoice_hour, Channel,
               COUNT(*) AS transactions, ROUND(SUM(revenue), 2) AS revenue
        FROM {GOLD}.retail_analytics GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""",
    "category_channel": f"""
        SELECT invoice_year, Category, Channel,
               COUNT(*) AS lines, SUM(CAST(is_return AS INT)) AS return_lines,
               SUM(net_quantity) AS units, ROUND(SUM(revenue), 2) AS revenue
        FROM {GOLD}.retail_analytics WHERE Category IS NOT NULL
        GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""",
    "store_region_type": f"""
        SELECT invoice_year, invoice_month, Region, StoreType,
               COUNT(DISTINCT StoreID) AS stores, ROUND(SUM(monthly_revenue), 2) AS revenue
        FROM {GOLD}.store_performance GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4""",
    "category_weekly": f"""
        SELECT Category, week_start, YEAR(week_start) AS invoice_year,
               weekly_revenue, weekly_units, rolling_4wk_avg_revenue, rolling_4wk_avg_units
        FROM {GOLD}.category_trends ORDER BY 1, 2""",
}

for name, sql in exports.items():
    pdf = spark.sql(sql).toPandas()
    pdf.to_csv(f"{EXPORT}/{name}.csv", index=False)
    print(f"{name}.csv  rows={len(pdf)}")

for name, df in [("reorder_alerts", q8), ("yoy_monthly", q9)]:
    pdf = df.toPandas()
    pdf.to_csv(f"{EXPORT}/{name}.csv", index=False)
    print(f"{name}.csv  rows={len(pdf)}")

display(dbutils.fs.ls(EXPORT))
