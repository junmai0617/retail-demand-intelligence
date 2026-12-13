# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold Aggregate
# MAGIC Joins the Silver tables into three wide, business-ready Gold tables (Brief 3.4). All derived columns are computed here, not at query time, so Q1–Q9 and the app read pre-computed values.
# MAGIC
# MAGIC | Table | Grain | Feeds |
# MAGIC |---|---|---|
# MAGIC | `retail_analytics` | one row per Silver sales line | Q1–Q4, Q6, Q8, Q9 |
# MAGIC | `store_performance` | store × month | Q5 |
# MAGIC | `category_trends` | category × week | Q7 |
# MAGIC
# MAGIC ### Step 1 · Configuration
# MAGIC Gold reads only Silver and is rebuilt on every run (mode="overwrite"), so the notebook is safe to re-run. The session time zone must stay UTC: InvoiceDate is stored in UTC and represents local shopping time, so any other zone shifts invoice_hour.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER = "workspace.retail_silver"
GOLD = "workspace.retail_gold"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")

assert spark.conf.get("spark.sql.session.timeZone") in ("UTC", "Etc/UTC"), "session time zone must be UTC"

txns = spark.table(f"{SILVER}.unified_txns")
products = spark.table(f"{SILVER}.products")
stores = spark.table(f"{SILVER}.stores")

n_silver = txns.count()
print("Silver unified_txns:", n_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 · retail_gold.retail_analytics — enrich every Silver line
# MAGIC Left joins keep every sale: StockCodes with no product match (POST, ADJUST, BANK CHARGES…) get NULL product columns, as documented in Silver. Both dimensions were deduplicated in Silver, so the joins cannot fan out.

# COMMAND ----------

enriched = (txns
    .drop("year", "month")   # Bronze partition columns; replaced by invoice_year / invoice_month
    .join(products.select("StockCode", "Description", "Category", "UnitCost", "ListPrice",
                          "ReorderPoint", "StockOnHand", "IsActive"),
          "StockCode", "left")
    .join(stores.select("StoreID", "StoreName", "City", "State", "Region", "StoreType", "SquareFeet"),
          "StoreID", "left"))

assert enriched.count() == n_silver, "fan-out: dimension join changed the row count"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3 · Derived columns (13, definitions from Brief 3.4)
# MAGIC - **Temporal:** invoice_date, invoice_year, invoice_month, invoice_month_name, invoice_dayofweek (1 = Monday … 7 = Sunday), invoice_hour, day_type (Weekend for 6–7)
# MAGIC - **Financial:** revenue = net_quantity × UnitPrice (2 dp), gross_revenue = Quantity × UnitPrice (2 dp)
# MAGIC - **Flags:** is_return (from Silver), has_partial_return, fully_returned, at_reorder_point
# MAGIC
# MAGIC at_reorder_point is left NULL when StockOnHand or ReorderPoint is missing (unmatched StockCodes). It is not coalesced to FALSE: "unknown stock" is not the same as "stock is fine".

# COMMAND ----------

retail_analytics = (enriched
    # Temporal
    .withColumn("invoice_date", F.to_date("InvoiceDate"))
    .withColumn("invoice_year", F.year("InvoiceDate"))
    .withColumn("invoice_month", F.month("InvoiceDate"))
    .withColumn("invoice_month_name", F.date_format("InvoiceDate", "MMMM"))
    .withColumn("invoice_dayofweek", F.expr("weekday(InvoiceDate) + 1"))   # weekday(): 0 = Monday
    .withColumn("invoice_hour", F.hour("InvoiceDate"))
    .withColumn("day_type", F.when(F.col("invoice_dayofweek") >= 6, "Weekend").otherwise("Weekday"))
    # Financial
    .withColumn("revenue", F.round(F.col("net_quantity") * F.col("UnitPrice"), 2))
    .withColumn("gross_revenue", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))
    # Flags
    .withColumn("has_partial_return", F.col("is_return") & (F.col("returned_quantity") < F.col("Quantity")))
    .withColumn("fully_returned", F.col("is_return") & (F.col("returned_quantity") == F.col("Quantity")))
    .withColumn("at_reorder_point", F.col("StockOnHand") <= F.col("ReorderPoint")))   # NULL propagates

(retail_analytics.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .partitionBy("invoice_year", "invoice_month")
    .saveAsTable(f"{GOLD}.retail_analytics"))

ra = spark.table(f"{GOLD}.retail_analytics")
print("retail_analytics:", ra.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4 · retail_gold.store_performance — one row per store per month
# MAGIC return_rate = share of the store's lines with a return (same definition as Q6). regional_median_revenue is the median monthly_revenue of all stores in the same Region in the same month; vs_regional_median_pct shows how far each store sits above or below it.

# COMMAND ----------

store_monthly = (ra
    .groupBy("StoreID", "StoreName", "City", "State", "Region", "StoreType",
             "invoice_year", "invoice_month")
    .agg(F.round(F.sum("revenue"), 2).alias("monthly_revenue"),
         F.sum("net_quantity").alias("monthly_units"),
         F.count("*").alias("lines"),
         F.round(F.sum(F.col("is_return").cast("int")) / F.count("*"), 4).alias("return_rate")))

w_region_month = Window.partitionBy("Region", "invoice_year", "invoice_month")

store_performance = (store_monthly
    .withColumn("regional_median_revenue",
                F.round(F.expr("percentile(monthly_revenue, 0.5)").over(w_region_month), 2))
    .withColumn("vs_regional_median_pct",
                F.round((F.col("monthly_revenue") - F.col("regional_median_revenue"))
                        / F.col("regional_median_revenue") * 100, 2)))

(store_performance.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD}.store_performance"))

sp = spark.table(f"{GOLD}.store_performance")
print("store_performance:", sp.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5 · retail_gold.category_trends — one row per category per week
# MAGIC week_start is the Monday of the week (DATE_TRUNC('week')). Rolling averages cover the current week and the three before it. Lines with no product match have no Category and are excluded here. The first and last weeks of the data are partial weeks.

# COMMAND ----------

category_weekly = (ra
    .filter(F.col("Category").isNotNull())
    .withColumn("week_start", F.to_date(F.date_trunc("week", "invoice_date")))
    .groupBy("Category", "week_start")
    .agg(F.round(F.sum("revenue"), 2).alias("weekly_revenue"),
         F.sum("net_quantity").alias("weekly_units")))

w_4wk = Window.partitionBy("Category").orderBy("week_start").rowsBetween(-3, 0)

category_trends = (category_weekly
    .withColumn("rolling_4wk_avg_revenue", F.round(F.avg("weekly_revenue").over(w_4wk), 2))
    .withColumn("rolling_4wk_avg_units", F.round(F.avg("weekly_units").over(w_4wk), 2)))

(category_trends.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD}.category_trends"))

ct = spark.table(f"{GOLD}.category_trends")
print("category_trends:", ct.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6 · Reconciliation checks
# MAGIC Gold must agree with Silver: the fact table keeps every line, and the aggregates roll up to the same units and revenue. The notebook fails if any check fails.

# COMMAND ----------

tot = ra.agg(F.sum("net_quantity").alias("units"), F.sum("revenue").alias("rev")).first()
sp_tot = sp.agg(F.sum("monthly_units").alias("units"), F.sum("monthly_revenue").alias("rev")).first()
merch = ra.filter("Category IS NOT NULL").agg(F.sum("net_quantity").alias("units")).first()
ct_tot = ct.agg(F.sum("weekly_units").alias("units")).first()

checks = [
    # (check, expected, actual, tolerance)
    ("retail_analytics rows = Silver rows", n_silver, ra.count(), 0),
    ("store_performance units = retail_analytics", tot["units"], sp_tot["units"], 0),
    ("store_performance revenue = retail_analytics (2 dp rounding)", tot["rev"], sp_tot["rev"], 1.0),
    ("category_trends units = merchandise units", merch["units"], ct_tot["units"], 0),
    ("store_performance unique (StoreID, year, month)", sp.count(),
     sp.select("StoreID", "invoice_year", "invoice_month").distinct().count(), 0),
    ("category_trends unique (Category, week_start)", ct.count(),
     ct.select("Category", "week_start").distinct().count(), 0),
    ("lines with no store match", 0, ra.filter("Region IS NULL").count(), 0),
]
checks_df = spark.createDataFrame(
    [(c, float(e), float(a), abs(float(e) - float(a)) <= t) for c, e, a, t in checks],
    "check STRING, expected DOUBLE, actual DOUBLE, passed BOOLEAN")
display(checks_df)

failed = [r.check for r in checks_df.collect() if not r.passed]
assert not failed, f"Gold checks failed: {failed}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7 · Row counts → gold_row_counts.png

# COMMAND ----------

display(spark.createDataFrame(
    [(t, spark.table(f"{GOLD}.{t}").count()) for t in ["retail_analytics", "store_performance", "category_trends"]],
    "table STRING, row_count LONG"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 8 · Schema → gold_schema.png
# MAGIC The 13 derived columns of retail_analytics.

# COMMAND ----------

DERIVED = ["invoice_date", "invoice_year", "invoice_month", "invoice_month_name", "invoice_dayofweek",
           "invoice_hour", "day_type", "revenue", "gross_revenue",
           "is_return", "has_partial_return", "fully_returned", "at_reorder_point"]

display(spark.createDataFrame(
    [(i + 1, f.name, f.dataType.simpleString(), f.nullable) for i, f in enumerate(ra.select(*DERIVED).schema)],
    "n INT, column STRING, data_type STRING, nullable BOOLEAN"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 9 · Sample → gold_sample.png
# MAGIC 10 rows showing the derived columns, including returned lines and a line with no product match (NULL at_reorder_point).

# COMMAND ----------

sample = (ra.filter("is_return").limit(6)
          .unionByName(ra.filter("Category IS NULL").limit(2))
          .unionByName(ra.filter("NOT is_return AND Category IS NOT NULL").limit(2)))

display(sample.select("InvoiceNo", "StockCode", "Category", "Quantity", "returned_quantity", "net_quantity",
                      "UnitPrice", *DERIVED))
