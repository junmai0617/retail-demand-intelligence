# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver Transform
# MAGIC Applies the quality rules at the Bronze → Silver boundary, deduplicates the dimensions and integrates returns without row fan-out.
# MAGIC
# MAGIC ### Step 1 · Configuration
# MAGIC Read the Bronze transactions table and start an audit log that records the row impact of every rule.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE = "workspace.retail_bronze"
SILVER = "workspace.retail_silver"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")

bronze_txns = spark.table(f"{BRONZE}.transactions")
audit = []

print(bronze_txns.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 · Drop rules (Brief 3.3)
# MAGIC Applied in sequence so each row is attributed to the first rule it fails: Quantity ≤ 0, UnitPrice ≤ 0, InvoiceDate outside 2024–2025.

# COMMAND ----------

n0 = bronze_txns.count()

step1 = bronze_txns.filter(F.col("Quantity") > 0)
n1 = step1.count()

step2 = step1.filter(F.col("UnitPrice") > 0)
n2 = step2.count()

step3 = step2.filter(F.year("InvoiceDate").between(2024, 2025))
n3 = step3.count()

audit += [("Quantity <= 0", "drop", n0, n1, n0 - n1),
          ("UnitPrice <= 0", "drop", n1, n2, n1 - n2),
          ("InvoiceDate outside 2024-2025", "drop", n2, n3, n2 - n3)]

for row in audit:
    print(row)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3 · Flag guest checkouts
# MAGIC NULL CustomerID is a valid guest transaction, so it is kept and flagged with is_guest instead of being dropped.

# COMMAND ----------

clean_txns = step3.withColumn("is_guest", F.col("CustomerID").isNull())

n_guest = clean_txns.filter("is_guest").count()
audit.append(("NULL CustomerID", "flag (kept)", n3, n3, n_guest))

print("guest lines:", n_guest)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4 · Deduplicate products
# MAGIC products contains exact duplicates and stale versions. Keep the row with the latest LastUpdated per StockCode, cast dates to DATE and trim text.

# COMMAND ----------

bronze_products = spark.table(f"{BRONZE}.products")

w = Window.partitionBy("StockCode").orderBy(F.col("LastUpdated").desc())

products = (bronze_products
    .select(F.trim("StockCode").alias("StockCode"),
            F.trim("Description").alias("Description"),
            F.trim("Category").alias("Category"),
            F.col("UnitCost").cast("double").alias("UnitCost"),
            F.col("ListPrice").cast("double").alias("ListPrice"),
            F.col("ReorderPoint").cast("int").alias("ReorderPoint"),
            F.col("StockOnHand").cast("int").alias("StockOnHand"),
            F.col("IsActive").cast("boolean").alias("IsActive"),
            F.to_date("LastUpdated", "yyyy-MM-dd").alias("LastUpdated"))
    .withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .drop("rn"))

np_before, np_after = bronze_products.count(), products.count()
audit.append(("Duplicate / stale products", "dedup", np_before, np_after, np_before - np_after))

print(np_before, "->", np_after)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5 · Deduplicate stores
# MAGIC Same approach as products: latest LastUpdated per StoreID, dates cast to DATE, text trimmed. Region is standardised with trim + initcap so it resolves to exactly five values.

# COMMAND ----------

bronze_stores = spark.table(f"{BRONZE}.stores")

w = Window.partitionBy("StoreID").orderBy(F.col("LastUpdated").desc())

stores = (bronze_stores
    .select(F.trim("StoreID").alias("StoreID"),
            F.trim("StoreName").alias("StoreName"),
            F.trim("City").alias("City"),
            F.trim("State").alias("State"),
            F.initcap(F.trim("Region")).alias("Region"),
            F.initcap(F.trim("StoreType")).alias("StoreType"),
            F.col("SquareFeet").cast("int").alias("SquareFeet"),
            F.to_date("OpenDate", "yyyy-MM-dd").alias("OpenDate"),
            F.to_date("LastUpdated", "yyyy-MM-dd").alias("LastUpdated"))
    .withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .drop("rn"))

ns_before, ns_after = bronze_stores.count(), stores.count()
audit.append(("Duplicate / stale stores", "dedup", ns_before, ns_after, ns_before - ns_after))

print(ns_before, "->", ns_after)
display(stores.groupBy("Region").count().orderBy("Region"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6 · StockCodes with no product match
# MAGIC Retained (Gold's left join gives them NULL product columns). Mostly non-merchandise codes such as POST, ADJUST and BANK CHARGES.

# COMMAND ----------

unmatched = clean_txns.join(products.select("StockCode"), "StockCode", "left_anti")

n_unmatched = unmatched.count()
audit.append(("StockCode with no product match", "retain", n3, n3, n_unmatched))

print("unmatched lines:", n_unmatched)
print("distinct codes:", unmatched.select("StockCode").distinct().count())
display(unmatched.groupBy("StockCode").count().orderBy(F.desc("count")).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7 · Integrate returns without row fan-out
# MAGIC A sales line can be returned in up to 3 separate events. Joining sales directly to the event-level returns table would duplicate those lines. So returns are aggregated to one row per (OriginalInvoiceNo, StockCode) first, then left-joined. Reference code from Brief 3.3, used unchanged.

# COMMAND ----------

# Aggregate returns to (InvoiceNo, StockCode) grain FIRST — prevents row fan-out
returns_agg = (spark.table(f"{BRONZE}.returns")
    .groupBy("OriginalInvoiceNo","StockCode")
    .agg(F.sum("Quantity").alias("returned_qty"),F.count("*").alias("return_events")))

# clean_txns = Bronze transactions after the three drop rules above
unified = (clean_txns
    .join(returns_agg,(clean_txns.InvoiceNo==returns_agg.OriginalInvoiceNo)&
          (clean_txns.StockCode==returns_agg.StockCode),how="left")
    .withColumn("returned_quantity",F.coalesce("returned_qty",F.lit(0)))
    .withColumn("net_quantity",F.col("Quantity")-F.col("returned_quantity"))
    .withColumn("is_return",F.col("returned_qty").isNotNull()))

# Step 3 of the brief: remove the duplicate join columns before writing
unified = unified.drop(returns_agg.StockCode).drop("OriginalInvoiceNo")

# Step 4 of the brief: both checks must pass
assert unified.count() == clean_txns.count(), "fan-out: row count changed after the join"
assert unified.filter("net_quantity < 0").count() == 0, "returned more units than sold"

n_unified = unified.count()
n_ret = unified.filter("is_return").count()
print("unified rows:", n_unified)
print("lines with a return:", n_ret)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 8 · Fan-out evidence and orphan returns
# MAGIC The naive join (sales joined directly to event-level returns) is run once only to measure the fan-out prevented. Orphan returns match no retained sale, so the left join excludes them; they are counted with a left_anti join.

# COMMAND ----------

bronze_returns = spark.table(f"{BRONZE}.returns")

# Naive version: join sales directly to the event-level returns table
naive = clean_txns.join(bronze_returns,
    (clean_txns.InvoiceNo == bronze_returns.OriginalInvoiceNo) &
    (clean_txns.StockCode == bronze_returns.StockCode), "left")
n_naive = naive.count()
n_multi = returns_agg.filter("return_events > 1").count()

# Orphan returns: return keys with no matching sale
orphans = returns_agg.join(clean_txns,
    (returns_agg.OriginalInvoiceNo == clean_txns.InvoiceNo) &
    (returns_agg.StockCode == clean_txns.StockCode), "left_anti")
n_orphans = orphans.count()
n_keys = returns_agg.count()

audit.append(("Returns integration (aggregated left join)", "join", n3, n_unified, n_ret))
audit.append(("Orphan returns (return keys)", "exclude", n_keys, n_keys - n_orphans, n_orphans))

print("naive join rows:", n_naive, "| phantom rows:", n_naive - n3)
print("return keys:", n_keys, "| with >1 event:", n_multi)
print("orphan return keys:", n_orphans)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 9 · Write Silver tables
# MAGIC Silver is rebuilt from Bronze on every run, so it uses mode="overwrite" (unlike Bronze's append). This makes the notebook safe to re-run.

# COMMAND ----------

unified_out = unified.select(
    "InvoiceNo", "StockCode", "Quantity", "InvoiceDate", "UnitPrice",
    "CustomerID", "is_guest", "StoreID", "Channel",
    "returned_quantity", "return_events", "net_quantity", "is_return",
    "year", "month", "_source_file", "_batch_id")

(unified_out.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .partitionBy("year", "month").saveAsTable(f"{SILVER}.unified_txns"))

(products.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{SILVER}.products"))

(stores.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{SILVER}.stores"))

for t in ["unified_txns", "products", "stores"]:
    print(t, spark.table(f"{SILVER}.{t}").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 10 · Quality audit → silver_quality_audit.png
# MAGIC Row impact of every quality rule at the Bronze → Silver boundary.

# COMMAND ----------

audit_df = spark.createDataFrame(
    audit, "rule STRING, action STRING, rows_before LONG, rows_after LONG, rows_affected LONG")

(audit_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{SILVER}.quality_audit"))

display(audit_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 11 · Net quantity sample → silver_net_qty_sample.png
# MAGIC Lines with more than one return event: exactly the rows the naive join would have duplicated.

# COMMAND ----------

display(spark.sql(f"""
    SELECT InvoiceNo, Quantity AS gross_qty, returned_quantity AS returned_qty,
           net_quantity AS net_qty, return_events
    FROM {SILVER}.unified_txns
    WHERE return_events > 1
    ORDER BY InvoiceNo
    LIMIT 5
"""))