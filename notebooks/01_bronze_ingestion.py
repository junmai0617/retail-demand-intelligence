# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze Ingestion
# MAGIC Loads the four raw Parquet sources into `retail_bronze` Delta tables unchanged, with three ingestion metadata columns. No filtering here; all data-quality handling is done in Silver.
# MAGIC
# MAGIC ### Step 0 · Verify the upload
# MAGIC Expected: 8 files, 987,739 transactions, 624 products, 63 stores, 73,617 returns.

# COMMAND ----------

SRC = "/Volumes/workspace/retail/raw/final_project_retail"
display(dbutils.fs.ls(f"{SRC}/transactions"))  # expect 8 files
print(spark.read.parquet(f"{SRC}/transactions/").count())  # expect 987,739
for f in ["products", "stores", "returns"]:
    print(f, spark.read.parquet(f"{SRC}/{f}.parquet").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1 · Configuration
# MAGIC Set the target schema and batch id, and check the session time zone is UTC.

# COMMAND ----------

from pyspark.sql import functions as F

SRC = "/Volumes/workspace/retail/raw/final_project_retail"
BRONZE = "workspace.retail_bronze"
BATCH_ID = "batch_001"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE}")
print(spark.conf.get("spark.sql.session.timeZone"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 · Read transactions and add metadata
# MAGIC Read all 8 quarterly files. Add `_ingest_timestamp`, `_source_file` (from `_metadata.file_path`) and `_batch_id`. Derive `year` and `month` from InvoiceDate for partitioning.

# COMMAND ----------

txns = (spark.read.parquet(f"{SRC}/transactions/")
        .withColumn("_ingest_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_id", F.lit(BATCH_ID))
        .withColumn("year", F.year("InvoiceDate"))
        .withColumn("month", F.month("InvoiceDate")))

display(txns.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3 · Write retail_bronze.transactions
# MAGIC Delta, append + mergeSchema, partitioned by year and month. All rows are kept, including bad ones. Run once only: re-running append would duplicate the data.

# COMMAND ----------

(txns.write
     .format("delta")
     .mode("append")
     .option("mergeSchema", "true")
     .partitionBy("year", "month")
     .saveAsTable(f"{BRONZE}.transactions"))

print("done")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4 · Write products, stores and returns
# MAGIC Same metadata columns, no partitioning. Duplicates are kept; deduplication happens in Silver.

# COMMAND ----------

for name in ["products", "stores", "returns"]:
    df = (spark.read.parquet(f"{SRC}/{name}.parquet")
          .withColumn("_ingest_timestamp", F.current_timestamp())
          .withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_batch_id", F.lit(BATCH_ID)))

    (df.write
       .format("delta")
       .mode("append")
       .option("mergeSchema", "true")
       .saveAsTable(f"{BRONZE}.{name}"))

    print("done:", name)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5 · Row counts → bronze_row_counts.png
# MAGIC Each table must match its source exactly, with one batch id.

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'transactions' AS table_name, COUNT(*) AS row_count, COUNT(DISTINCT _batch_id) AS batches FROM {BRONZE}.transactions
    UNION ALL SELECT 'products', COUNT(*), COUNT(DISTINCT _batch_id) FROM {BRONZE}.products
    UNION ALL SELECT 'stores',   COUNT(*), COUNT(DISTINCT _batch_id) FROM {BRONZE}.stores
    UNION ALL SELECT 'returns',  COUNT(*), COUNT(DISTINCT _batch_id) FROM {BRONZE}.returns
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6 · Schema → bronze_schema.png
# MAGIC Shows the three metadata columns and the year/month partitions.

# COMMAND ----------

display(spark.sql(f"DESCRIBE TABLE {BRONZE}.transactions"))