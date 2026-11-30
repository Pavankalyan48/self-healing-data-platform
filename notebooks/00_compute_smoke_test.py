# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Compute + storage smoke test
# MAGIC Attach to **Serverless** first. If it isn't offered, attach to the single-node cluster.
# MAGIC Every cell should pass before you run `01_etl_pipeline.py`.

# COMMAND ----------
# 1. Compute is alive
import sys
print("Python", sys.version.split()[0], "| Spark", spark.version)
print("rows:", spark.range(1_000_000).count())

# COMMAND ----------
# 2. Unity Catalog is attached
display(spark.sql("SELECT current_metastore(), current_catalog(), current_user()"))

# COMMAND ----------
# 3. ADLS reachable through the external location
LAKE = "abfss://ecommerce-lake@selfhealdp1.dfs.core.windows.net"
display(dbutils.fs.ls(f"{LAKE}/raw-data/"))

# COMMAND ----------
# 4. Can read a raw CSV
orders = (spark.read.option("header", True).option("inferSchema", True)
          .csv(f"{LAKE}/raw-data/olist_orders_dataset.csv"))
print("orders rows:", orders.count())
orders.printSchema()

# COMMAND ----------
# 5. Can write + read a managed Delta table, then clean up
spark.range(10).write.mode("overwrite").saveAsTable("selfheal.ops._smoke_test")
assert spark.table("selfheal.ops._smoke_test").count() == 10
spark.sql("DROP TABLE selfheal.ops._smoke_test")
print("✅ compute, UC, ADLS read, Delta write all OK")
