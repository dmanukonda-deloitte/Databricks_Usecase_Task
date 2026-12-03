# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Make queries quick with OPTIMIZE and Z-ORDER
# MAGIC

# COMMAND ----------

import time
from pyspark.sql import functions as F

CATALOG = "partner_demo_catalog"
SCHEMA = "default"
json_path = "/tmp/transactions_json"
table_name = "transactions_delta"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE {SCHEMA}")
print("Using", CATALOG + "." + SCHEMA)

# COMMAND ----------

# Make the JSON data: 2 million rows, customer 1 has 15%
json_path = f"/Volumes/{CATALOG}/{SCHEMA}/raw/transactions_json"
tx = spark.range(0, 2000000).select(
    F.col("id").alias("txn_id"),
    F.when(F.rand(1) < 0.15, 1).otherwise((F.rand(2) * 1000).cast("long") + 2).alias("customer_id"),
    F.date_add(F.lit("2025-01-01"), (F.rand(3) * 365).cast("int")).alias("txn_date"),
    F.round(F.rand(4) * 200, 2).alias("amount"),
)
tx.repartition(500).write.mode("overwrite").json(json_path)
print("JSON written")

# COMMAND ----------

# Load into a Delta table with 500 small files
(spark.read.json(json_path)
    .repartition(500)
    .write.format("delta").mode("overwrite").saveAsTable(table_name))

def show_files():
    d = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
    print("Files:", d["numFiles"], "| average size (KB):", round(d["sizeInBytes"] / d["numFiles"] / 1024, 1))

show_files()

# COMMAND ----------

# Small customer table for the join
customers = spark.range(1, 1001).select(
    F.col("id").alias("customer_id"),
    F.when(F.col("id") % 2 == 0, "Retail").otherwise("Business").alias("segment"),
)
customers.write.mode("overwrite").saveAsTable("customers_small")

# COMMAND ----------

# Timing helper and the queries
def time_it(label, fn):
    t0 = time.time()
    n = fn()
    print(f"{label}: result {n} in {round(time.time() - t0, 2)} s")

def run_queries():
    t = spark.table(table_name)
    c = spark.table("customers_small")
    time_it("Filter customer 1", lambda: t.filter("customer_id = 1").count())
    time_it("Filter customer 500, June 2025",
            lambda: t.filter("customer_id = 500 AND txn_date BETWEEN '2025-06-01' AND '2025-06-30'").count())
    time_it("Join + group by segment",
            lambda: t.join(c, "customer_id").groupBy("segment").agg(F.sum("amount")).count())

# COMMAND ----------

# Before OPTIMIZE
run_queries()

# COMMAND ----------

# OPTIMIZE joins the small files together. ZORDER BY puts rows for the same customer and date close together.
display(spark.sql(f"OPTIMIZE {table_name} ZORDER BY (customer_id, txn_date)"))
show_files()

# COMMAND ----------

# After OPTIMIZE
run_queries()

# COMMAND ----------

# Notes:
# - The customer 500 + June filter should get much faster: Delta skips files that cannot match.
# - Customer 1 is 15% of every file, so the customer 1 filter can't skip much. It improves less.
# - Run the cell twice to see the timings settle.