# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ### Incremental customer pipeline: Bronze → Silver 
# MAGIC ### → Gold (dedupe + SCD2)

# COMMAND ----------

# MAGIC %md ## 0. Settings and find the next file

# COMMAND ----------

# DBTITLE 1,Settings and find the next file
import os
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

CATALOG = "partner_demo_catalog"                    # existing catalog
SCHEMA = "default"                                  # existing schema you can write to
RAW_FOLDER = "/Volumes/partner_demo_catalog/default/raw/customers"   # folder with the batch CSVs

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE {SCHEMA}")

LOG = "demo_load_log"
BRONZE = "demo_bronze_customers"
SILVER = "demo_silver_customers"
REJECTED = "demo_rejected_customers"
GOLD = "demo_gold_dim_customer"

RUN_TIMESTAMP = spark.sql("SELECT current_timestamp() AS ts").first().ts    # time of this run

spark.sql(f"CREATE TABLE IF NOT EXISTS {LOG} (file_name STRING, run_timestamp TIMESTAMP) USING DELTA")

already_loaded = {r.file_name for r in spark.table(LOG).select("file_name").collect()}
available = sorted(f for f in os.listdir(RAW_FOLDER) if f.startswith("customers_batch") and f.endswith(".csv"))
new_files = [f for f in available if f not in already_loaded]

if not new_files:
    dbutils.notebook.exit("No new file to load")

NEW_FILE = new_files[0]                             # one file per run
print("Loading this run:", NEW_FILE)

# COMMAND ----------

# MAGIC %md ## 1. Bronze: ingest the file as received

# COMMAND ----------

# DBTITLE 1,Bronze: ingest the file as received
(spark.read.option("header", "true").csv(f"{RAW_FOLDER}/{NEW_FILE}")      # every column stays text
    .withColumn("_source_file", F.lit(NEW_FILE))
    .withColumn("_ingest_ts", F.current_timestamp())
    .write.mode("overwrite").saveAsTable(BRONZE))                     # truncate and load: bronze holds only this run's file

bronze_this_file = spark.table(BRONZE).filter(F.col("_source_file") == NEW_FILE)
print("bronze rows for this file:", bronze_this_file.count())
display(bronze_this_file.orderBy("_ingest_ts"))

# COMMAND ----------

# MAGIC %md ## 2. Silver: convert types, remove bad rows

# COMMAND ----------

EMAIL_RE = r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,}$"

typed = (spark.table(BRONZE).filter(F.col("_source_file") == NEW_FILE)
    .select(
        F.trim("customer_id").cast("int").alias("customer_id"),        # text -> int
        F.trim("full_name").alias("full_name"),
        F.lower(F.trim("email")).alias("email"),
        F.trim("phone").alias("phone"),
        F.trim("national_id").alias("national_id"),
        F.upper(F.trim("region")).alias("region"),
        F.trim("city").alias("city"),
        F.initcap(F.trim("tier")).alias("tier"),
        F.try_to_date(F.trim("change_date"), "yyyy-MM-dd").alias("change_date"),   # text -> date, bad -> null
        F.lit(NEW_FILE).alias("source_file"))
)

# First failed rule gives the reason; no reason = good row
reason = (F.when(F.col("customer_id").isNull(), "null_customer_id")
           .when(F.col("email").isNull() | ~F.col("email").rlike(EMAIL_RE), "invalid_email")
           .when(~F.col("tier").isin("Gold", "Silver", "Bronze"), "invalid_tier")
           .when(~F.col("region").isin("EMEA", "APAC", "AMER"), "invalid_region")
           .when(F.col("change_date").isNull(), "invalid_date"))

checked = typed.withColumn("reason", reason)

checked.filter("reason IS NOT NULL").write.mode("overwrite").saveAsTable(REJECTED)
checked.filter("reason IS NULL").drop("reason").write.mode("overwrite").saveAsTable(SILVER)

print("silver rows:", spark.table(SILVER).filter(F.col("source_file") == NEW_FILE).count(),
      "| rejected:", spark.table(REJECTED).filter(F.col("source_file") == NEW_FILE).count())
display(spark.table(REJECTED).filter(F.col("source_file") == NEW_FILE))

# COMMAND ----------

# MAGIC %md ## 3. Gold: remove duplicates

# COMMAND ----------

# DBTITLE 1,Gold: remove duplicates
silver_batch = spark.table(SILVER).filter(F.col("source_file") == NEW_FILE).drop("source_file")

# a) identical rows sent twice
# b) several versions of one customer in the same file: keep the latest change_date
w = Window.partitionBy("customer_id").orderBy(F.col("change_date").desc())
gold_batch = (silver_batch.dropDuplicates()
              .withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1").drop("_rn"))

print("rows after dedupe:", gold_batch.count())
display(gold_batch.orderBy("customer_id"))

# COMMAND ----------

# MAGIC %md ## 4. Gold: SCD Type 2 merge (history of each customer)

# COMMAND ----------

# DBTITLE 1,Gold: SCD2 merge
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD} (
  customer_id INT, full_name STRING, email STRING, phone STRING, national_id STRING,
  region STRING, city STRING, tier STRING, attr_hash STRING,
  valid_from DATE, valid_to DATE, is_current BOOLEAN) USING DELTA""")

ATTRS = ["full_name", "email", "phone", "national_id", "region", "city", "tier"]

def with_hash(df):
    """A fingerprint of the tracked attributes: changes when any of them changes."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in ATTRS]
    return df.withColumn("attr_hash", F.sha2(F.concat_ws("||", *parts), 256))

src = with_hash(gold_batch)
current = spark.table(GOLD).filter("is_current").select("customer_id", F.col("attr_hash").alias("cur_hash"))
joined = src.join(current, "customer_id", "left")

has_current = F.col("cur_hash").isNotNull()
changed = has_current & (F.col("cur_hash") != F.col("attr_hash"))

# Close the old version when something changed
close_rows = (joined.filter(changed)
    .select(F.col("customer_id").alias("merge_key"), "customer_id", *ATTRS, "attr_hash",
            F.col("change_date"), F.lit("close").alias("action")))

# Open a new version for new customers and for changed ones (merge_key null = always insert)
open_rows = (joined.filter(~has_current | changed)
    .select(F.lit(None).cast("int").alias("merge_key"), "customer_id", *ATTRS, "attr_hash",
            F.col("change_date"), F.lit("open").alias("action")))

(DeltaTable.forName(spark, GOLD).alias("t")
    .merge(close_rows.unionByName(open_rows).alias("s"),
           "t.customer_id = s.merge_key AND t.is_current = true")
    .whenMatchedUpdate(condition="s.action = 'close'",
                       set={"is_current": "false", "valid_to": "s.change_date"})
    .whenNotMatchedInsert(condition="s.action = 'open'",
                          values={"customer_id": "s.customer_id", "full_name": "s.full_name",
                                  "email": "s.email", "phone": "s.phone", "national_id": "s.national_id",
                                  "region": "s.region", "city": "s.city", "tier": "s.tier",
                                  "attr_hash": "s.attr_hash", "valid_from": "s.change_date",
                                  "valid_to": "NULL", "is_current": "true"})
    .execute())

# Result of this MERGE: inserted = new customers + new versions; updated = old versions closed
# Latest MERGE (not just the latest entry: auto-compaction can add an OPTIMIZE right after it)
m = (spark.sql(f"DESCRIBE HISTORY {GOLD}").filter("operation = 'MERGE'")
     .orderBy(F.col("version").desc()).select("version", "operationMetrics").first())
metrics = m.operationMetrics
display(spark.createDataFrame(
    [(NEW_FILE, m.version, int(metrics.get("numSourceRows", 0)),
      int(metrics.get("numTargetRowsInserted", 0)), int(metrics.get("numTargetRowsUpdated", 0)))],
    "file STRING, gold_version LONG, source_rows INT, inserted_count INT, updated_count INT"))

# COMMAND ----------

# MAGIC %md ## 5. Mark the file as loaded, so the next run takes the next one

# COMMAND ----------

# DBTITLE 1,Mark the file as loaded
# Guard: re-running this cell for a file that is already logged must not log it twice
if spark.table(LOG).filter(F.col("file_name") == NEW_FILE).limit(1).count() > 0:
    print(NEW_FILE, "is already in the load log, not logged again")
else:
    (spark.createDataFrame([(NEW_FILE, RUN_TIMESTAMP)], "file_name STRING, run_timestamp TIMESTAMP")
        .write.mode("append").saveAsTable(LOG))
    print("loaded:", NEW_FILE, "| run_timestamp:", RUN_TIMESTAMP)
display(spark.table(LOG).orderBy("run_timestamp"))
display(spark.sql(f"SELECT customer_id, full_name, city, tier, valid_from, valid_to, is_current "
                  f"FROM {GOLD} ORDER BY customer_id, valid_from"))