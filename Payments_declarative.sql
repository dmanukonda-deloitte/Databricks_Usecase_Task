-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Payments data quality with Lakeflow Declarative Pipelines
-- MAGIC
-- MAGIC

-- COMMAND ----------

-- MAGIC %md ## 1. Bronze: raw JSON as received

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze_payments_dqd
COMMENT 'Raw payment JSON, as received'
AS SELECT *, current_timestamp() AS _ingest_ts
FROM STREAM read_files(
  '/Workspace/Users/dmanukonda@deloitte.com/Databricks_Usecase_Task/payments_demo/',
  format => 'json',
  schemaHints => 'payment_id STRING, customer_id STRING, amount DOUBLE, currency STRING, payment_date STRING');

-- COMMAND ----------

-- MAGIC %md ## 2. Check every payment against the rules (nothing is dropped here)

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE payments_checked_dqd
COMMENT 'Every payment with the list of rules it failed (empty list = valid)'
AS SELECT *,
  filter(array(
    CASE WHEN payment_id IS NULL THEN 'null_payment_id' END,
    CASE WHEN customer_id IS NULL THEN 'null_customer_id' END,
    CASE WHEN amount IS NULL THEN 'null_amount' END,
    CASE WHEN amount < 0 THEN 'negative_amount' END,
    CASE WHEN try_to_date(payment_date, 'yyyy-MM-dd') IS NULL THEN 'invalid_date' END,
    CASE WHEN currency IS NULL OR currency NOT IN ('USD', 'EUR', 'GBP', 'INR', 'JPY') THEN 'invalid_currency' END
  ), x -> x IS NOT NULL) AS dq_errors
FROM STREAM bronze_payments_dqd;

-- COMMAND ----------

-- MAGIC %md ## 3. Split: clean payments go one way, bad payments go to quarantine

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE payments_clean_dqd
COMMENT 'Valid payments only, with dates converted'
AS SELECT payment_id, customer_id, amount, currency,
  to_date(payment_date, 'yyyy-MM-dd') AS payment_date
FROM STREAM payments_checked_dqd
WHERE size(dq_errors) = 0;

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE payments_quarantine_dqd
COMMENT 'Rejected payments with the rules they failed'
AS SELECT *, current_timestamp() AS quarantined_at
FROM STREAM payments_checked_dqd
WHERE size(dq_errors) > 0;

-- COMMAND ----------

-- MAGIC %md ## 4. Summary: how many records failed each rule

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW payments_dq_summary_dqd
COMMENT 'Number of rejected records per data-quality rule'
AS SELECT rule, count(*) AS rejected_records
FROM (SELECT explode(dq_errors) AS rule FROM payments_quarantine_dqd)
GROUP BY rule;