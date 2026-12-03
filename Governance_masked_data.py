# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # PII governance from CSV files, without admin rights
# MAGIC
# MAGIC No groups or admin roles are needed. Access is controlled by a small table, `access_map`, that you own:
# MAGIC
# MAGIC | user_email | role | region |
# MAGIC |---|---|---|
# MAGIC | someone@company.com | `support` | `EMEA` (sees only EMEA rows, PII masked) |
# MAGIC | someone@company.com | `auditor` | `ALL` (sees all rows, PII masked) |
# MAGIC
# MAGIC Nobody sees clear-text PII.
# MAGIC
# MAGIC Anyone not in `access_map` sees no rows.
# MAGIC
# MAGIC **Before you run:** upload `customers.csv` and `access_map.csv` to a folder you can read, and edit
# MAGIC `access_map.csv` so the emails are real logins (you can test as yourself by adding your own email as `auditor`).
# MAGIC
# MAGIC **Test a role:** pick a value in the `Test as` widget at the top (`auditor (ALL)`, `support EMEA`, `support APAC` or `support AMER`), then **Run all**. Cell 13 sets your row in `access_map` and the last cell shows what that role sees.

# COMMAND ----------

# MAGIC %md ## 1. Settings

# COMMAND ----------

CATALOG = "partner_demo_catalog"     # existing catalog
SCHEMA = "default"                   # existing schema you can write to
CSV_FOLDER = "/Workspace/Users/<your-login-email>/governance_demo"   # where you uploaded the CSVs

CUSTOMERS = f"{CATALOG}.{SCHEMA}.customers"
ACCESS = f"{CATALOG}.{SCHEMA}.access_map"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE {SCHEMA}")

# COMMAND ----------

# MAGIC %md ## 2. Load the CSV files into tables

# COMMAND ----------

# DBTITLE 1,Load the CSV files into tables
# `customers` in this schema is another user's streaming table: write to your own _dm tables instead
CUSTOMERS = f"{CATALOG}.{SCHEMA}.customers_dm"
ACCESS = f"{CATALOG}.{SCHEMA}.access_map_dm"

customers_csv = (spark.read.option("header", "true").option("inferSchema", "true")
    .csv("/Workspace/Users/dmanukonda@deloitte.com/Databricks_Usecase_Task/governance_demo/customers.csv"))
customers_csv.write.mode("overwrite").saveAsTable(CUSTOMERS)

access_csv = (spark.read.option("header", "true")
    .csv("/Workspace/Users/dmanukonda@deloitte.com/Databricks_Usecase_Task/governance_demo/access_map.csv"))
access_csv.write.mode("overwrite").saveAsTable(ACCESS)

# Show the rows loaded from the CSV files. Reading the customers table itself would go through the
# row filter and column masks from an earlier run, and your access row isn't set until Cell 13.
print(f"Loaded {customers_csv.count()} rows into {CUSTOMERS} and {access_csv.count()} rows into {ACCESS}")
display(customers_csv)
display(access_csv)

# COMMAND ----------

# MAGIC %md ## 3. Functions: who can see clear-text PII, and which rows each user can see

# COMMAND ----------

# DBTITLE 1,Create policy functions
# Nobody sees clear-text PII: auditors and support both see masked values.
# (To give a role clear text later, return EXISTS(... a.role = '<role>') here instead of FALSE.)
spark.sql("""
CREATE OR REPLACE FUNCTION can_see_clear() RETURNS BOOLEAN
RETURN FALSE
""")

# Row filter: support sees only its own region; auditors see every row; others see nothing
spark.sql(f"""
CREATE OR REPLACE FUNCTION region_filter_csv(row_region STRING) RETURN EXISTS (
    SELECT 1 FROM {ACCESS} a
    WHERE a.user_email = current_user()
      AND (a.role = 'auditor' OR (a.role = 'support' AND a.region = row_region)))
""")

# Column masks
spark.sql("""
CREATE OR REPLACE FUNCTION mask_name_csv(v STRING) RETURN
    CASE WHEN can_see_clear() THEN v ELSE '*****' END
""")
spark.sql("""
CREATE OR REPLACE FUNCTION mask_email_csv(v STRING) RETURN
    CASE WHEN can_see_clear() THEN v ELSE concat('***@', split_part(v, '@', 2)) END
""")
spark.sql("""
CREATE OR REPLACE FUNCTION mask_phone(v STRING) RETURN
    CASE WHEN can_see_clear() THEN v ELSE concat('***-***-', right(v, 4)) END
""")
spark.sql("""
CREATE OR REPLACE FUNCTION mask_national_id(v STRING) RETURN
    CASE WHEN can_see_clear() THEN v ELSE concat('*****', right(v, 4)) END
""")

# COMMAND ----------

# MAGIC %md ## 4. Attach the policies to the customers table

# COMMAND ----------

# DBTITLE 1,Attach row filter and column masks
spark.sql(f"ALTER TABLE {CUSTOMERS} SET ROW FILTER region_filter_csv ON (region)")
spark.sql(f"ALTER TABLE {CUSTOMERS} ALTER COLUMN full_name SET MASK mask_name_csv")
spark.sql(f"ALTER TABLE {CUSTOMERS} ALTER COLUMN email SET MASK mask_email_csv")
spark.sql(f"ALTER TABLE {CUSTOMERS} ALTER COLUMN phone SET MASK mask_phone")
spark.sql(f"ALTER TABLE {CUSTOMERS} ALTER COLUMN national_id SET MASK mask_national_id")
print("Policies attached to", CUSTOMERS)

# COMMAND ----------

# MAGIC %md ## 5. Check what the current user sees

# COMMAND ----------

me = spark.sql("SELECT current_user()").first()[0]
print("Logged in as:", me)
print("Rows in access_map for you:")
display(spark.sql(f"SELECT * FROM {ACCESS} WHERE user_email = current_user()"))

display(spark.sql(f"SELECT * FROM {CUSTOMERS} ORDER BY customer_id"))

# COMMAND ----------

# MAGIC %md ## 6. Give someone access later (no admin needed)
# MAGIC
# MAGIC Add a row to `access_map`. Policies take effect immediately.

# COMMAND ----------

# DBTITLE 1,Set your role from the widget
# Your access row comes from the "Test as" widget at the top. It only offers valid pairs:
# auditor (all rows, masked) or support for one region (that region only, masked).
ACCESS_CHOICES = {
    "auditor (ALL)": ("auditor", "ALL"),
    "support EMEA":  ("support", "EMEA"),
    "support APAC":  ("support", "APAC"),
    "support AMER":  ("support", "AMER"),
}
role, region = ACCESS_CHOICES[dbutils.widgets.get("access")]

# One statement: keep exactly one row for you, with the chosen role and region
spark.sql(f"""
MERGE INTO {ACCESS} t
USING (SELECT current_user() AS user_email, :role AS role, :region AS region) s
ON t.user_email = s.user_email AND t.role = s.role AND t.region = s.region
WHEN NOT MATCHED THEN INSERT (user_email, role, region) VALUES (s.user_email, s.role, s.region)
WHEN NOT MATCHED BY SOURCE AND t.user_email = current_user() THEN DELETE
""", args={"role": role, "region": region})
print(f"Your access: role={role}, region={region}")

# spark.sql(f"INSERT INTO {ACCESS} VALUES ('new.person@yourcompany.com', 'support', 'APAC')")

# COMMAND ----------

# DBTITLE 1,What you see with the selected role
# What you see with the role chosen in the widgets (policies apply at query time)
display(spark.sql(f"SELECT * FROM {ACCESS} WHERE user_email = current_user()"))
display(spark.sql(f"SELECT * FROM {CUSTOMERS} ORDER BY customer_id"))

# COMMAND ----------

# MAGIC %md ## Limits to know
# MAGIC - `access_map` is only as safe as its write permissions: anyone who can edit it can grant themselves access. Keep it owned by you and don't grant write access to others.
# MAGIC - This replaces group-based access. Real groups are better once an admin can set them up.
# MAGIC - Table owners may bypass row filters depending on workspace settings. Test with a second account, or with a support or auditor email in `access_map`.