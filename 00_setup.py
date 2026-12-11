# Databricks notebook source
# MAGIC %md
# MAGIC # Course setup: Tagus Coffee Co.
# MAGIC
# MAGIC Run this notebook once (**Run all**). It creates:
# MAGIC
# MAGIC | Object | Name |
# MAGIC | --- | --- |
# MAGIC | Catalog | `tagus` |
# MAGIC | Schemas | `tagus.raw`, `tagus.bronze`, `tagus.silver`, `tagus.gold`, `tagus.sandbox` (practice, Sections 4 to 7) |
# MAGIC | Volumes | `tagus.raw.landing` (the raw files), `tagus.raw.checkpoints` |
# MAGIC | Data | 60 days of Tagus Coffee files in `/Volumes/tagus/raw/landing/` |
# MAGIC
# MAGIC Running it again is safe: nothing is created twice and existing files are kept.

# COMMAND ----------

dbutils.widgets.text("catalog", "tagus", "Catalog")
dbutils.widgets.text("start_date", "2026-01-01", "First day of data")
dbutils.widgets.text("days", "60", "Days to generate")

catalog = dbutils.widgets.get("catalog")
start_date = dbutils.widgets.get("start_date")
days = int(dbutils.widgets.get("days"))

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
except Exception as e:
    raise RuntimeError(
        f"Could not create catalog '{catalog}'. If your workspace doesn't let you "
        "create catalogs, set the 'catalog' widget to one you can use (for example "
        "'workspace') and run again. Remember to use that name in the course code."
    ) from e

for schema in ["raw", "bronze", "silver", "gold", "sandbox"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.raw.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.raw.checkpoints")

# COMMAND ----------

import os
from generate_tagus_data import backfill   # the generator lives next to this notebook

base = f"/Volumes/{catalog}/raw/landing"
if os.path.exists(f"{base}/_start_date.txt"):
    print(f"Data already in {base}: nothing to generate.")
else:
    backfill(base, start=start_date, days=days)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check
# MAGIC You should see 64,010 order records (653 of them are exact duplicates, on purpose: they get cleaned in Section 7).

# COMMAND ----------

display(spark.sql(f"""
    SELECT count(*) AS order_records
    FROM read_files('{base}/orders/', format => 'json')
"""))
