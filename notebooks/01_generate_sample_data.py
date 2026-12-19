# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Generate sample data
# MAGIC Synthetic data only.
# MAGIC * **initial** - batches 001 to 003: normal, late, duplicate, malformed, truncated, new column, PDF reports
# MAGIC * **fault** - batch 004: a feed bug corrupts three work orders

# COMMAND ----------

import os, sys
dbutils.widgets.text("catalog", "your_catalog")
dbutils.widgets.text("schema", "autodoc_guard_prod")
os.environ["AUTODOC_CATALOG"] = dbutils.widgets.get("catalog")
os.environ["AUTODOC_SCHEMA"] = dbutils.widgets.get("schema")
sys.path.insert(0, os.path.abspath("../src"))
dbutils.widgets.dropdown("scenario", "initial", ["initial", "fault"])

# COMMAND ----------

from autodoc_guard import generate, store as S
S.ensure_tables(spark)
print(generate.generate_initial() if dbutils.widgets.get("scenario") == "initial" else generate.generate_fault())
