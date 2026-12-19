# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Ingest and publish
# MAGIC Bronze, validation, Silver, audit, Gold. Picks up new files and any batch whose last attempt failed. The task fails if a batch fails, so the job shows it.

# COMMAND ----------

import os, sys
dbutils.widgets.text("catalog", "your_catalog")
dbutils.widgets.text("schema", "autodoc_guard_prod")
os.environ["AUTODOC_CATALOG"] = dbutils.widgets.get("catalog")
os.environ["AUTODOC_SCHEMA"] = dbutils.widgets.get("schema")
sys.path.insert(0, os.path.abspath("../src"))
dbutils.widgets.text("replay_batches", "", "Replay batches (comma separated)")

# COMMAND ----------

import json
from autodoc_guard import pipeline
replay = [b.strip() for b in dbutils.widgets.get("replay_batches").split(",") if b.strip()]
audit = pipeline.run_all(spark, force_batches=replay)
for a in audit:      # structured log, one JSON line per source and batch
    print(json.dumps({k: a[k] for k in ("run_id", "source_id", "batch_id", "status", "rows_in", "rows_silver", "rows_duplicate",
                                        "rows_replayed", "rows_late", "rows_quarantined", "reconciliation_ok", "error_class", "retry_count", "message")}))
failed = [a for a in audit if a["status"] == "FAILED"]
if failed:
    raise RuntimeError("Failed batches: " + ", ".join(f"{a['source_id']}/{a['batch_id']} ({a['error_class']})" for a in failed))

# COMMAND ----------

from autodoc_guard import store as S
display(spark.table(S.T("v_reconciliation")).orderBy("source_id", "batch_id"))
