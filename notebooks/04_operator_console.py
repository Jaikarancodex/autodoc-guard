# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Operator console
# MAGIC 1. Choose an **action** and a **target** (record, repair, batch, or a search question).
# MAGIC 2. Run all. Dry runs change nothing.
# MAGIC 3. Approving, rejecting or releasing needs your **name** and a **note**; both are stored in operator_actions.
# MAGIC 
# MAGIC | Action | Target |
# MAGIC |---|---|
# MAGIC | list_exceptions | (empty) |
# MAGIC | view_evidence | record id, e.g. EV-00046 |
# MAGIC | trace_record | event id |
# MAGIC | search_documents | a question in plain words |
# MAGIC | dry_run / approve / reject repair | repair id, e.g. RP-1a2b3c4d |
# MAGIC | dry_run / release batch | batch id, e.g. batch_004 |

# COMMAND ----------

import os, sys
dbutils.widgets.text("catalog", "your_catalog")
dbutils.widgets.text("schema", "autodoc_guard_prod")
os.environ["AUTODOC_CATALOG"] = dbutils.widgets.get("catalog")
os.environ["AUTODOC_SCHEMA"] = dbutils.widgets.get("schema")
sys.path.insert(0, os.path.abspath("../src"))
dbutils.widgets.dropdown("action", "list_exceptions", ["list_exceptions", "view_evidence", "trace_record", "search_documents",
    "dry_run_repair", "approve_repair", "reject_repair", "dry_run_release", "release_batch"])
dbutils.widgets.text("target", "")
dbutils.widgets.text("your_name", "")
dbutils.widgets.text("note", "")

# COMMAND ----------

import json
from autodoc_guard import docindex, ops, repair, store as S
action, target, who, note = (dbutils.widgets.get(k).strip() for k in ("action", "target", "your_name", "note"))
if action == "list_exceptions":
    display(spark.table(S.T("v_open_exceptions")).orderBy("batch_id", "record_id"))
elif action == "view_evidence":
    display(ops.evidence_for(spark, target))
elif action == "trace_record":
    display(ops.trace(spark, target))
elif action == "search_documents":
    display(docindex.search(spark, target or "high severity defect with a large claim"))
elif action.endswith("repair"):
    print(json.dumps(repair.decide(spark, target, approve=action == "approve_repair", reject=action == "reject_repair", decided_by=who, note=note), indent=2))
else:
    print(json.dumps(ops.release_batch(spark, target, approve=action == "release_batch", approved_by=who, note=note), indent=2))
