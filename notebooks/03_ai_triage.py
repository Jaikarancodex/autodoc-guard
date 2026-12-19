# Databricks notebook source
# MAGIC %md
# MAGIC # 03 AI triage
# MAGIC Indexes documents, stress-tests the risk threshold, proposes evidence-checked repairs and explains the latest incident. Writes proposals only; nothing is applied here.

# COMMAND ----------

import os, sys
dbutils.widgets.text("catalog", "your_catalog")
dbutils.widgets.text("schema", "autodoc_guard_prod")
os.environ["AUTODOC_CATALOG"] = dbutils.widgets.get("catalog")
os.environ["AUTODOC_SCHEMA"] = dbutils.widgets.get("schema")
sys.path.insert(0, os.path.abspath("../src"))

# COMMAND ----------

from autodoc_guard import docindex, evaluate, explain, repair, store as S
print("documents indexed:", docindex.build(spark))
for r in evaluate.publish(spark):
    print(r)

# COMMAND ----------

repair.propose(spark)
display(spark.sql(f"SELECT repair_id, record_id, reasons, changes, rationale, rule_check, proposed_by, status FROM {S.T('quarantine_repairs')} ORDER BY status DESC, record_id"))

# COMMAND ----------

ev = explain.build_evidence(spark)
done = spark.sql(f"SELECT count(*) AS c FROM {S.T('gold_incident_explanation')} WHERE run_id = :r AND source = 'AI'", args={"r": ev["run_id"]}).first().c
if done:
    print("latest incident already explained:", ev["run_id"])
else:
    row = explain.explain(spark)
    print(row["source"], row["model"]); print(row["explanation"])
