# Databricks notebook source
# MAGIC %md
# MAGIC # Tests
# MAGIC Unit tests, then a failure and recovery drill in a separate schema (autodoc_guard_test). Production tables are not touched.

# COMMAND ----------

import os, sys
dbutils.widgets.text("catalog", "your_catalog")
dbutils.widgets.text("schema", "autodoc_guard_test")
os.environ["AUTODOC_CATALOG"] = dbutils.widgets.get("catalog")
os.environ["AUTODOC_SCHEMA"] = dbutils.widgets.get("schema")
sys.path.insert(0, os.path.abspath("../src"))
assert os.environ["AUTODOC_SCHEMA"].endswith("_test"), "tests must run in a _test schema"

# COMMAND ----------

import json
from datetime import datetime, timezone
from autodoc_guard import config as C, errors, evaluate, explain, ops, pdfio, repair, risk
from autodoc_guard.process import process_source, quality, to_bronze
results = []
def test(name, ok):
    results.append((name, bool(ok))); print("PASS" if ok else "FAIL", name)

test("timeout is transient", errors.classify_error(TimeoutError("x")) == "TRANSIENT_TECHNICAL")
test("bad JSON is source data", errors.classify_error(ValueError("x")) == "SOURCE_DATA")
test("code bug is internal, not source data", errors.classify_error(AttributeError("x")) == "INTERNAL_ERROR")
calls = []
def flaky():
    calls.append(1)
    if len(calls) < 3: raise TimeoutError("t")
    return "ok"
test("transient error retried twice then succeeds", errors.with_retry(flaky, base_delay=0) == ("ok", 2))
pdf = pdfio.make_pdf(pdfio.report_lines({"report_id": "INS-1", "claim_amount": 10.5}))
test("PDF round trip", pdfio.parse_report_text(pdfio.pdf_text(pdf))["report_id"] == "INS-1")
test("truncated PDF is unreadable", pdfio.pdf_text(pdf[:140]) == "")
src, now = C.SOURCES["wo_events"], datetime.now(timezone.utc)
good = dict(event_id="EV-1", work_order_id="WO-1", vin="1" * 17, dealer_id="D1", event_type="OPENED", event_ts=now.isoformat(), labor_hours=1.0, parts_cost=2.0, odometer_km=100)
lines = [json.dumps(good), json.dumps(good), json.dumps({**good, "event_id": "EV-2", "labor_hours": "twelve"}), "{broken"]
rows = to_bronze("wo_events", src, [dict(path="/x/a.jsonl", batch_id="b", data=chr(10).join(lines).encode(), file_hash="h")], "r", now)
R = process_source("wo_events", src, rows, {}, list(good), now, "r")
test("every row is accounted for", quality(src, rows, R, now)[3] and len(rows) == 4 and len(R["quarantine"]) == 2)
bad = {**good, "odometer_km": None}
test("repair accepted when siblings agree", repair.check(bad, "MISSING_REQUIRED:odometer_km", {"odometer_km": 100}, [good])[0])
test("repair rejected when value differs (10 vs 100)", not repair.check(bad, "MISSING_REQUIRED:odometer_km", {"odometer_km": 10}, [good])[0])
test("repair rejected when it touches healthy fields", not repair.check(bad, "MISSING_REQUIRED:odometer_km", {"odometer_km": 100, "parts_cost": 1}, [good])[0])
test("repair refuses to guess N/A", not repair.check({**good, "labor_hours": "N/A"}, "TYPE_ERROR:labor_hours='N/A'", {"labor_hours": 0.5}, [good])[0])
test("AI answer with unknown IDs is rejected", not explain.grounded("WO-9999 failed", {"affected": ["WO-1034"]}))
try:
    ops._id("x' OR 1=1"); test("identifier guard", False)
except ValueError:
    test("identifier guard", True)
sw = evaluate.sweep(50)
test("higher threshold never raises recall", all(a["recall_score"] >= b["recall_score"] for a, b in zip(sw, sw[1:])))

# COMMAND ----------

# Drill: the Silver dependency breaks after Bronze has landed. The next run must resume the batch without duplicates.
import uuid
from autodoc_guard import generate, pipeline, store as S
S.ensure_tables(spark)
for name in S.DDL:      # clean start; the _test schema is asserted in the first cell
    spark.sql(f"TRUNCATE TABLE {S.T(name)}")
root = C.ROOT + "/drill_" + uuid.uuid4().hex[:6]
generate.generate_initial(root)
real = S.merge_new
def broken(*a, **k): raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] silver_events (simulated)")
S.merge_new = broken
try:
    first = pipeline.run_all(spark, root=root, build_gold=False)
finally:
    S.merge_new = real
test("broken dependency is FAILED and classified", all(a["status"] == "FAILED" and a["error_class"] == "DOWNSTREAM_DEPENDENCY" for a in first))
bronze = spark.table(S.T("bronze_raw")).count()
second = pipeline.run_all(spark, root=root, build_gold=False)
test("next run resumes every failed batch", len(second) == len(first) and all(a["status"] != "FAILED" for a in second))
test("no duplicate Bronze rows after recovery", spark.table(S.T("bronze_raw")).count() == bronze)
third = pipeline.run_all(spark, root=root, build_gold=False)
test("a further run does nothing", all(a["status"] == "SUCCESS_NOOP" for a in third))

# COMMAND ----------

# Approval path, without AI: dry run, refusal without a name, approval, and no double approval.
repair.propose(spark, use_ai=False)
ready = spark.sql(f"SELECT repair_id, record_id FROM {S.T('quarantine_repairs')} WHERE status = 'PROPOSED'").collect()
test("rules alone prove exactly the two fixable records", len(ready) == 2)
rid, rec_id = ready[0]
fixed = lambda: spark.sql(f"SELECT count(*) AS c FROM {S.T('silver_events')} WHERE repair_id IS NOT NULL").first().c
test("dry run changes nothing", repair.decide(spark, rid)["mode"] == "DRY_RUN" and fixed() == 0)
def refused(**k):
    try: repair.decide(spark, rid, **k)
    except ValueError: return True
    return False
test("approval without a name and note is refused", refused(approve=True) and fixed() == 0)
repair.decide(spark, rid, approve=True, decided_by="automated-test", note="test approval")
st = spark.sql(f"SELECT status FROM {S.T('quarantine')} WHERE record_id = :i", args={"i": rec_id}).first().status
test("approved record reaches Silver and leaves the queue", fixed() == 1 and st == "REPAIRED")
test("batches still reconcile after a repair", spark.sql(f"SELECT count_if(NOT reconciled) AS c FROM {S.T('v_reconciliation')}").first().c == 0)
test("a repair cannot be approved twice", refused(approve=True, decided_by="automated-test", note="again") and fixed() == 1)

# COMMAND ----------

failed = [n for n, ok in results if not ok]
print(f"{len(results) - len(failed)} of {len(results)} passed")
assert not failed, failed
dbutils.notebook.exit(f"{len(results)} of {len(results)} tests passed")
