"""One incident explanation grounded in measured evidence. AI via ai_query (one call);
deterministic fallback if the AI function fails or its answer mentions IDs not in the evidence."""
import json
import re
from datetime import datetime, timezone

from . import config as C, store as S


def build_evidence(spark, run_id=None):
    where = f"run_id = '{run_id}'" if run_id else "status = 'REVIEW_REQUIRED'"
    a = spark.sql(f"SELECT * FROM {S.T('run_audit')} WHERE {where} ORDER BY end_ts DESC LIMIT 1").collect()
    if not a:   # no incident: describe the latest real run
        a = spark.sql(f"SELECT * FROM {S.T('run_audit')} WHERE status NOT LIKE '%NOOP' ORDER BY end_ts DESC LIMIT 1").collect()
    a = a[0].asDict()
    b, sid = a["batch_id"], a["source_id"]
    codes = spark.sql(f"""SELECT split(r, ':')[0] AS code, count(*) AS n
        FROM (SELECT explode(split(reasons, '; ')) AS r FROM {S.T('quarantine')} WHERE batch_id = '{b}' AND source_id = '{sid}')
        GROUP BY 1 ORDER BY n DESC""").collect()
    wos = [r.entity_id for r in spark.sql(f"""SELECT DISTINCT entity_id FROM {S.T('quarantine')}
        WHERE batch_id = '{b}' AND source_id = '{sid}' AND entity_id IS NOT NULL ORDER BY 1 LIMIT 20""").collect()]
    recs = [r.record_id for r in spark.sql(f"""SELECT record_id FROM {S.T('quarantine')}
        WHERE batch_id = '{b}' AND source_id = '{sid}' ORDER BY record_id LIMIT 12""").collect()]
    risk = [f"{r.work_order_id} (score {r.risk_score}, max_z {round(r.max_z, 1)})" for r in
            spark.sql(f"SELECT * FROM {S.T('gold_risk_scores')} WHERE flagged ORDER BY max_z DESC LIMIT 6").collect()]
    fails = [f"{r.check_name}={r.value}" for r in spark.sql(f"""SELECT * FROM {S.T('v_quality_checks')}
        WHERE run_id = '{a['run_id']}' AND batch_id = '{b}' AND source_id = '{sid}' AND status IN ('FAIL', 'WARN')""").collect()]
    return {"run_id": a["run_id"], "batch_id": b, "source_id": sid, "status": a["status"], "error_class": a["error_class"],
            "rows_in": a["rows_in"], "rows_silver": a["rows_silver"], "rows_duplicate": a["rows_duplicate"],
            "rows_late": a["rows_late"], "rows_quarantined": a["rows_quarantined"], "quarantine_pct": a["quarantine_pct"],
            "quarantine_limit_pct": C.QUARANTINE_PCT_LIMIT, "reconciliation_ok": a["reconciliation_ok"],
            "quarantine_reason_codes": {r.code: r.n for r in codes}, "affected_work_orders": wos,
            "sample_quarantined_record_ids": recs, "risk_flags_across_all_released_batches": risk, "checks_not_passing": fails}


def fallback_text(ev):
    held = ev["status"] == "REVIEW_REQUIRED"
    return (f"[deterministic fallback] Run {ev['run_id']} batch {ev['batch_id']} ({ev['source_id']}) finished with status "
            f"{ev['status']}. {ev['rows_quarantined']} of {ev['rows_in']} records ({ev['quarantine_pct']}%) were quarantined "
            f"(limit {ev['quarantine_limit_pct']}%); reason codes: {json.dumps(ev['quarantine_reason_codes'])}. "
            f"Affected work orders: {', '.join(ev['affected_work_orders']) or 'none'}. Reconciliation "
            f"{'passed' if ev['reconciliation_ok'] else 'FAILED'}. Safe next step: "
            + ("keep the batch on hold (its valid records stay out of Gold risk scoring), do not delete or overwrite the source file, "
               "ask the data owner to fix and resend the listed records, then review in the operator view with a dry run before approving."
               if held else "no action required; review quarantined records if any."))


def grounded(text, ev):
    blob = json.dumps(ev)
    ids = re.findall(r"WO-\d+|EV-\d+|INS-\d+|run-[\d-]+|batch_\d+", text)
    return all(i in blob for i in ids)


def explain(spark, run_id=None, model=C.AI_MODEL, use_ai=True):
    ev = build_evidence(spark, run_id)
    text, source, ok = fallback_text(ev), "FALLBACK", True
    if use_ai:
        prompt = ("You are a data pipeline incident assistant. Using ONLY the JSON evidence below, write at most 120 words: "
                  "what happened, which work orders / records are affected (copy IDs exactly), the cause category, and one safe "
                  "next step that never deletes or overwrites source data. If something is not in the evidence say unknown.\n"
                  "Evidence: " + json.dumps(ev))
        try:
            ai = S.ai(spark, model, prompt)
            if ai and grounded(ai, ev):
                text, source = ai.strip(), "AI"
            else:
                text = fallback_text(ev) + " (AI answer rejected: mentioned IDs not in evidence)"
        except Exception as e:  # noqa: BLE001
            text = fallback_text(ev) + f" (AI unavailable: {type(e).__name__}: {str(e)[:200]})"
    row = dict(run_id=ev["run_id"], batch_id=ev["batch_id"], created_ts=datetime.now(timezone.utc), source=source,
               model=model if source == "AI" else None, grounded=ok, evidence=json.dumps(ev), explanation=text)
    S.append(spark, "gold_incident_explanation", [row])
    return row
