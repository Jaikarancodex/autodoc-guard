"""Gold: risk scores, validation vs injected anomalies, affected work orders.
Held batches (REVIEW_REQUIRED, not yet released by an operator) are excluded from risk scoring."""
import json
import os
from datetime import datetime, timezone

from . import config as C, risk, store as S


def held_batches(spark):
    return [r.batch_id for r in spark.table(S.T("v_held_batches")).collect()]


def _truth():
    p = f"{C.ROOT}/ground_truth/manifest.json"
    return json.load(open(p))["injected_anomaly_work_orders"] if os.path.exists(p) else []


def build(spark, run_id):
    now = datetime.now(timezone.utc)
    held = ",".join(f"'{b}'" for b in held_batches(spark)) or "'__none__'"
    rows = spark.sql(f"""
        WITH ev AS (SELECT work_order_id, max(dealer_id) AS dealer_id, sum(labor_hours) AS labor, sum(parts_cost) AS parts
                    FROM {S.T('silver_events')} WHERE batch_id NOT IN ({held}) GROUP BY work_order_id),
             rp AS (SELECT work_order_id, sum(claim_amount) AS claim
                    FROM {S.T('silver_reports')} WHERE batch_id NOT IN ({held}) GROUP BY work_order_id)
        SELECT ev.work_order_id, ev.dealer_id, ev.labor, ev.parts, rp.claim
        FROM ev LEFT JOIN rp ON ev.work_order_id = rp.work_order_id""").collect()
    scored = risk.score([r.asDict() for r in rows])
    for s in scored:
        s.update(run_id=run_id, scored_ts=now)
    S.df(spark, scored, "gold_risk_scores").write.mode("overwrite").saveAsTable(S.T("gold_risk_scores"))
    truth = _truth()
    if truth and scored:
        v = risk.validate(scored, truth)
        v["precision_score"], v["recall_score"], v["f1_score"] = v.pop("precision"), v.pop("recall"), v.pop("f1")
        v.update(run_id=run_id, scored_ts=now, threshold_z=C.Z_FLAG,
                 details=json.dumps({"missed": v.pop("missed"), "false_alarms": v.pop("false_alarms"), "held_batches_excluded": held}))
        S.append(spark, "gold_risk_validation", [v])
    spark.sql(f"""
        INSERT OVERWRITE TABLE {S.T('gold_affected_work_orders')}
        SELECT entity_id, 'QUARANTINED', reasons, batch_id, run_id FROM {S.T('quarantine')} WHERE status = 'OPEN' AND entity_id IS NOT NULL
        UNION ALL SELECT work_order_id, 'LATE_ARRIVAL', concat('lateness_hours=', cast(round(lateness_hours, 1) AS STRING)), batch_id, run_id
                  FROM {S.T('silver_events')} WHERE is_late
        UNION ALL SELECT entity_id, 'DUPLICATE_DELIVERY', concat('first seen in ', first_seen_path), batch_id, run_id
                  FROM {S.T('duplicate_log')} WHERE entity_id IS NOT NULL
        UNION ALL SELECT work_order_id, 'RISK_FLAG', concat('score=', cast(risk_score AS STRING), ' max_z=', cast(round(max_z, 1) AS STRING)),
                  CAST(NULL AS STRING), run_id FROM {S.T('gold_risk_scores')} WHERE flagged""")
