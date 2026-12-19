"""Operator workflow. Every action defaults to DRY RUN; applying needs approve=True, a named
approver and a note. Nothing here deletes or edits source files, Bronze or quarantine rows."""
import json
import re
import uuid
from datetime import datetime, timezone

from . import gold, store as S


def _id(x):
    """Identifiers reach SQL text, so only plain ID characters are allowed."""
    if not re.fullmatch(r"[A-Za-z0-9_.:\-]+", str(x)):
        raise ValueError(f"invalid identifier: {x!r}")
    return x


def exceptions(spark, batch_id=None):
    w = f"WHERE batch_id = '{_id(batch_id)}'" if batch_id else ""
    return spark.sql(f"SELECT record_id, entity_id, reasons, source_path, status, batch_id FROM {S.T('quarantine')} {w} ORDER BY batch_id, record_id")


def evidence_for(spark, record_id):
    """Supporting evidence for one exception: raw payload, source file, hash."""
    return spark.sql(f"SELECT q.record_id, q.reasons, q.source_path, q.content_hash, q.payload AS raw_payload, q.quarantined_ts "
                     f"FROM {S.T('quarantine')} q WHERE q.record_id = '{_id(record_id)}'")


def _log(spark, batch_id, mode, who, note, detail):
    S.append(spark, "operator_actions", [dict(action_id=str(uuid.uuid4())[:8], run_id=None, batch_id=batch_id,
             action="release_batch", mode=mode, approved_by=who, note=note, ts=datetime.now(timezone.utc),
             detail=json.dumps(detail))])


def release_batch(spark, batch_id, approve=False, approved_by=None, note=""):
    """Accept a held batch's VALID records into Gold risk scoring. Quarantined rows stay OPEN in quarantine."""
    n_valid = spark.sql(f"SELECT count(*) c FROM {S.T('silver_events')} WHERE batch_id = '{_id(batch_id)}'").collect()[0].c
    n_q = spark.sql(f"SELECT count(*) c FROM {S.T('quarantine')} WHERE batch_id = '{_id(batch_id)}' AND status = 'OPEN'").collect()[0].c
    plan = {"batch": batch_id, "valid_records_entering_gold": n_valid, "quarantined_records_staying_open": n_q,
            "source_files_deleted": 0, "bronze_rows_changed": 0}
    if not approve:
        _log(spark, batch_id, "DRY_RUN", approved_by, note, plan)
        return {"mode": "DRY_RUN", "plan": plan, "to_apply": "release_batch(spark, batch_id, approve=True, approved_by='<name>', note='<why>')"}
    if not approved_by or not note:
        raise ValueError("approve=True requires approved_by and a note")
    _log(spark, batch_id, "APPLIED", approved_by, note, plan)
    gold.build(spark, "release-" + batch_id)
    return {"mode": "APPLIED", "plan": plan}


def trace(spark, event_id):
    """One record from original file through Silver into Gold."""
    b = spark.sql(f"SELECT 'bronze' AS layer, source_path, line_no, content_hash, ingest_ts, run_id FROM {S.T('bronze_raw')} WHERE record_id = '{_id(event_id)}'")
    s = spark.sql(f"SELECT 'silver' AS layer, source_path, CAST(NULL AS INT) AS line_no, content_hash, silver_ts AS ingest_ts, run_id FROM {S.T('silver_events')} WHERE event_id = '{_id(event_id)}'")
    g = spark.sql(f"""SELECT 'gold:risk' AS layer, concat('WO ', r.work_order_id, ' score=', cast(r.risk_score AS STRING), ' band=', r.risk_band) AS source_path,
        CAST(NULL AS INT) AS line_no, CAST(NULL AS STRING) AS content_hash, r.scored_ts AS ingest_ts, r.run_id
        FROM {S.T('gold_risk_scores')} r JOIN {S.T('silver_events')} e ON e.work_order_id = r.work_order_id WHERE e.event_id = '{_id(event_id)}'""")
    return b.unionByName(s).unionByName(g)
