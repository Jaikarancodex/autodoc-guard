"""Thin Spark/Delta layer: DDL, append, idempotent MERGE, additive schema evolution."""
from . import config as C

DDL = {
    "bronze_raw": "source_id STRING, source_path STRING, batch_id STRING, record_id STRING, line_no INT, "
                  "ingest_ts TIMESTAMP, content_hash STRING, file_hash STRING, run_id STRING, "
                  "payload_type STRING, byte_size BIGINT, payload STRING",
    "silver_events": "event_id STRING, work_order_id STRING, vin STRING, dealer_id STRING, event_type STRING, "
                     "event_ts TIMESTAMP, labor_hours DOUBLE, parts_cost DOUBLE, odometer_km BIGINT, "
                     "is_late BOOLEAN, lateness_hours DOUBLE, source_path STRING, batch_id STRING, "
                     "content_hash STRING, run_id STRING, silver_ts TIMESTAMP, repair_id STRING",
    "silver_reports": "report_id STRING, work_order_id STRING, vin STRING, inspection_date TIMESTAMP, "
                      "defect_code STRING, severity STRING, claim_amount DOUBLE, is_late BOOLEAN, "
                      "lateness_hours DOUBLE, source_path STRING, batch_id STRING, content_hash STRING, "
                      "run_id STRING, silver_ts TIMESTAMP",
    "quarantine": "source_id STRING, record_id STRING, entity_id STRING, source_path STRING, batch_id STRING, "
                  "content_hash STRING, reasons STRING, error_class STRING, payload STRING, run_id STRING, "
                  "quarantined_ts TIMESTAMP, status STRING",
    "duplicate_log": "source_id STRING, record_id STRING, entity_id STRING, batch_id STRING, source_path STRING, "
                     "first_seen_path STRING, content_hash STRING, run_id STRING, detected_ts TIMESTAMP",
    "run_audit": "run_id STRING, batch_id STRING, source_id STRING, start_ts TIMESTAMP, end_ts TIMESTAMP, "
                 "status STRING, rows_in BIGINT, rows_silver BIGINT, rows_duplicate BIGINT, rows_replayed BIGINT, "
                 "rows_late BIGINT, rows_quarantined BIGINT, quarantine_pct DOUBLE, reconciliation_ok BOOLEAN, "
                 "quality_results STRING, error_class STRING, retry_count INT, affected_output STRING, "
                 "schema_drift STRING, event_lag_min DOUBLE, message STRING",
    "operator_actions": "action_id STRING, run_id STRING, batch_id STRING, action STRING, mode STRING, "
                        "approved_by STRING, note STRING, ts TIMESTAMP, detail STRING",
    "gold_risk_scores": "work_order_id STRING, dealer_id STRING, labor_hours_total DOUBLE, parts_cost_total DOUBLE, "
                        "claim_amount_total DOUBLE, z_labor DOUBLE, z_parts DOUBLE, z_claim DOUBLE, max_z DOUBLE, "
                        "risk_score DOUBLE, risk_band STRING, flagged BOOLEAN, run_id STRING, scored_ts TIMESTAMP",
    "gold_risk_validation": "run_id STRING, scored_ts TIMESTAMP, injected_count INT, flagged_count INT, tp INT, "
                            "fp INT, fn INT, precision_score DOUBLE, recall_score DOUBLE, f1_score DOUBLE, threshold_z DOUBLE, details STRING",
    "gold_affected_work_orders": "work_order_id STRING, reason STRING, detail STRING, batch_id STRING, run_id STRING",
    "gold_incident_explanation": "run_id STRING, batch_id STRING, created_ts TIMESTAMP, source STRING, model STRING, "
                                 "grounded BOOLEAN, evidence STRING, explanation STRING",
    "quarantine_repairs": "repair_id STRING, source_id STRING, batch_id STRING, record_id STRING, entity_id STRING, "
                          "content_hash STRING, source_path STRING, reasons STRING, changes STRING, proposed_payload STRING, "
                          "rationale STRING, rule_check STRING, proposed_by STRING, status STRING, created_ts TIMESTAMP, "
                          "decided_by STRING, decided_ts TIMESTAMP, note STRING",
    "gold_document_index": "report_id STRING, work_order_id STRING, source_path STRING, content_hash STRING, "
                           "document_text STRING, embedding ARRAY<FLOAT>, model STRING, indexed_ts TIMESTAMP",
    "gold_risk_threshold_sweep": "threshold_z DOUBLE, precision_score DOUBLE, recall_score DOUBLE, f1_score DOUBLE, "
                                 "simulations INT, is_active BOOLEAN, scored_ts TIMESTAMP",
    "error_playbook": "error_class STRING, examples STRING, expected_response STRING, retry STRING, "
                      "quarantine STRING, operator_review STRING",
}

VIEWS = {
    "v_pipeline_health": "SELECT run_id, batch_id, source_id, status, error_class, rows_in, rows_silver, "
        "rows_duplicate, rows_replayed, rows_late, rows_quarantined, quarantine_pct, reconciliation_ok, "
        "event_lag_min, retry_count, affected_output, start_ts, end_ts, "
        "timestampdiff(MINUTE, end_ts, current_timestamp()) AS minutes_since_run FROM {fq}.run_audit",
    "v_quality_checks": "SELECT a.run_id, a.batch_id, a.source_id, c.name AS check_name, c.status, c.value, c.threshold "
        "FROM {fq}.run_audit a LATERAL VIEW explode(from_json(a.quality_results, "
        "'array<struct<name:string,status:string,value:string,threshold:string>>')) t AS c",
    "v_freshness": "SELECT source_id, max(end_ts) AS last_run_ts, "
        "timestampdiff(MINUTE, max(end_ts), current_timestamp()) AS minutes_since_last_run, "
        "max_by(status, end_ts) AS last_status FROM {fq}.run_audit GROUP BY source_id",
    "v_held_batches": "SELECT a.batch_id, max(a.end_ts) AS held_since, max(a.quarantine_pct) AS quarantine_pct "
        "FROM {fq}.run_audit a WHERE a.status = 'REVIEW_REQUIRED' GROUP BY a.batch_id "
        "HAVING max(a.end_ts) > coalesce((SELECT max(o.ts) FROM {fq}.operator_actions o WHERE o.batch_id = a.batch_id "
        "AND o.action = 'release_batch' AND o.mode = 'APPLIED'), TIMESTAMP'1970-01-01')",
    "v_reconciliation": "WITH b AS (SELECT source_id, batch_id, count(*) AS n FROM {fq}.bronze_raw GROUP BY ALL), "
        "s AS (SELECT 'wo_events' AS source_id, batch_id, count_if(repair_id IS NULL) AS n, count_if(repair_id IS NOT NULL) AS fixed "
        "FROM {fq}.silver_events GROUP BY ALL UNION ALL SELECT 'inspection_reports', batch_id, count(*), 0 FROM {fq}.silver_reports GROUP BY ALL), "
        "d AS (SELECT source_id, batch_id, count(*) AS n FROM {fq}.duplicate_log GROUP BY ALL), "
        "q AS (SELECT source_id, batch_id, count(*) AS n, count_if(status = 'OPEN') AS still_open FROM {fq}.quarantine GROUP BY ALL) "
        "SELECT b.source_id, b.batch_id, b.n AS bronze_rows, coalesce(s.n, 0) AS silver_rows, coalesce(d.n, 0) AS duplicate_rows, "
        "coalesce(q.n, 0) AS quarantined_rows, coalesce(s.fixed, 0) AS repaired_rows, coalesce(q.still_open, 0) AS open_rows, "
        "b.n = coalesce(s.n, 0) + coalesce(d.n, 0) + coalesce(q.n, 0) AS reconciled "
        "FROM b LEFT JOIN s USING (source_id, batch_id) LEFT JOIN d USING (source_id, batch_id) LEFT JOIN q USING (source_id, batch_id)",
    "v_open_exceptions": "SELECT q.batch_id, q.source_id, q.record_id, q.entity_id AS work_order_id, q.reasons, "
        "coalesce(r.status, 'NOT_TRIAGED') AS triage_status, r.changes AS proposed_change, r.rationale, r.repair_id, q.source_path "
        "FROM {fq}.quarantine q LEFT JOIN {fq}.quarantine_repairs r USING (source_id, record_id, content_hash) WHERE q.status = 'OPEN'",
    "v_kpi_summary": "SELECT (SELECT sum(bronze_rows) FROM {fq}.v_reconciliation) AS records_received, "
        "(SELECT round(100.0 * sum(silver_rows + repaired_rows) / sum(bronze_rows), 1) FROM {fq}.v_reconciliation) AS published_pct, "
        "(SELECT count(*) FROM {fq}.quarantine WHERE status = 'OPEN') AS open_exceptions, "
        "(SELECT count(*) FROM {fq}.quarantine WHERE status = 'REPAIRED') AS repaired_records, "
        "(SELECT count(*) FROM {fq}.v_held_batches) AS held_batches, "
        "(SELECT count_if(NOT reconciled) FROM {fq}.v_reconciliation) AS unreconciled_batches, "
        "(SELECT count(*) FROM {fq}.gold_risk_scores WHERE flagged) AS flagged_work_orders, "
        "(SELECT round(coalesce(sum(parts_cost_total), 0), 2) FROM {fq}.gold_risk_scores WHERE flagged) AS flagged_parts_cost",
}


def T(name):
    return f"{C.FQ}.{name}"


def ensure_tables(spark):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {C.FQ}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {C.FQ}.raw")
    for n, d in DDL.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {T(n)} ({d}) USING DELTA")
    for n, q in VIEWS.items():
        spark.sql(f"CREATE OR REPLACE VIEW {T(n)} AS " + q.format(fq=C.FQ))
    if spark.table(T("error_playbook")).count() == 0:
        from .errors import PLAYBOOK
        df(spark, [dict(zip(["error_class", "examples", "expected_response", "retry", "quarantine", "operator_review"], p))
                   for p in PLAYBOOK], "error_playbook").write.mode("append").saveAsTable(T("error_playbook"))


def columns(spark, table):
    return [f.name for f in spark.table(T(table)).schema.fields]


def df(spark, rows, table):
    schema = spark.table(T(table)).schema
    return spark.createDataFrame([tuple(r.get(f.name) for f in schema.fields) for r in rows], schema)


def append(spark, table, rows):
    if rows:
        df(spark, rows, table).write.mode("append").saveAsTable(T(table))


def merge_new(spark, table, rows, keys):
    """Idempotent publish: insert only rows whose key is not present yet."""
    if not rows:
        return
    df(spark, rows, table).createOrReplaceTempView("_stage")
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    spark.sql(f"MERGE INTO {T(table)} t USING _stage s ON {on} WHEN NOT MATCHED THEN INSERT *")


def evolve(spark, table, drift):
    """Additive-only schema evolution for new optional fields."""
    have = {c.lower() for c in columns(spark, table)}
    sql_t = {"bool": "BOOLEAN", "int": "BIGINT", "float": "DOUBLE", "str": "STRING"}
    added = []
    for name, pytype in drift.items():
        if name.lower() not in have:
            spark.sql(f"ALTER TABLE {T(table)} ADD COLUMNS ({name} {sql_t.get(pytype, 'STRING')})")
            added.append(name)
    return added


def known_files(spark, sid):
    rs = spark.sql(f"SELECT DISTINCT source_path, file_hash FROM {T('bronze_raw')} WHERE source_id = '{sid}'").collect()
    return {(r.source_path, r.file_hash) for r in rs}


def bronze_rows(spark, sid, batch):
    rs = spark.sql(f"SELECT * FROM {T('bronze_raw')} WHERE source_id = '{sid}' AND batch_id = '{batch}' "
                   f"ORDER BY source_path, line_no").collect()
    return [r.asDict() for r in rs]


def silver_index(spark, src):
    rs = spark.sql(f"SELECT {src['key']} AS k, content_hash, source_path FROM {T(src['silver'])}").collect()
    return {r.k: (r.content_hash, r.source_path) for r in rs}


def failed_batches(spark, sid):
    """Batches whose latest attempt FAILED. Their files are already in Bronze, so file discovery alone would miss them."""
    rs = spark.sql(f"SELECT batch_id, max_by(status, end_ts) AS st FROM {T('run_audit')} "
                   "WHERE source_id = :s AND batch_id <> '-' GROUP BY batch_id", args={"s": sid}).collect()
    return {r.batch_id for r in rs if r.st == "FAILED"}


def ai(spark, model, prompt):
    """One model call with bound parameters (no string escaping)."""
    return spark.sql("SELECT ai_query(:m, :p) AS r", args={"m": model, "p": prompt}).first().r
