"""Orchestration: Bronze -> Silver (+quarantine, duplicate log) -> audit -> Gold.
Incremental: only files not yet in Bronze are ingested. Idempotent: Silver/quarantine are
MERGE-published on stable keys, Bronze skips known (path, hash). Replay is a no-op."""
import json
from datetime import datetime, timezone

from . import config as C, gold, store as S
from .errors import classify_error, with_retry
from .process import discover, process_source, quality, status_of, to_bronze

QKEYS = ["source_id", "record_id", "content_hash"]
DKEYS = ["source_id", "record_id", "source_path", "content_hash"]


def _now():
    return datetime.now(timezone.utc)


def _audit(run_id, batch, sid, start, **kw):
    base = dict(run_id=run_id, batch_id=batch, source_id=sid, start_ts=start, end_ts=_now(), status=None,
                rows_in=0, rows_silver=0, rows_duplicate=0, rows_replayed=0, rows_late=0, rows_quarantined=0,
                quarantine_pct=0.0, reconciliation_ok=True, quality_results="[]", error_class=None,
                retry_count=0, affected_output=None, schema_drift=None, event_lag_min=None, message=None)
    base.update(kw)
    return base


def _commit(spark, sid, src, batch, files, run_id):
    """One batch of one source. Safe to retry: every write is idempotent."""
    now = _now()
    known = S.known_files(spark, sid)
    fresh = [f for f in files if f["batch_id"] == batch and (f["path"], f["file_hash"]) not in known]
    S.append(spark, "bronze_raw", to_bronze(sid, src, fresh, run_id, now))
    rows = S.bronze_rows(spark, sid, batch)
    R = process_source(sid, src, rows, S.silver_index(spark, src), S.columns(spark, src["silver"]), now, run_id)
    added = S.evolve(spark, src["silver"], R["drift"]) if R["drift"] else []
    S.merge_new(spark, src["silver"], R["valid"], [src["key"]])
    S.merge_new(spark, "quarantine", R["quarantine"], QKEYS)
    S.merge_new(spark, "duplicate_log", R["dups"], DKEYS)
    return rows, R, added, now


def run_all(spark, root=C.ROOT, force_batches=None, build_gold=True):
    """Process every new batch of every configured source. force_batches=['batch_001'] replays
    those batches from Bronze (proves idempotency). Returns the audit rows written."""
    S.ensure_tables(spark)
    run_id = "run-" + _now().strftime("%Y%m%d-%H%M%S")
    out = []
    for sid, src in C.SOURCES.items():
        files = discover(src, S.known_files(spark, sid), root)
        todo = sorted({f["batch_id"] for f in files} | set(force_batches or []) | S.failed_batches(spark, sid))
        if not todo:
            out.append(_audit(run_id, "-", sid, _now(), status="SUCCESS_NOOP", message="no new files"))
            S.append(spark, "run_audit", out[-1:])
            continue
        for batch in todo:
            t0 = _now()
            try:
                (rows, R, added, now), retries = with_retry(lambda: _commit(spark, sid, src, batch, files, run_id))
                checks, qp, lag, ok = quality(src, rows, R, now)
                st = status_of(checks, len(R["quarantine"]), len(R["dups"]), R["late"])
                out.append(_audit(
                    run_id, batch, sid, t0, status=st, rows_in=len(rows), rows_silver=len(R["valid"]),
                    rows_duplicate=len(R["dups"]), rows_replayed=R["replayed"], rows_late=R["late"],
                    rows_quarantined=len(R["quarantine"]), quarantine_pct=qp, reconciliation_ok=ok,
                    quality_results=json.dumps(checks), retry_count=retries,
                    error_class="SOURCE_DATA" if R["quarantine"] else None,
                    affected_output=f"{S.T(src['silver'])}, {S.T('quarantine')}" + (", gold held" if st == "REVIEW_REQUIRED" else ""),
                    schema_drift=json.dumps({"added_columns": added, "drift": R["drift"]}) if R["drift"] else None,
                    event_lag_min=lag,
                    message="held for operator review: quarantine above limit" if st == "REVIEW_REQUIRED" else None))
            except Exception as e:  # noqa: BLE001
                out.append(_audit(run_id, batch, sid, t0, status="FAILED", error_class=classify_error(e),
                                  retry_count=getattr(e, "retry_count", 0), message=str(e)[:500],
                                  affected_output=S.T(src["silver"])))
            S.append(spark, "run_audit", out[-1:])     # durable even if a later batch crashes
    if build_gold:
        gold.build(spark, run_id)
    return out
