"""Reusable, source-agnostic ingest + validate logic (pure Python, unit-tested).
Everything source-specific comes from config.SOURCES."""
import json
import os

from . import config as C
from .pdfio import parse_report_text, pdf_text
from .validate import sha, validate_event, validate_report


def discover(src, known, root=C.ROOT):
    """New (or changed) files not yet in Bronze. known = {(path, file_hash)}."""
    base, out = os.path.join(root, src["subdir"]), []
    if not os.path.isdir(base):
        return out
    for b in sorted(os.listdir(base)):
        d = os.path.join(base, b)
        if not os.path.isdir(d):
            continue
        for f in sorted(os.listdir(d)):
            if f.endswith(src["suffix"]):
                p = os.path.join(d, f)
                with open(p, "rb") as fh:
                    data = fh.read()
                fh_ = sha(data)
                if (p, fh_) not in known:
                    out.append({"path": p, "batch_id": b, "data": data, "file_hash": fh_})
    return out


def to_bronze(sid, src, files, run_id, now):
    """Raw evidence rows: source path, batch, record id, ingest time, content hash."""
    rows = []
    for f in files:
        name = os.path.basename(f["path"])
        common = dict(source_id=sid, source_path=f["path"], batch_id=f["batch_id"], ingest_ts=now,
                      file_hash=f["file_hash"], run_id=run_id, byte_size=len(f["data"]))
        if src["kind"] == "json":
            for n, line in enumerate(f["data"].decode("utf-8").splitlines(), 1):
                if not line.strip():
                    continue
                try:
                    rid = str(json.loads(line)[src["key"]])
                except Exception:  # noqa: BLE001
                    rid = f"{name}:L{n}"
                rows.append({**common, "record_id": rid, "line_no": n, "content_hash": sha(line),
                             "payload_type": "json", "payload": line})
        else:
            text = pdf_text(f["data"])
            rid = parse_report_text(text).get(src["key"]) or os.path.splitext(name)[0]
            rows.append({**common, "record_id": rid, "line_no": 0, "content_hash": sha(f["data"]),
                         "payload_type": "pdf_text" if text else "unreadable", "payload": text})
    return rows


def parse_record(src, row):
    if src["kind"] == "json":
        try:
            rec = json.loads(row["payload"])
        except Exception:  # noqa: BLE001
            return None, None, ["JSON_PARSE_ERROR"]
        if not isinstance(rec, dict):
            return None, None, ["JSON_NOT_OBJECT"]
        clean, reasons = validate_event(rec, src)
    else:
        if row["payload_type"] == "unreadable":
            return None, None, ["UNREADABLE_PDF"]
        rec = parse_report_text(row["payload"])
        clean, reasons = validate_report(rec, src)
    return rec, clean, reasons


def _q(sid, r, entity, reasons, now, run_id):
    return dict(source_id=sid, record_id=r["record_id"], entity_id=entity, source_path=r["source_path"],
                batch_id=r["batch_id"], content_hash=r["content_hash"], reasons=reasons,
                error_class="SOURCE_DATA", payload=(r["payload"] or "")[:2000], run_id=run_id,
                quarantined_ts=now, status="OPEN")


def process_source(sid, src, rows, existing, silver_cols, now, run_id):
    """rows: Bronze rows of one batch. existing: {key: (content_hash, source_path)} already in Silver.
    Nothing is dropped silently: every row lands in valid / dups / replayed / quarantine."""
    seen = dict(existing)
    R = dict(valid=[], quarantine=[], dups=[], replayed=0, late=0, drift={}, incomplete=0)
    key, etime, ent = src["key"], src["event_time"], src["entity"]
    for r in rows:
        rec, clean, reasons = parse_record(src, r)
        entity = rec.get(ent) if isinstance(rec, dict) else None
        if reasons:
            if any(x.split(":")[0] in ("MISSING_REQUIRED", "JSON_PARSE_ERROR", "JSON_NOT_OBJECT", "UNREADABLE_PDF") for x in reasons):
                R["incomplete"] += 1
            R["quarantine"].append(_q(sid, r, entity, "; ".join(reasons), now, run_id))
            continue
        k, h = clean[key], r["content_hash"]
        if k in seen:
            sh, sp = seen[k]
            if sh == h and sp == r["source_path"]:
                R["replayed"] += 1                                   # same delivery seen again (replay)
            elif sh == h:
                R["dups"].append(dict(source_id=sid, record_id=k, entity_id=clean.get(ent), batch_id=r["batch_id"],
                                      source_path=r["source_path"], first_seen_path=sp, content_hash=h,
                                      run_id=run_id, detected_ts=now))
            else:
                R["quarantine"].append(_q(sid, r, clean.get(ent), f"CONFLICTING_DUPLICATE:{k}", now, run_id))
            continue
        seen[k] = (h, r["source_path"])
        lag_h = (now - clean[etime]).total_seconds() / 3600
        row = {**clean, "is_late": lag_h > src["late_after_hours"], "lateness_hours": round(lag_h, 2),
               "source_path": r["source_path"], "batch_id": r["batch_id"], "content_hash": h,
               "run_id": run_id, "silver_ts": now}
        for f, v in rec.items():
            if f not in src["required"] and isinstance(v, (bool, int, float, str)):
                row.setdefault(f, v)
                if f not in silver_cols:
                    R["drift"][f] = type(v).__name__
        R["late"] += row["is_late"]
        R["valid"].append(row)
    return R


def quality(src, rows, R, now):
    n, q, ins, d, rp = len(rows), len(R["quarantine"]), len(R["valid"]), len(R["dups"]), R["replayed"]
    checks = []

    def add(name, status, value, thr):
        checks.append(dict(name=name, status=status, value=str(value), threshold=str(thr)))

    drift = sorted(R["drift"])
    add("schema", "WARN" if drift else "PASS", ",".join(drift) or "no drift", "additive optional fields only")
    comp = 100.0 if n == 0 else round(100 * (n - R["incomplete"]) / n, 1)
    add("completeness", "PASS" if comp >= 95 else "WARN", comp, ">=95% complete")
    add("uniqueness", "WARN" if d else "PASS", d, "0 duplicate deliveries")
    qp = 0.0 if n == 0 else round(100 * q / n, 1)
    add("validity", "FAIL" if qp > C.QUARANTINE_PCT_LIMIT else ("WARN" if q else "PASS"), qp,
        f"<={C.QUARANTINE_PCT_LIMIT}% quarantined")
    times = [v[src["event_time"]] for v in R["valid"]]
    lag = round((now - max(times)).total_seconds() / 60, 1) if times else None
    add("freshness", "FAIL" if lag is not None and lag > C.FRESHNESS_LIMIT_MIN else "PASS",
        "n/a" if lag is None else lag, f"<={C.FRESHNESS_LIMIT_MIN} min")
    ok = n == ins + d + rp + q
    add("reconciliation", "PASS" if ok else "FAIL", f"in={n} silver={ins} dup={d} replayed={rp} quarantined={q}",
        "in = silver + dup + replayed + quarantine")
    return checks, qp, lag, ok


def status_of(checks, q, d, late):
    if any(c["status"] == "FAIL" for c in checks):
        return "REVIEW_REQUIRED"
    if any(c["status"] == "WARN" for c in checks) or q or d or late:
        return "SUCCESS_WITH_WARNINGS"
    return "SUCCESS"
