"""Row-level validation (pure Python, unit-tested). Returns (clean, reasons)."""
import hashlib
import re
from datetime import datetime, timezone

from .config import EVENT_TYPES

VIN_RE = re.compile(r"^[A-HJ-NPR-Z0-9]{17}$")


def sha(x):
    if isinstance(x, str):
        x = x.encode("utf-8")
    return hashlib.sha256(x).hexdigest()


def parse_ts(v):
    if not isinstance(v, str):
        raise ValueError("timestamp must be a string")
    d = datetime.fromisoformat(v.replace("Z", "+00:00"))
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def _is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _missing(v):
    return v is None or v == ""


def _check_common(rec, src, out, reasons):
    for f in src["required"]:
        if _missing(rec.get(f)):
            reasons.append(f"MISSING_REQUIRED:{f}")
    vin = rec.get("vin")
    if not _missing(vin) and (not isinstance(vin, str) or not VIN_RE.match(vin)):
        reasons.append(f"BAD_VIN:{vin!r}")
    ts = rec.get(src["event_time"])
    if not _missing(ts):
        try:
            out[src["event_time"]] = parse_ts(ts)
        except Exception:  # noqa: BLE001
            reasons.append(f"BAD_TIMESTAMP:{src['event_time']}={ts!r}")


def _num(rec, f, lo, hi, out, reasons, integer=False):
    v = rec.get(f)
    if _missing(v):
        return
    if not _is_num(v) or (integer and isinstance(v, float) and not v.is_integer()):
        reasons.append(f"TYPE_ERROR:{f}={v!r}")
    elif v < lo or v > hi:
        reasons.append(f"RANGE_ERROR:{f}={v}")
    else:
        out[f] = int(v) if integer else float(v)


def validate_event(rec, src):
    out, reasons = {}, []
    _check_common(rec, src, out, reasons)
    _num(rec, "labor_hours", 0, 80, out, reasons)
    _num(rec, "parts_cost", 0, 100000, out, reasons)
    _num(rec, "odometer_km", 0, 2000000, out, reasons, integer=True)
    et = rec.get("event_type")
    if not _missing(et) and et not in EVENT_TYPES:
        reasons.append(f"BAD_ENUM:event_type={et!r}")
    if reasons:
        return None, reasons
    for f in ("event_id", "work_order_id", "vin", "dealer_id", "event_type"):
        out[f] = str(rec[f])
    return out, []


def validate_report(rec, src):
    out, reasons = {}, []
    _check_common(rec, src, out, reasons)
    ca = rec.get("claim_amount")
    if not _missing(ca):
        try:
            v = float(ca)
            if v < 0 or v > 1000000:
                reasons.append(f"RANGE_ERROR:claim_amount={ca}")
            else:
                out["claim_amount"] = v
        except Exception:  # noqa: BLE001
            reasons.append(f"TYPE_ERROR:claim_amount={ca!r}")
    if reasons:
        return None, reasons
    for f in ("report_id", "work_order_id", "vin", "defect_code"):
        out[f] = str(rec[f])
    out["severity"] = rec.get("severity")
    return out, []
