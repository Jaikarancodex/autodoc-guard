"""Synthetic data generator (no real data). Deterministic given the base time.

generate_initial -> batch_001 (clean), batch_002 (duplicate, late, malformed,
                    missing VIN, truncated JSON), batch_003 (new optional field)
                    plus PDF inspection reports (one duplicate copy, one corrupt,
                    one late).
generate_fault   -> batch_004: controlled fault, a feed bug corrupts 3 work orders.
Ground truth (injected anomalies / fault) goes to <root>/ground_truth, never into
the feed itself."""
import json
import os
import random
from datetime import datetime, timedelta, timezone

from .config import ROOT
from .pdfio import make_pdf, report_lines

SPIKES = {5: "parts", 9: "labor", 17: "parts", 26: "parts", 29: "both"}
BATCH_WOS = {1: range(1, 13), 2: range(13, 23), 3: range(23, 33), 4: range(33, 43)}
START_MIN = {1: -300, 2: -210, 3: -150, 4: -90}
FAULT_WOS = ["WO-1034", "WO-1037", "WO-1040"]


def _iso(d):
    return d.strftime("%Y-%m-%dT%H:%M:%SZ")


def _vin(rng):
    return "".join(rng.choice("ABCDEFGHJKLMNPRSTUVWXYZ0123456789") for _ in range(17))


def _wo_events(rng, i):
    wo, vin, dealer = f"WO-{1000 + i}", _vin(rng), f"D0{(i % 5) + 1}"
    odo = rng.randint(5000, 160000)
    labor = [0.5, round(max(0.3, rng.gauss(1.0, 0.25)), 2), round(max(0.5, rng.gauss(2.5, 0.6)), 2)]
    parts = [0.0, 0.0, round(max(40.0, rng.gauss(250, 70)), 2)]
    sp = SPIKES.get(i)
    if sp in ("parts", "both"):
        parts[2] = round(rng.uniform(2200, 3200), 2)
    if sp in ("labor", "both"):
        labor[2] = round(rng.uniform(18, 26), 2)
    return [dict(work_order_id=wo, vin=vin, dealer_id=dealer, event_type=t, labor_hours=labor[k],
                 parts_cost=parts[k], odometer_km=odo)
            for k, t in enumerate(["OPENED", "DIAGNOSED", "REPAIRED"])]


def _build(base):
    rng, n, batches, totals = random.Random(42), 0, {}, {}
    for b in (1, 2, 3, 4):
        t, evs = base + timedelta(minutes=START_MIN[b]), []
        for i in BATCH_WOS[b]:
            for e in _wo_events(rng, i):
                n += 1
                rec = {"event_id": f"EV-{n:05d}", **e, "event_ts": _iso(t)}
                t += timedelta(seconds=90)
                evs.append(rec)
                d = totals.setdefault(e["work_order_id"], dict(labor=0.0, parts=0.0, vin=e["vin"], last_ts=rec["event_ts"], batch=b))
                d["labor"] += e["labor_hours"]; d["parts"] += e["parts_cost"]; d["last_ts"] = rec["event_ts"]
        batches[b] = evs
    return batches, totals


def _write(path, text, binary=False):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb" if binary else "w") as f:
        f.write(text)


def _report(rng, rid, wo, tot, date_iso):
    claim = round(tot["parts"] * 1.15 + tot["labor"] * 95 + rng.uniform(-30, 30), 2)
    return dict(report_id=rid, work_order_id=wo, vin=tot["vin"], inspection_date=date_iso,
                defect_code=f"DC-{rng.randint(100, 499)}", severity=rng.choice(["LOW", "MEDIUM", "HIGH"]),
                claim_amount=claim)


def _last_plus(tot, minutes=30):
    d = datetime.strptime(tot["last_ts"], "%Y-%m-%dT%H:%M:%SZ") + timedelta(minutes=minutes)
    return d.strftime("%Y-%m-%dT%H:%M:%SZ")


def _read_base(root):
    p = f"{root}/ground_truth/manifest.json"
    if os.path.exists(p):
        return datetime.strptime(json.load(open(p))["base"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    return None


def generate_initial(root=ROOT, base=None, stage=(1, 2, 3)):
    """Write the landing files for the given batch numbers. Call with stage=(1,) first and
    stage=(2, 3) later to simulate files arriving over time (base time is kept in the manifest)."""
    base = base or _read_base(root) or datetime.now(timezone.utc).replace(second=0, microsecond=0)
    batches, totals = _build(base)
    rng, flag_rng = random.Random(7), random.Random(11)
    out = []                                                     # (batch number, path, content, binary)
    b1 = [json.dumps(r) for r in batches[1]]
    out.append((1, f"{root}/feed/batch_001/events_001.jsonl", "\n".join(b1) + "\n", False))

    late_ts = _iso(base - timedelta(days=4))
    lines2 = []
    for r in batches[2]:
        r = dict(r)
        if r["work_order_id"] in ("WO-1013", "WO-1014") and r["event_type"] == "DIAGNOSED":
            r["event_ts"] = late_ts                              # late arrival
        if r["work_order_id"] == "WO-1015" and r["event_type"] == "OPENED":
            r["labor_hours"] = "twelve"                          # malformed value
        if r["work_order_id"] == "WO-1016" and r["event_type"] == "OPENED":
            del r["vin"]                                         # missing required field
        lines2.append(json.dumps(r))
    lines2 += b1[:3]                                             # duplicate delivery
    lines2.append('{"event_id": "EV-9999", "work_order_id": "WO-1018", "vin": "')  # truncated JSON
    out.append((2, f"{root}/feed/batch_002/events_002.jsonl", "\n".join(lines2) + "\n", False))

    lines3 = []
    for r in batches[3]:
        r = dict(r)
        if r["event_type"] == "REPAIRED":
            r["warranty_flag"] = flag_rng.random() < 0.5         # schema change: new optional field
        lines3.append(json.dumps(r))
    out.append((3, f"{root}/feed/batch_003/events_003.jsonl", "\n".join(lines3) + "\n", False))

    def pdf(bn, name, rec):
        data = make_pdf(report_lines(rec))
        out.append((bn, f"{root}/reports/batch_00{bn}/{name}", data, True))
        return data

    first = None
    for k, i in enumerate(range(1, 6), 1):
        wo = f"WO-{1000 + i}"
        d = pdf(1, f"INS-{k:04d}.pdf", _report(rng, f"INS-{k:04d}", wo, totals[wo], _last_plus(totals[wo])))
        first = first or d
    for k, wo in ((6, "WO-1013"), (7, "WO-1014"), (9, "WO-1017")):
        pdf(2, f"INS-{k:04d}.pdf", _report(rng, f"INS-{k:04d}", wo, totals[wo], _last_plus(totals[wo])))
    pdf(2, "INS-0008.pdf", _report(rng, "INS-0008", "WO-1015", totals["WO-1015"], _iso(base - timedelta(days=6))))
    out.append((2, f"{root}/reports/batch_002/INS-0001_copy.pdf", first, True))         # duplicate document
    out.append((2, f"{root}/reports/batch_002/INS-0099.pdf", first[:140], True))         # corrupt / truncated
    for k, wo in ((10, "WO-1026"), (11, "WO-1029")):
        pdf(3, f"INS-{k:04d}.pdf", _report(rng, f"INS-{k:04d}", wo, totals[wo], _last_plus(totals[wo])))

    for bn, path, content, binary in out:
        if bn in stage:
            _write(path, content, binary)

    mpath = f"{root}/ground_truth/manifest.json"
    manifest = json.load(open(mpath)) if os.path.exists(mpath) else {}
    manifest.update({
        "base": _iso(base), "synthetic": True,
        "injected_anomaly_work_orders": [f"WO-{1000 + i}" for i in SPIKES],
        "conditions": {
            "batch_002": {"duplicates": ["EV-00001", "EV-00002", "EV-00003"], "late": ["WO-1013", "WO-1014"],
                          "malformed": ["WO-1015"], "missing_vin": ["WO-1016"], "truncated_json": 1},
            "batch_003": {"new_optional_field": "warranty_flag"},
            "reports_batch_002": {"duplicate": "INS-0001_copy.pdf", "corrupt": "INS-0099.pdf", "late": "INS-0008"}}})
    _write(mpath, json.dumps(manifest, indent=2))
    return {"base": manifest["base"], "staged": list(stage),
            "events": {f"batch_00{b}": len(batches[b]) for b in (1, 2, 3) if b in stage},
            "anomaly_work_orders": manifest["injected_anomaly_work_orders"]}


def generate_fault(root=ROOT):
    mpath = f"{root}/ground_truth/manifest.json"
    manifest = json.load(open(mpath))
    base = datetime.strptime(manifest["base"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    batches, _ = _build(base)
    lines, bad = [], 0
    for r in batches[4]:
        r = dict(r)
        if r["work_order_id"] in FAULT_WOS:
            bad += 1
            if r["event_type"] == "OPENED":
                r["labor_hours"] = "N/A"
            elif r["event_type"] == "DIAGNOSED":
                r["parts_cost"] = -3.5
            else:
                r["odometer_km"] = None
        lines.append(json.dumps(r))
    _write(f"{root}/feed/batch_004/events_004.jsonl", "\n".join(lines) + "\n")
    manifest["fault"] = {"batch": "batch_004", "fault_work_orders": FAULT_WOS, "corrupted_records": bad,
                         "total_records": len(lines), "expected": "REVIEW_REQUIRED (quarantine > 20%)"}
    _write(mpath, json.dumps(manifest, indent=2))
    return manifest["fault"]
