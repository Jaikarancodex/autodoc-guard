"""Explainable statistical risk score: robust (median/MAD) modified z-scores.
Inputs are visible columns; no trained model."""
import statistics

from .config import Z_FLAG


def mod_z(values):
    """values: {id: float}. Returns ({id: z}, median, mad). High side positive."""
    if not values:
        return {}, None, None
    vals = list(values.values())
    med = statistics.median(vals)
    mad = statistics.median([abs(v - med) for v in vals])
    if mad == 0:
        mad = (sum(abs(v - med) for v in vals) / len(vals)) * 1.2533 or 1e-9
    return {k: 0.6745 * (v - med) / mad for k, v in values.items()}, med, mad


def score(rows):
    """rows: [{work_order_id, dealer_id, labor, parts, claim(optional)}] -> scored rows."""
    zl, _, _ = mod_z({r["work_order_id"]: r["labor"] for r in rows})
    zp, _, _ = mod_z({r["work_order_id"]: r["parts"] for r in rows})
    zc, _, _ = mod_z({r["work_order_id"]: r["claim"] for r in rows if r.get("claim") is not None})
    out = []
    for r in rows:
        w = r["work_order_id"]
        zs = [z for z in (zl.get(w), zp.get(w), zc.get(w)) if z is not None]
        mz = max(zs + [0.0])
        out.append(dict(work_order_id=w, dealer_id=r["dealer_id"], labor_hours_total=r["labor"],
                        parts_cost_total=r["parts"], claim_amount_total=r.get("claim"),
                        z_labor=zl.get(w), z_parts=zp.get(w), z_claim=zc.get(w), max_z=mz,
                        risk_score=round(min(100.0, 100.0 * mz / 7.0), 1),
                        risk_band="HIGH" if mz >= 7 else ("MEDIUM" if mz >= Z_FLAG else "LOW"),
                        flagged=mz >= Z_FLAG))
    return out


def validate(scored, truth_ids):
    scored_ids = {r["work_order_id"] for r in scored}
    truth = set(truth_ids) & scored_ids
    flagged = {r["work_order_id"] for r in scored if r["flagged"]}
    tp, fp, fn = len(flagged & truth), len(flagged - truth), len(truth - flagged)
    p = tp / (tp + fp) if tp + fp else 0.0
    r = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * p * r / (p + r) if p + r else 0.0
    return dict(injected_count=len(truth), flagged_count=len(flagged), tp=tp, fp=fp, fn=fn,
                precision=round(p, 3), recall=round(r, 3), f1=round(f1, 3),
                missed=sorted(truth - flagged), false_alarms=sorted(flagged - truth))
