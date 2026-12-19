"""Stress test of the risk threshold on simulated work orders whose anomalies range from subtle to obvious.
The five anomalies in the demo feed are large, so precision and recall there are optimistic. This is the fairer number."""
import random
from datetime import datetime, timezone

from . import config as C, risk, store as S

THRESHOLDS = (2.5, 3.0, 3.5, 4.0, 5.0, 7.0)


def simulate(seed, n=40, anomalies=5):
    rng = random.Random(seed)
    bad = set(rng.sample(range(n), anomalies))
    rows = []
    for i in range(n):
        labor = 0.5 + max(0.3, rng.gauss(1.0, 0.25)) + max(0.5, rng.gauss(2.5, 0.6))
        parts = max(40.0, rng.gauss(250, 70))
        if i in bad:
            if rng.random() < 0.5:
                parts += rng.uniform(3, 12) * 70
            else:
                labor += rng.uniform(3, 12) * 0.65
        rows.append(dict(work_order_id=f"S-{i}", dealer_id="SIM", labor=labor, parts=parts))
    return rows, {f"S-{i}" for i in bad}


def sweep(runs=200):
    data = []
    for s in range(runs):
        rows, truth = simulate(s)
        data.append(({r["work_order_id"]: r["max_z"] for r in risk.score(rows)}, truth))
    out = []
    for t in THRESHOLDS:
        tp = fp = fn = 0
        for z, truth in data:
            hit = {w for w, v in z.items() if v >= t}
            tp, fp, fn = tp + len(hit & truth), fp + len(hit - truth), fn + len(truth - hit)
        p, r = tp / max(tp + fp, 1), tp / max(tp + fn, 1)
        out.append(dict(threshold_z=t, precision_score=round(p, 3), recall_score=round(r, 3),
                        f1_score=round(2 * p * r / max(p + r, 1e-9), 3), simulations=runs, is_active=t == C.Z_FLAG))
    return out


def publish(spark):
    rows = [{**r, "scored_ts": datetime.now(timezone.utc)} for r in sweep()]
    S.df(spark, rows, "gold_risk_threshold_sweep").write.mode("overwrite").saveAsTable(S.T("gold_risk_threshold_sweep"))
    return rows
