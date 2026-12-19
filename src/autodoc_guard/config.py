"""Metadata-driven source configuration. Add a source here and the same
ingest / validate / merge functions are reused for it."""

import os

CATALOG = os.environ.get("AUTODOC_CATALOG", "your_catalog")
SCHEMA = os.environ.get("AUTODOC_SCHEMA", "autodoc_guard_prod")
FQ = f"{CATALOG}.{SCHEMA}"
ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/raw"      # landing zone (synthetic data only)

QUARANTINE_PCT_LIMIT = 20.0      # above this a batch needs operator review
FRESHNESS_LIMIT_MIN = 720        # newest event may be at most 12h old at ingest
Z_FLAG = 3.5                     # modified z-score flag threshold (Iglewicz-Hoaglin)
AI_MODEL = os.environ.get("AUTODOC_AI_MODEL", "system.ai.claude-sonnet-5-5")
EMBED_MODEL = "system.ai.gte-large-en"

EVENT_TYPES = ["OPENED", "DIAGNOSED", "PARTS_ORDERED", "REPAIRED", "CLOSED"]

SOURCES = {
    "wo_events": {
        "kind": "json", "subdir": "feed", "suffix": ".jsonl",
        "key": "event_id", "entity": "work_order_id", "event_time": "event_ts",
        "late_after_hours": 48, "silver": "silver_events",
        "required": ["event_id", "work_order_id", "vin", "dealer_id", "event_type",
                     "event_ts", "labor_hours", "parts_cost", "odometer_km"],
    },
    "inspection_reports": {
        "kind": "pdf", "subdir": "reports", "suffix": ".pdf",
        "key": "report_id", "entity": "work_order_id", "event_time": "inspection_date",
        "late_after_hours": 72, "silver": "silver_reports",
        "required": ["report_id", "work_order_id", "vin", "inspection_date",
                     "defect_code", "claim_amount"],
    },
}
