# AutoDoc Guard

Trusted ingestion of automotive service events and inspection documents on Databricks. Every record is accounted for, and every AI-suggested fix has to be proven from raw evidence before a person can approve it.

> **Status:** hackathon prototype (use case DE-044), tested end to end on synthetic data. It is not deployed in production. See [Limitations](#limitations).

## The problem

Service events and inspection reports reach an automotive business from several systems. When a file arrives late, duplicated or malformed, teams find out by hand. They cannot easily tell which records are affected, whether the cause is the source, a brief technical fault or a broken dependency, or what to do next.

## What it does

- Ingests JSON event feeds and PDF inspection reports, and keeps the raw evidence.
- Validates every record, and sends failures to quarantine with a reason.
- Holds a whole batch when too many of its records fail, until a named person releases it.
- Proposes repairs with an AI model, then checks each one against the raw data with a separate rule.
- Scores work orders for unusual labour, parts cost and claims, using a method that can be explained.
- Indexes validated documents for search by meaning.
- Explains incidents in plain language from run evidence.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[Service events<br/>JSON lines]
        B[Inspection reports<br/>PDF]
    end
    subgraph Lakehouse
        C[(Landing volume)]
        D[(Bronze<br/>raw payload, path, hash)]
        E{Validate}
        F[(Silver<br/>events, reports)]
        G[(Gold<br/>risk, index, incidents)]
        Q[(Quarantine)]
        U[(Duplicate log)]
    end
    subgraph People
        O[Operator console]
        V[Dashboard]
    end
    A --> C
    B --> C
    C --> D --> E
    E -->|valid| F --> G --> V
    E -->|invalid| Q
    E -->|repeat delivery| U
    Q -->|proven fix| O
    O -->|approved| F
    O -->|release held batch| G
```

### How a repair is approved

```mermaid
sequenceDiagram
    participant Q as Quarantine
    participant AI as Claude Sonnet 5.5
    participant R as Evidence rule
    participant P as Operator
    participant S as Silver
    Q->>AI: failing record and related events
    AI->>R: proposed value and reason
    R->>R: derive the value from raw evidence
    alt same value and the record now validates
        R->>P: offer the fix
        P->>S: approve with name and note
    else no proof
        R->>P: mark as needs data owner
    end
```

### Job

`autodoc-guard-pipeline` runs on serverless compute, one run at a time.

| Task | Notebook | Retries |
|---|---|---|
| `setup` | `00_setup` | 0 |
| `ingest_and_publish` | `02_ingest_and_publish` | 1 |
| `ai_triage` | `03_ai_triage` | 1 |

## Repository layout

| Path | Contents |
|---|---|
| `src/autodoc_guard/config.py` | Sources, limits and models |
| `src/autodoc_guard/process.py`, `validate.py` | Ingest logic, quality checks and row rules |
| `src/autodoc_guard/store.py`, `pipeline.py`, `errors.py` | Tables and idempotent writes, orchestration, error classes and retry |
| `src/autodoc_guard/gold.py`, `risk.py`, `evaluate.py` | Gold tables, risk score, threshold stress test |
| `src/autodoc_guard/docindex.py`, `explain.py`, `repair.py` | Document search, incident explanation, evidence-checked repair |
| `src/autodoc_guard/ops.py` | Batch release, evidence and record trace |
| `src/autodoc_guard/generate.py`, `pdfio.py` | Synthetic data and PDF text |
| `notebooks/` | 00 to 04: setup, sample data, ingest, triage, operator console |
| `tests/` | Unit, recovery and approval tests |
| `dashboards/`, `resources/` | Dashboard and job definitions |

## Getting started

**Requirements:** a Databricks workspace with Unity Catalog and serverless compute, a catalog where you can create schemas, tables and volumes, and access to `system.ai.claude-sonnet-5-5` and `system.ai.gte-large-en`. No extra Python packages are needed.

Values from the original workspace are masked. Replace them before running:

| Placeholder | Replace with | Where |
|---|---|---|
| `your_catalog` | Your Unity Catalog catalog | Package, notebooks, job, dashboard |
| `your.name@example.com` | Your workspace user folder | Job notebook paths |

1. In Databricks, choose **Create > Git folder** and enter this repository's URL.
2. Replace the placeholders. In the job file, point the notebook paths at your Git folder.
3. Create the job: `databricks jobs create --json @resources/autodoc_guard_pipeline.job.json`
4. Import the file in `dashboards/` from the **Dashboards** page.

### Configuration

| Setting | Default | Meaning |
|---|---|---|
| `AUTODOC_CATALOG` | `your_catalog` | Target catalog (job parameter `catalog`) |
| `AUTODOC_SCHEMA` | `autodoc_guard_prod` | Target schema (job parameter `schema`) |
| `AUTODOC_AI_MODEL` | `system.ai.claude-sonnet-5-5` | Model for repairs and explanations |
| `QUARANTINE_PCT_LIMIT` | 20 | Quarantined share above which a batch is held |
| `FRESHNESS_LIMIT_MIN` | 720 | Maximum age of the newest event, in minutes |
| `Z_FLAG` | 3.5 | Risk flag threshold |

## Demo walkthrough

1. Run `notebooks/01_generate_sample_data` with `scenario = initial`.
2. Run the job. Three batches load, including late, duplicate, malformed and truncated records and a new column.
3. Run `01_generate_sample_data` with `scenario = fault`, then run the job again. `batch_004` is held.
4. Open the dashboard to see the affected records and the incident explanation.
5. In `notebooks/04_operator_console`, run `dry_run_repair` and then `approve_repair` on a proposed fix.

Run the `initial` scenario once per schema. A second run sends changed versions of the same records, which are quarantined as conflicting duplicates.

Result of the recorded demo run: 143 records received, of which 126 were validated, 4 were removed as duplicates and 13 were quarantined. `batch_004` had 9 of 30 records quarantined. Of the 12 service-event exceptions, 5 had a provable fix and 7 were marked for the data owner.

## Data model

| Layer | Objects |
|---|---|
| Bronze | `bronze_raw` |
| Silver | `silver_events`, `silver_reports` |
| Gold | `gold_risk_scores`, `gold_risk_validation`, `gold_risk_threshold_sweep`, `gold_affected_work_orders`, `gold_document_index`, `gold_incident_explanation` |
| Exceptions | `quarantine`, `quarantine_repairs`, `duplicate_log` |
| Audit | `run_audit`, `operator_actions`, `error_playbook` |
| Views | `v_kpi_summary`, `v_reconciliation`, `v_open_exceptions`, `v_held_batches`, `v_quality_checks`, `v_pipeline_health`, `v_freshness` |

## Reliability

| Check | Rule |
|---|---|
| Schema | New optional fields are added as columns and reported as a warning |
| Completeness | Warns below 95% complete records |
| Uniqueness | Warns on any repeat delivery, which is logged |
| Validity | Holds the batch above 20% quarantined |
| Freshness | Holds the batch if its newest event is over 12 hours old |
| Reconciliation | Rows in = validated + duplicates + replayed + quarantined |

| Error class | Example | Response |
|---|---|---|
| `SOURCE_DATA` | Malformed value, unreadable PDF | Quarantine the record, no retry |
| `TRANSIENT_TECHNICAL` | Timeout, throttling | Up to 2 retries with increasing delay |
| `DOWNSTREAM_DEPENDENCY` | Missing table, permission denied | Stop the batch; the next run resumes it |
| `INTERNAL_ERROR` | Unexpected code exception | Stop the batch; fix the code, then rerun |

Silver, quarantine and duplicate-log writes are merges on stable keys, and Bronze skips files it already holds. Reruns and retries therefore add no duplicates.

## AI safeguards

- **Repairs need proof.** A fix is offered only if a rule derives the same value from raw evidence, it touches only the failing fields, and the repaired record passes validation.
- **People decide.** Actions are dry runs by default. Applying one needs a name and a note, and is logged.
- **Explanations are checked.** An explanation is replaced by a rule-based one if it names an ID that is not in the evidence. Other statements in it are not checked automatically.
- **Ingestion does not depend on AI.** Ingestion and scoring run without it, and explanations fall back to rules if the model is unavailable.
- **Cost is limited.** Each document is embedded once and each exception is sent for repair once.

## Risk score

The score is a modified z-score (median and median absolute deviation) over labour hours, parts cost and claim amount. The largest of the three decides the flag.

It reaches 1.0 precision and recall on the demo feed, but the five anomalies there are large. A fairer test uses 200 simulated feeds of 40 work orders, each with five anomalies from subtle to obvious, on labour and parts cost only:

| Threshold | Precision | Recall |
|---|---|---|
| 2.5 | 0.917 | 0.967 |
| 3.0 | 0.974 | 0.936 |
| **3.5 (in use)** | **0.989** | **0.900** |
| 4.0 | 0.994 | 0.844 |
| 5.0 | 1.000 | 0.720 |
| 7.0 | 1.000 | 0.466 |

## Testing

Run `tests/run_tests`, one copy at a time. It uses the separate schema `autodoc_guard_test`, whose tables it clears at the start. All 24 tests passed in the last recorded run, before values were masked for publishing. They cover error classes and retry limits, PDF parsing, record accounting, recovery from a broken dependency, repair proof rules and the approval path.

## Operations

| Situation | What to do |
|---|---|
| Batch is `REVIEW_REQUIRED` | Check the dashboard, resolve exceptions, then use `release_batch` in the console |
| Batch is `FAILED` | Read `error_class` and `message` in `run_audit`, fix the cause, and rerun the job |
| Exception needs the data owner | Ask the source team for a corrected record |
| Need to trace a record | Use `trace_record` in the console with the event ID |

## Security and privacy

- All data is synthetic, and no customer or employee records are included.
- The repository holds no credentials. Databricks handles authentication.
- Identifiers typed into the operator console are checked or bound as parameters before they reach SQL.
- Raw files and Bronze rows are not changed by repairs or batch releases.

## Limitations

| Today | Next step |
|---|---|
| Files are listed and parsed on the driver | Auto Loader for larger volumes |
| Gold tables are rebuilt on each publish | Incremental Gold updates |
| The PDF reader handles only the generated reports | `ai_parse_document` for real scans |
| Repairs cover service events, not PDF reports | Evidence rules for inspection fields |
| The console is a notebook and records the name typed in | A Databricks App with verified identity |
| The job has no schedule or alerts | File-arrival trigger and failure notifications |
| No CI or automated deployment | Databricks Asset Bundle and GitHub Actions |
