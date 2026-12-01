# Self-Auditing B2B IT Revenue & Operations Data Pipeline

A production-grade, local data lakehouse and automated financial governance pipeline built with **Python**, **DuckDB**, a **YAML Semantic Layer**, and a **Self-Auditing Verification Guardrail** (`google-genai` ready with deterministic fallback).

---

## Business Problem

Enterprise B2B IT services firms (Custom App Dev, ERP Implementation, Cloud Migration, Managed Services) routinely suffer from operational revenue leakage and margin erosion caused by disconnected CRM and ERP systems:

1. **Unbilled Revenue Leakage:** `Closed Won` CRM contracts sit idle for >30 days without an ERP invoice.
2. **Premature Revenue Recognition (SOP Violations):** Invoices are issued (`billed_amount_idr > 0`) before the client signs the **BAST** (*Berita Acara Serah Terima*) acceptance document (`bast_status = 'Pending'`).
3. **Delivery Scope Creep:** Actual engineering man-days silently overrun estimated budgets by 30%–75% without Change Requests.
4. **Upstream Data Corruption:** Duplicate `invoice_id` entries, negative/null billing amounts, mixed date formats (`YYYY-MM-DD` vs `DD/MM/YYYY`), and inconsistent client naming (`PT Astra` vs `PT. ASTRA`) distort executive reporting.

This pipeline enforces strict **Medallion Architecture**, **Zero-Data-Loss Quarantine**, **Single-Source-of-Truth Metric Governance**, and **Programmatic AI Report Verification**.

---

## Architecture Diagram

```text
+---------------------------+        +---------------------------+
|   data/raw/crm_deals.csv  |        | data/raw/erp_billing_bast |
|        (500 rows)         |        |        (450 rows)         |
+-------------+-------------+        +-------------+-------------+
              |                                    |
              v                                    v
+================================================================+
|              DUCKDB LAKEHOUSE (warehouse/b2b_it.duckdb)        |
|                                                                |
|  [BRONZE LAYER - Raw As-Is + _ingested_at]                     |
|    - bronze_crm_deals                                          |
|    - bronze_erp_billing                                        |
|                          |                                     |
|                          v                                     |
|  [SILVER LAYER - Standardization, Dedup & Zero-Loss Audit]     |
|    +------------------------+   +---------------------------+  |
|    | silver_clean_projects  |   |     silver_quarantine     |  |
|    | - ISO YYYY-MM-DD dates |   | - DUPLICATE_INVOICE_ID    |  |
|    | - Normalized clients   |   | - PREMATURE_BILLING       |  |
|    | - Left-joined CRM+ERP  |   | - NEGATIVE / NULL AMOUNT  |  |
|    +-----------+------------+   | - UNPARSEABLE DATES       |  |
|                |                +-------------+-------------+  |
|                v                              |                |
|  [GOLD LAYER - Governed by semantic_layer/metrics.yaml]        |
|    - gold_service_line_summary                                 |
|    - gold_client_risk_summary                                  |
+===============================================+================+
                                                |
                                                v
                           +-------------------------------------+
                           |      ai_auditor/audit_agent.py      |
                           |  1. Anomaly & SOP Violation Engine  |
                           |  2. Gemini / Deterministic Report   |
                           |  3. SQL Verification Guardrail      |
                           +------------------+------------------+
                                              |
                                              v
                           +-------------------------------------+
                           |   reports/daily_audit_report.md     |
                           |    [VERIFICATION_STATUS: PASSED]    |
                           +-------------------------------------+
```

---

## Repository Structure

```text
b2b-it-data-pipeline/
├── data/
│   └── raw/                         # Generated enterprise CRM & ERP CSV datasets
├── data_generator/
│   └── generate_b2b_it_data.py      # Reproducible generator with realistic operational anomalies
├── semantic_layer/
│   └── metrics.yaml                 # Single source of truth for KPIs & governance thresholds
├── pipeline/
│   └── run_medallion.py             # Idempotent Bronze -> Silver -> Gold DuckDB ETL pipeline
├── warehouse/
│   └── b2b_it.duckdb                # Local analytical DuckDB lakehouse database
├── ai_auditor/
│   └── audit_agent.py               # Anomaly detector, AI/template reporter & SQL verifier
├── reports/
│   └── daily_audit_report.md        # Verified executive audit report with PASSED/FAILED badge
├── requirements.txt                 # Minimal Python dependencies
└── README.md
```

---

## Key Semantic Metrics (`semantic_layer/metrics.yaml`)

| Metric | Business Definition |
| :--- | :--- |
| `recognized_revenue_idr` | Total `billed_amount_idr` where `bast_status = 'Signed'`. |
| `unbilled_revenue_leakage_idr` | Total `deal_value_idr` for `Closed Won` deals with no `invoice_id` >30 days after `closed_date`. |
| `man_days_overrun_rate` | Percentage difference between total `actual_man_days` and `estimated_man_days` across billed projects. |
| `bast_to_cash_days` | Average days between `bast_date` and `paid_date` for `Paid` invoices. |

---

## Quickstart & Setup

### 1. Create and Activate Virtual Environment

**Windows (PowerShell):**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**macOS / Linux:**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Run the End-to-End Pipeline

```powershell
# Step 1: Generate synthetic B2B IT CRM & ERP raw CSV datasets
python data_generator/generate_b2b_it_data.py

# Step 2: Execute idempotent Medallion ETL into warehouse/b2b_it.duckdb
python pipeline/run_medallion.py

# Step 3: Run the Self-Auditing Agent & SQL Verification Guardrail
python ai_auditor/audit_agent.py
```

*(Optional)* Enable Gemini-powered executive narrative generation by setting `GEMINI_API_KEY`:
```powershell
$env:GEMINI_API_KEY = "your-api-key"
python ai_auditor/audit_agent.py
```
If `GEMINI_API_KEY` is unset, the auditor automatically falls back to a deterministic executive template while running the exact same SQL verification guardrail.

---

## Design Guarantees

- **Idempotency:** Re-running `pipeline/run_medallion.py` cleanly rebuilds all Bronze, Silver, and Gold tables with deterministic outputs.
- **Zero Silent Data Loss:** Every rejected record is preserved in `silver_quarantine` with its full JSON `raw_payload` and `quarantine_reason`, enforced by an automated row-conservation check (`Bronze == Clean + Quarantine`).
- **Hallucination Guardrail:** `audit_agent.py` independently re-queries DuckDB and verifies every numeric KPI printed in `reports/daily_audit_report.md` before stamping `VERIFICATION_STATUS: PASSED`.
