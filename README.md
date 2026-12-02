# Self-Auditing B2B IT Revenue & Operations Data Pipeline

## Live Control Tower & Portfolio Showcase

- **Interactive Dashboard (Vercel Static CDN):** [Launch Executive Data Control Tower](https://link-vercel-kamu.vercel.app)
- **Architecture:** Python 3.11 + DuckDB (Medallion + SCD Type 2) + YAML Semantic Layer + FastAPI

### Dashboard Visual Tour

#### 1. Executive P&L & Margin Analytics
| KPI Summary & Revenue vs. COGS Chart | Service Line Health & High-Risk Client Watchlist |
| :---: | :---: |
| ![Executive P&L Overview](docs/P&L1.jpeg) | ![Client Risk Watchlist](docs/P&L2.jpeg) |

#### 2. BAST Approval Bottlenecks & SCD Type 2 Lineage
| BAST Approval SLA & Trapped Revenue | Day-1 to Day-2 SCD Type 2 State Transitions |
| :---: | :---: |
| ![BAST Bottlenecks](docs/BAST1.jpeg) | ![SCD Type 2 Lineage](docs/BAST2.jpeg) |

#### 3. Zero-Loss Quarantine Inspector & AI Audit Guardrail
| Zero-Loss Quarantine JSON Inspector | Verified AI Audit Report & Slack Alert Outbox |
| :---: | :---: |
| ![Quarantine Inspector](docs/INSP1.jpeg) | ![AI Audit Guardrail](docs/AUDT1.jpeg) |

A production-grade, local data lakehouse, automated financial governance auditor, event-driven alert dispatcher, and **Executive Data Control Tower** built with **Python**, **DuckDB**, **FastAPI**, a **YAML Semantic Layer**, and a **Modern Enterprise Web UI** (HTML + Tailwind CSS + Chart.js).

---

## Business Problem

Enterprise B2B IT services firms (Custom App Dev, ERP Implementation, Cloud Migration, Managed Services) routinely suffer from operational revenue leakage, hidden margin erosion, and BAST sign-off bottlenecks across disconnected CRM and ERP systems:

1. **Unbilled Revenue Leakage:** `Closed Won` CRM contracts sit idle >30 days without an ERP invoice.
2. **Premature Revenue Recognition (SOP Violations):** Invoices are issued (`billed_amount_idr > 0`) before the client signs the **BAST** (*Berita Acara Serah Terima*) acceptance document (`bast_status = 'Pending'`).
3. **Delivery Scope Creep & Margin Erosion:** Actual engineering man-days overrun budgets by 30%–75%, compressing project & service-line gross margins below the **15%** floor (`MARGIN_EROSION_RISK`).
4. **BAST Approval Bottlenecks:** Invoices remain stuck in `Pending` or `Revised` status past the **14-day SLA**, trapping billions of IDR in unrecognized revenue.
5. **Upstream Data Corruption:** Duplicate `invoice_id` entries, negative/null billing amounts, mixed date formats (`YYYY-MM-DD` vs `DD/MM/YYYY`), and inconsistent client naming (`PT Astra` vs `PT. ASTRA`) distort executive reporting.

This platform enforces strict **Medallion Architecture**, **Zero-Data-Loss Quarantine**, **SCD Type 2 Historical Lineage**, **Single-Source-of-Truth Metric Governance**, **Programmatic SQL Verification Guardrails**, and **Circuit-Breaker Alert Routing**.

---

## Architecture Diagram

```text
+---------------------------+  +----------------------------+  +--------------------------+
| data/raw/crm_deals.csv    |  | data/raw/erp_billing_bast  |  | data/raw/service_rate_   |
| (500 rows)                |  | Day-1 (450) + Day-2 (76)   |  | cards.csv (COGS Rates)   |
+-------------+-------------+  +-------------+--------------+  +------------+-------------+
              |                              |                              |
              +------------------------------+------------------------------+
                                             v
+=========================================================================================+
|                        DUCKDB LAKEHOUSE (warehouse/b2b_it.duckdb)                       |
|                                                                                         |
|  [BRONZE LAYER - Raw As-Is + _ingested_at]                                              |
|    bronze_crm_deals | bronze_erp_billing | bronze_erp_billing_day2 | bronze_rate_cards  |
|                                            |                                            |
|                                            v                                            |
|  [SILVER LAYER - Standardized, P&L Enriched, SCD Type 2 & Zero-Loss Quarantine]         |
|    silver_rate_cards | silver_clean_projects | silver_project_status_history (SCD2)     |
|    silver_quarantine (zero silent data loss + verbatim JSON raw_payload)                |
|                                            |                                            |
|                                            v                                            |
|  [GOLD LAYER - Governed by semantic_layer/metrics.yaml v1.3.0]                          |
|    gold_service_line_summary | gold_client_risk_summary | gold_bast_bottleneck_summary  |
|    gold_alert_dispatch_log (idempotent SHA-256 fingerprint state table)                 |
+============================================+============================================+
                                             |
                   +-------------------------+-------------------------+
                   v                                                   v
+----------------------------------------+         +--------------------------------------+
|  ai_auditor/audit_agent.py             |         |  dashboard/api.py (FastAPI Live)     |
|  - Anomaly, Margin & BAST Bottlenecks  |         |    GET /             -> index.html   |
|  - 66-Check SQL Verification Guardrail |         |    GET /data.json    -> live DuckDB  |
|  -> reports/daily_audit_report.md      |         |    GET /api/v1/health-> table counts |
+-------------------+--------------------+         +-------------------+------------------+
                    v                                                  ^
+----------------------------------------+         +-------------------+------------------+
|  ai_auditor/alert_dispatcher.py        |         |  dashboard/build_static_snapshot.py  |
|  - Verification Circuit Breaker Gate   |         |  -> dashboard/site/data.json         |
|  - Idempotent Slack Block Kit Outbox   |         |  -> 100% static GitHub Pages/Vercel  |
|  -> reports/outbox_alerts.json         |         +--------------------------------------+
+----------------------------------------+
```

---

## Repository Structure

```text
b2b-it-data-pipeline/
├── data/raw/                           # Generated CRM, ERP Day-1/Day-2 & Rate Card CSVs
├── data_generator/
│   └── generate_b2b_it_data.py         # Deterministic data generator with realistic defects
├── semantic_layer/
│   └── metrics.yaml                    # v1.3.0 single source of truth (KPIs, SLAs, routing)
├── pipeline/
│   ├── run_medallion.py                # Idempotent Bronze -> Silver (SCD2/Quarantine) -> Gold ETL
│   └── run_all.py                      # 5-stage end-to-end orchestrator (halt on failure)
├── warehouse/
│   └── b2b_it.duckdb                   # Local analytical DuckDB lakehouse database
├── ai_auditor/
│   ├── audit_agent.py                  # Anomaly detector, Gemini/template reporter & SQL verifier
│   └── alert_dispatcher.py             # Circuit-breaker gated, idempotent Slack alert router
├── dashboard/
│   ├── build_static_snapshot.py        # Exports dashboard/site/data.json from DuckDB
│   ├── api.py                          # FastAPI live REST server (/, /data.json, /api/v1/health)
│   └── site/
│       ├── index.html                  # Modern Enterprise Control Tower SPA (Tailwind + Chart.js)
│       └── data.json                   # Pre-built static snapshot for zero-backend hosting
├── reports/
│   ├── daily_audit_report.md           # Verified audit report (VERIFICATION_STATUS: PASSED)
│   └── outbox_alerts.json              # Routed Slack Block Kit alert payloads
├── requirements.txt
└── README.md
```

---

## Quickstart & Setup

### 1. Create Virtual Environment & Install Dependencies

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

### 2. Run the Full 5-Stage End-to-End Pipeline

```powershell
python pipeline/run_all.py
```

This executes all 5 stages sequentially and halts immediately if any stage fails:
1. `data_generator/generate_b2b_it_data.py` — Generates CRM, ERP Day-1, ERP Day-2, and Rate Cards CSVs
2. `pipeline/run_medallion.py` — Builds Bronze, Silver (Clean, SCD Type 2, Quarantine), and Gold tables in DuckDB
3. `ai_auditor/audit_agent.py` — Runs anomaly detection & 66-check SQL Verification Guardrail (`reports/daily_audit_report.md`)
4. `ai_auditor/alert_dispatcher.py` — Enforces Verification Circuit Breaker & dispatches idempotent Slack alerts (`reports/outbox_alerts.json`)
5. `dashboard/build_static_snapshot.py` — Exports `dashboard/site/data.json` for static deployment

*(Optional)* Set environment variables for live integrations:
- `GEMINI_API_KEY` — Enables Gemini-powered executive commentary in `audit_agent.py` (falls back deterministically when unset).
- `ALERT_WEBHOOK_URL` — POSTs newly dispatched Slack Block Kit payloads to a live Slack/Webhook endpoint.

---

## Running the Executive Data Control Tower

### Option A: Live FastAPI Server (Local Development)

Queries `warehouse/b2b_it.duckdb` live on every request:

```powershell
.\.venv\Scripts\uvicorn.exe dashboard.api:app --reload --port 8000
```

- **Web Dashboard:** `http://127.0.0.1:8000/`
- **Live Warehouse JSON:** `http://127.0.0.1:8000/data.json`
- **Health & Governance Status:** `http://127.0.0.1:8000/api/v1/health`
- **Interactive OpenAPI Docs:** `http://127.0.0.1:8000/docs`

### Option B: 100% Static Portfolio Deployment (GitHub Pages / Vercel / Netlify)

Because `dashboard/site/index.html` loads `./data.json` via relative path and uses CDN-hosted Tailwind CSS and Chart.js with zero build step, the entire `dashboard/site/` directory can be hosted statically:

- **Local static preview:**
  ```powershell
  python -m http.server -d dashboard/site 8080
  ```
- **GitHub Pages:** Point Pages deployment to `dashboard/site/` (or publish `dashboard/site/` to `gh-pages`).
- **Vercel / Netlify:** Set the publish/output directory to `dashboard/site` with no build command required.

---

## Engineering Guarantees

- **Strict Medallion & Zero Silent Data Loss:** Every rejected record is isolated in `silver_quarantine` with its verbatim JSON `raw_payload` and `quarantine_reason`, enforced by automated row-conservation assertions (`Bronze == Clean + Quarantine`).
- **SCD Type 2 Lineage:** `silver_project_status_history` tracks Day-1 → Day-2 BAST transitions and man-days changes with `history_sk`, `record_hash`, `valid_from`, `valid_to`, and `is_current`.
- **Hallucination Guardrail & Circuit Breaker:** `audit_agent.py` cross-checks every reported metric against fresh DuckDB SQL queries before stamping `VERIFICATION_STATUS: PASSED`; `alert_dispatcher.py` refuses to dispatch any alerts unless that badge is `PASSED`.
- **Idempotent Alerting:** Repeated runs log SHA-256 issue state fingerprints in `gold_alert_dispatch_log`, ensuring **0** duplicate alerts on unchanged states.
