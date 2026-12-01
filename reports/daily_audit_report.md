# Daily B2B IT Revenue & Operations Self-Audit Report

- **Generated At:** `2026-12-01 16:02:06`
- **Warehouse:** `warehouse/b2b_it.duckdb`
- **Semantic Layer:** `semantic_layer/metrics.yaml` (v1.1.0)
- **Audit Engine Mode:** `deterministic-template (no GEMINI_API_KEY)`

## 1. Executive KPI & P&L Summary

| KPI Metric | Value | Semantic Definition |
| :--- | ---: | :--- |
| Recognized Revenue (IDR) | Rp 402,245,000,000 | Total `billed_amount_idr` where `bast_status = 'Signed'` |
| Actual Delivery Cost (IDR) | Rp 326,705,800,000 | Total `actual_man_days * daily_cost_rate_idr` (COGS) |
| Gross Profit (IDR) | Rp 75,539,200,000 | `recognized_revenue_idr - actual_delivery_cost_idr` |
| Actual Gross Margin (%) | 18.78% | `(gross_profit_idr / recognized_revenue_idr) * 100` |
| Unbilled Revenue Leakage (IDR) | Rp 76,566,000,000 | `Closed Won` deals unbilled > 30 days (59 deals) |
| Man-Days Overrun Rate (%) | 18.24% | `(actual_man_days - estimated_man_days) / estimated_man_days` |
| BAST-to-Cash Cycle (Days) | 33.51 | Avg days from `bast_date` to `paid_date` for `Paid` invoices |
| Silver Quarantine Records | 56 | Defective/duplicate rows isolated without deletion |
| Premature Billing Violations | 18 | ERP rows with `billed_amount_idr > 0` while `bast_status = 'Pending'` |
| Duplicate Invoice Submissions | 20 | Duplicate `invoice_id` rows quarantined from Bronze ERP |
| Flagged High-Risk Clients | 12 | Clients with >30% overrun, unbilled leakage, or <15% margin |
| Margin Erosion Clients (<15% GM) | 8 | Clients flagged `MARGIN_EROSION_RISK` (26 projects) |

## 2. Service Line Performance & P&L (`gold_service_line_summary`)

| Service Line | Deals | Recognized Revenue (IDR) | Delivery Cost (IDR) | Gross Profit (IDR) | Gross Margin (%) | Unbilled Leakage (IDR) | Man-Days Overrun (%) | BAST-to-Cash (Days) | SOP / Margin Status |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| ERP Implementation | 123 | Rp 192,275,000,000 | Rp 176,430,000,000 | Rp 15,845,000,000 | 8.24% | Rp 33,768,000,000 | 29.26% | 50.56 | MARGIN_EROSION_RISK; OVERRUN >25% |
| Custom App Dev | 102 | Rp 77,582,000,000 | Rp 55,385,400,000 | Rp 22,196,600,000 | 28.61% | Rp 12,464,000,000 | 13.37% | 32.69 | OK |
| Managed Services | 148 | Rp 76,264,000,000 | Rp 52,518,400,000 | Rp 23,745,600,000 | 31.14% | Rp 16,221,000,000 | 8.54% | 23.73 | OK |
| Cloud Migration | 125 | Rp 56,124,000,000 | Rp 42,372,000,000 | Rp 13,752,000,000 | 24.50% | Rp 14,113,000,000 | 8.29% | 30.12 | OK |

## 3. Detected SOP Violations & Statistical Anomalies

- **[CRITICAL] Service-Line Margin Erosion (MARGIN_EROSION_RISK):** Service line **ERP Implementation** fell to **8.24%** gross margin (floor: <15.00%, target: 35.00%), generating only **Rp 15,845,000,000** gross profit on **Rp 192,275,000,000** recognized revenue due to **29.26%** man-days overrun.
- **[CRITICAL] Client Margin Erosion (MARGIN_EROSION_RISK):** **8** enterprise client(s) breached the <15% gross margin floor (alongside **26** flagged project records): PT Telkom Indonesia (7.22% GM, 16.21% overrun); PT Indosat Ooredoo (14.25% GM, 19.16% overrun); PT Bukit Asam (12.85% GM, 17.88% overrun); PT Semen Indonesia (-0.48% GM, 38.27% overrun); PT Sinar Mas Agro (5.18% GM, 15.48% overrun); PT Jasa Marga (8.85% GM, 29.19% overrun); PT Garudafood Putra Putri (8.58% GM, 19.86% overrun); PT Indofood Sukses Makmur (0.70% GM, 15.88% overrun).
- **[CRITICAL] Delivery Scope Creep (SOP Violation):** Service line **ERP Implementation** recorded a man-days overrun rate of **29.26%** (threshold: >25.00%), consuming 35,286 actual man-days vs 27,299 estimated man-days.
- **[CRITICAL] Premature Billing (Revenue Recognition SOP Violation):** Detected **18** ERP billing records with `billed_amount_idr > 0` while `bast_status = 'Pending'` (threshold: >=5). All affected rows were isolated in `silver_quarantine`.
- **[HIGH] Unbilled Revenue Leakage:** **59** Closed Won deals remain unbilled more than 30 days after `closed_date`, representing **Rp 76,566,000,000** in unrecognized revenue at risk.
- **[HIGH] Upstream ERP Data Quality Degradation:** ERP quarantine rate reached **12.00%** (threshold: >5.00%), including **20** duplicate `invoice_id` submissions.
- **[MEDIUM] Working Capital / BAST-to-Cash Outlier:** Service line **ERP Implementation** averages **50.56 days** from BAST sign-off to cash receipt (warning threshold: >45.0 days; cross-line z-score: 1.64).
- **[CRITICAL] Compound Client Risk (Overrun / Leakage / Margin Erosion):** **7** enterprise client(s) triggered compound `CRITICAL` risk flags: PT Telkom Indonesia, PT Indosat Ooredoo, PT Bukit Asam, PT Semen Indonesia, PT Sinar Mas Agro, PT Jasa Marga, PT Adaro Energy.

## 4. High-Risk Client Watchlist (`gold_client_risk_summary`)

| Client Name | Risk Level | Recognized Revenue (IDR) | Gross Margin (%) | Unbilled Leakage (IDR) | Man-Days Overrun (%) | Risk Flags |
| :--- | :---: | ---: | ---: | ---: | ---: | :--- |
| PT Telkom Indonesia | `CRITICAL` | Rp 18,378,000,000 | 7.22% | Rp 9,576,000,000 | 16.21% | `UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Indosat Ooredoo | `CRITICAL` | Rp 20,437,000,000 | 14.25% | Rp 8,700,000,000 | 19.16% | `UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Bukit Asam | `CRITICAL` | Rp 15,845,000,000 | 12.85% | Rp 8,076,000,000 | 17.88% | `UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Semen Indonesia | `CRITICAL` | Rp 15,673,000,000 | -0.48% | Rp 6,916,000,000 | 38.27% | `SEVERE_MAN_DAYS_OVERRUN; UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Sinar Mas Agro | `CRITICAL` | Rp 7,344,000,000 | 5.18% | Rp 6,378,000,000 | 15.48% | `UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Jasa Marga | `CRITICAL` | Rp 26,169,000,000 | 8.85% | Rp 2,759,000,000 | 29.19% | `UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Adaro Energy | `CRITICAL` | Rp 22,717,000,000 | 22.39% | Rp 6,189,000,000 | 32.25% | `SEVERE_MAN_DAYS_OVERRUN; UNBILLED_DEAL_LEAKAGE` |
| PT Garudafood Putra Putri | `HIGH` | Rp 26,681,000,000 | 8.58% | Rp 0 | 19.86% | `MARGIN_EROSION_RISK` |
| PT Indofood Sukses Makmur | `HIGH` | Rp 17,910,000,000 | 0.70% | Rp 0 | 15.88% | `MARGIN_EROSION_RISK` |
| PT Pertamina Persero | `HIGH` | Rp 17,898,000,000 | 21.78% | Rp 11,502,000,000 | 18.60% | `UNBILLED_DEAL_LEAKAGE` |
| PT Mitra Adiperkasa | `HIGH` | Rp 12,959,000,000 | 24.96% | Rp 10,630,000,000 | 12.80% | `UNBILLED_DEAL_LEAKAGE` |
| PT United Tractors | `HIGH` | Rp 17,545,000,000 | 33.43% | Rp 5,840,000,000 | 3.72% | `UNBILLED_DEAL_LEAKAGE` |

## 5. Data Quality & Quarantine Breakdown (`silver_quarantine`)

- **Bronze CRM Deals:** `500` | **Bronze ERP Billing:** `450` | **Bronze Rate Cards:** `4`
- **Silver Rate Cards:** `4` | **Silver Clean Projects:** `523` | **Silver Quarantine:** `56`

| Source Table | Quarantine Reason | Record Count |
| :--- | :--- | ---: |
| `bronze_erp_billing` | `DUPLICATE_INVOICE_ID` | 20 |
| `bronze_erp_billing` | `PREMATURE_BILLING_PENDING_BAST` | 18 |
| `bronze_erp_billing` | `NEGATIVE_BILLED_AMOUNT` | 6 |
| `bronze_erp_billing` | `NULL_BILLED_AMOUNT` | 4 |
| `bronze_erp_billing` | `UNPARSEABLE_BAST_DATE` | 3 |
| `bronze_erp_billing` | `UNPARSEABLE_PAID_DATE` | 3 |
| `bronze_crm_deals` | `UNPARSEABLE_CLOSED_DATE` | 2 |

## 6. Executive Insights & Remediation Plan

### Executive Commentary
- **Revenue & P&L Profitability:** Clean recognized revenue stands at **Rp 402,245,000,000** against **Rp 326,705,800,000** in actual delivery COGS, yielding **Rp 75,539,200,000** gross profit (**18.78%** portfolio gross margin).
- **Margin Erosion & Scope Creep:** Overall man-days overrun is **18.24%**. Service line(s) breaching the >25% overrun threshold: **ERP Implementation**; service line(s) in `<15%` `MARGIN_EROSION_RISK`: **ERP Implementation**.
- **Unbilled Leakage & Cash Cycle:** **Rp 76,566,000,000** across **59** `Closed Won` deals remains unbilled past 30 days, while average BAST-to-Cash cycle is **33.51 days**.
- **Controls & Client Portfolio Risk:** Data governance isolated **56** defective/duplicate records in `silver_quarantine` with zero silent data loss. **12** out of **20** enterprise accounts are flagged (`CRITICAL`/`HIGH`), including **8** client(s) with `<15%` gross margin.

### Recommended Remediation Actions
1. **[FP&A / Delivery PMO — Margin Protection]** Freeze unapproved scope additions on service lines and clients with `MARGIN_EROSION_RISK` (<15% gross margin); require commercial Change Requests (CRs) and rate-card repricing on renewal.
2. **[Finance / ERP Controls]** Enforce a hard ERP billing gate blocking invoice creation whenever `bast_status = 'Pending'`, and add a unique constraint on `invoice_id` to eliminate duplicate submissions.
3. **[RevOps / Billing Operations]** Trigger immediate invoicing follow-ups with BDE owners for all Closed Won deals past the 30-day billing grace period to recover unbilled leakage.
4. **[Accounts Receivable]** Escalate collections on slow-paying service lines to compress the BAST-to-Cash cycle below the 45-day working-capital target.

---

## 7. Programmatic Verification Guardrail

Cross-checked **44** reported KPI & P&L values directly against fresh SQL queries on `warehouse/b2b_it.duckdb` (**44/44** exact matches).

| Verified Metric | DuckDB Ground Truth | Reported Value | Check |
| :--- | ---: | ---: | :---: |
| Recognized Revenue (IDR) | 402,245,000,000 | 402,245,000,000 | PASS |
| Actual Delivery Cost (IDR) | 326,705,800,000 | 326,705,800,000 | PASS |
| Gross Profit (IDR) | 75,539,200,000 | 75,539,200,000 | PASS |
| Actual Gross Margin (%) | 18.78 | 18.78 | PASS |
| Unbilled Revenue Leakage (IDR) | 76,566,000,000 | 76,566,000,000 | PASS |
| Man-Days Overrun Rate (%) | 18.24 | 18.24 | PASS |
| BAST-to-Cash Cycle (Days) | 33.51 | 33.51 | PASS |
| Silver Quarantine Records | 56 | 56 | PASS |
| Premature Billing Violations | 18 | 18 | PASS |
| Duplicate Invoice Submissions | 20 | 20 | PASS |
| Flagged High-Risk Clients | 12 | 12 | PASS |
| Margin Erosion Clients (<15% GM) | 8 | 8 | PASS |
| ERP Implementation - Deals | 123 | 123 | PASS |
| ERP Implementation - Recognized Revenue | 192,275,000,000 | 192,275,000,000 | PASS |
| ERP Implementation - Delivery Cost | 176,430,000,000 | 176,430,000,000 | PASS |
| ERP Implementation - Gross Profit | 15,845,000,000 | 15,845,000,000 | PASS |
| ERP Implementation - Gross Margin (%) | 8.24 | 8.24 | PASS |
| ERP Implementation - Unbilled Leakage | 33,768,000,000 | 33,768,000,000 | PASS |
| ERP Implementation - Overrun Rate (%) | 29.26 | 29.26 | PASS |
| ERP Implementation - BAST-to-Cash (Days) | 50.56 | 50.56 | PASS |
| Custom App Dev - Deals | 102 | 102 | PASS |
| Custom App Dev - Recognized Revenue | 77,582,000,000 | 77,582,000,000 | PASS |
| Custom App Dev - Delivery Cost | 55,385,400,000 | 55,385,400,000 | PASS |
| Custom App Dev - Gross Profit | 22,196,600,000 | 22,196,600,000 | PASS |
| Custom App Dev - Gross Margin (%) | 28.61 | 28.61 | PASS |
| Custom App Dev - Unbilled Leakage | 12,464,000,000 | 12,464,000,000 | PASS |
| Custom App Dev - Overrun Rate (%) | 13.37 | 13.37 | PASS |
| Custom App Dev - BAST-to-Cash (Days) | 32.69 | 32.69 | PASS |
| Managed Services - Deals | 148 | 148 | PASS |
| Managed Services - Recognized Revenue | 76,264,000,000 | 76,264,000,000 | PASS |
| Managed Services - Delivery Cost | 52,518,400,000 | 52,518,400,000 | PASS |
| Managed Services - Gross Profit | 23,745,600,000 | 23,745,600,000 | PASS |
| Managed Services - Gross Margin (%) | 31.14 | 31.14 | PASS |
| Managed Services - Unbilled Leakage | 16,221,000,000 | 16,221,000,000 | PASS |
| Managed Services - Overrun Rate (%) | 8.54 | 8.54 | PASS |
| Managed Services - BAST-to-Cash (Days) | 23.73 | 23.73 | PASS |
| Cloud Migration - Deals | 125 | 125 | PASS |
| Cloud Migration - Recognized Revenue | 56,124,000,000 | 56,124,000,000 | PASS |
| Cloud Migration - Delivery Cost | 42,372,000,000 | 42,372,000,000 | PASS |
| Cloud Migration - Gross Profit | 13,752,000,000 | 13,752,000,000 | PASS |
| Cloud Migration - Gross Margin (%) | 24.50 | 24.50 | PASS |
| Cloud Migration - Unbilled Leakage | 14,113,000,000 | 14,113,000,000 | PASS |
| Cloud Migration - Overrun Rate (%) | 8.29 | 8.29 | PASS |
| Cloud Migration - BAST-to-Cash (Days) | 30.12 | 30.12 | PASS |

**`VERIFICATION_STATUS: PASSED`**
