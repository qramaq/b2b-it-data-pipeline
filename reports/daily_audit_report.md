# Daily B2B IT Revenue & Operations Self-Audit Report

- **Generated At:** `2026-12-01 14:46:15`
- **Warehouse:** `warehouse/b2b_it.duckdb`
- **Semantic Layer:** `semantic_layer/metrics.yaml` (v1.0.0)
- **Audit Engine Mode:** `deterministic-template (no GEMINI_API_KEY)`

## 1. Executive KPI Summary

| KPI Metric | Value | Semantic Definition |
| :--- | ---: | :--- |
| Recognized Revenue (IDR) | Rp 402,245,000,000 | Total `billed_amount_idr` where `bast_status = 'Signed'` |
| Unbilled Revenue Leakage (IDR) | Rp 76,566,000,000 | `Closed Won` deals unbilled > 30 days (59 deals) |
| Man-Days Overrun Rate (%) | 18.24% | `(actual_man_days - estimated_man_days) / estimated_man_days` |
| BAST-to-Cash Cycle (Days) | 33.51 | Avg days from `bast_date` to `paid_date` for `Paid` invoices |
| Silver Quarantine Records | 56 | Defective/duplicate rows isolated without deletion |
| Premature Billing Violations | 18 | ERP rows with `billed_amount_idr > 0` while `bast_status = 'Pending'` |
| Duplicate Invoice Submissions | 20 | Duplicate `invoice_id` rows quarantined from Bronze ERP |
| Flagged High-Risk Clients | 10 | Clients with >30% overrun or unbilled deal leakage |

## 2. Service Line Performance (`gold_service_line_summary`)

| Service Line | Deals | Recognized Revenue (IDR) | Unbilled Leakage (IDR) | Man-Days Overrun (%) | BAST-to-Cash (Days) | SOP Status |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| ERP Implementation | 123 | Rp 192,275,000,000 | Rp 33,768,000,000 | 29.26% | 50.56 | ANOMALY (>25%) |
| Custom App Dev | 102 | Rp 77,582,000,000 | Rp 12,464,000,000 | 13.37% | 32.69 | OK |
| Managed Services | 148 | Rp 76,264,000,000 | Rp 16,221,000,000 | 8.54% | 23.73 | OK |
| Cloud Migration | 125 | Rp 56,124,000,000 | Rp 14,113,000,000 | 8.29% | 30.12 | OK |

## 3. Detected SOP Violations & Statistical Anomalies

- **[CRITICAL] Delivery Scope Creep (SOP Violation):** Service line **ERP Implementation** recorded a man-days overrun rate of **29.26%** (threshold: >25.00%), consuming 35,286 actual man-days vs 27,299 estimated man-days.
- **[CRITICAL] Premature Billing (Revenue Recognition SOP Violation):** Detected **18** ERP billing records with `billed_amount_idr > 0` while `bast_status = 'Pending'` (threshold: >=5). All affected rows were isolated in `silver_quarantine`.
- **[HIGH] Unbilled Revenue Leakage:** **59** Closed Won deals remain unbilled more than 30 days after `closed_date`, representing **Rp 76,566,000,000** in unrecognized revenue at risk.
- **[HIGH] Upstream ERP Data Quality Degradation:** ERP quarantine rate reached **12.00%** (threshold: >5.00%), including **20** duplicate `invoice_id` submissions.
- **[MEDIUM] Working Capital / BAST-to-Cash Outlier:** Service line **ERP Implementation** averages **50.56 days** from BAST sign-off to cash receipt (warning threshold: >45.0 days; cross-line z-score: 1.64).
- **[CRITICAL] Compound Client Risk (Overrun + Unbilled Leakage):** **2** enterprise client(s) triggered both severe man-days overrun (>30%) and unbilled deal leakage: PT Semen Indonesia, PT Adaro Energy.

## 4. High-Risk Client Watchlist (`gold_client_risk_summary`)

| Client Name | Risk Level | Recognized Revenue (IDR) | Unbilled Leakage (IDR) | Man-Days Overrun (%) | Risk Flags |
| :--- | :---: | ---: | ---: | ---: | :--- |
| PT Semen Indonesia | `CRITICAL` | Rp 15,673,000,000 | Rp 6,916,000,000 | 38.27% | `SEVERE_MAN_DAYS_OVERRUN; UNBILLED_DEAL_LEAKAGE` |
| PT Adaro Energy | `CRITICAL` | Rp 22,717,000,000 | Rp 6,189,000,000 | 32.25% | `SEVERE_MAN_DAYS_OVERRUN; UNBILLED_DEAL_LEAKAGE` |
| PT Pertamina Persero | `HIGH` | Rp 17,898,000,000 | Rp 11,502,000,000 | 18.60% | `UNBILLED_DEAL_LEAKAGE` |
| PT Mitra Adiperkasa | `HIGH` | Rp 12,959,000,000 | Rp 10,630,000,000 | 12.80% | `UNBILLED_DEAL_LEAKAGE` |
| PT Telkom Indonesia | `HIGH` | Rp 18,378,000,000 | Rp 9,576,000,000 | 16.21% | `UNBILLED_DEAL_LEAKAGE` |
| PT Indosat Ooredoo | `HIGH` | Rp 20,437,000,000 | Rp 8,700,000,000 | 19.16% | `UNBILLED_DEAL_LEAKAGE` |
| PT Bukit Asam | `HIGH` | Rp 15,845,000,000 | Rp 8,076,000,000 | 17.88% | `UNBILLED_DEAL_LEAKAGE` |
| PT Sinar Mas Agro | `HIGH` | Rp 7,344,000,000 | Rp 6,378,000,000 | 15.48% | `UNBILLED_DEAL_LEAKAGE` |
| PT United Tractors | `HIGH` | Rp 17,545,000,000 | Rp 5,840,000,000 | 3.72% | `UNBILLED_DEAL_LEAKAGE` |
| PT Jasa Marga | `HIGH` | Rp 26,169,000,000 | Rp 2,759,000,000 | 29.19% | `UNBILLED_DEAL_LEAKAGE` |

## 5. Data Quality & Quarantine Breakdown (`silver_quarantine`)

- **Bronze CRM Deals:** `500` | **Bronze ERP Billing:** `450`
- **Silver Clean Projects:** `523` | **Silver Quarantine:** `56`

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
- **Revenue Recognition & Leakage:** Clean recognized revenue stands at **Rp 402,245,000,000**, while **Rp 76,566,000,000** across **59** `Closed Won` deals remains unbilled beyond the 30-day SLA window.
- **Delivery Margin Pressure:** Overall man-days overrun is **18.24%**. Service line(s) breaching the 25% governance threshold: **ERP Implementation**.
- **Cash Conversion & Controls:** Average BAST-to-Cash cycle is **33.51 days**. Data governance isolated **56** defective/duplicate records in `silver_quarantine` (including **18** premature billing attempts and **20** duplicate invoices) with zero silent data loss.
- **Client Portfolio Risk:** **10** out of **20** normalized enterprise accounts are flagged as `CRITICAL` or `HIGH` risk.

### Recommended Remediation Actions
1. **[Finance / ERP Controls]** Enforce a hard ERP billing gate blocking invoice creation whenever `bast_status = 'Pending'`, and add a unique constraint on `invoice_id` to eliminate duplicate submissions.
2. **[RevOps / Billing Operations]** Trigger immediate invoicing follow-ups with BDE owners for all Closed Won deals past the 30-day billing grace period to recover unbilled leakage.
3. **[Delivery PMO]** Conduct scope-change and timesheet governance reviews for service lines exceeding 25% man-days overrun and clients exceeding 30% overrun, requiring formal Change Requests (CRs) before additional effort.
4. **[Accounts Receivable]** Escalate collections on slow-paying service lines to compress the BAST-to-Cash cycle below the 45-day working-capital target.

---

## 7. Programmatic Verification Guardrail

Cross-checked **28** reported KPI values directly against fresh SQL queries on `warehouse/b2b_it.duckdb` (**28/28** exact matches).

| Verified Metric | DuckDB Ground Truth | Reported Value | Check |
| :--- | ---: | ---: | :---: |
| Recognized Revenue (IDR) | 402,245,000,000 | 402,245,000,000 | PASS |
| Unbilled Revenue Leakage (IDR) | 76,566,000,000 | 76,566,000,000 | PASS |
| Man-Days Overrun Rate (%) | 18.24 | 18.24 | PASS |
| BAST-to-Cash Cycle (Days) | 33.51 | 33.51 | PASS |
| Silver Quarantine Records | 56 | 56 | PASS |
| Premature Billing Violations | 18 | 18 | PASS |
| Duplicate Invoice Submissions | 20 | 20 | PASS |
| Flagged High-Risk Clients | 10 | 10 | PASS |
| ERP Implementation - Deals | 123 | 123 | PASS |
| ERP Implementation - Recognized Revenue | 192,275,000,000 | 192,275,000,000 | PASS |
| ERP Implementation - Unbilled Leakage | 33,768,000,000 | 33,768,000,000 | PASS |
| ERP Implementation - Overrun Rate (%) | 29.26 | 29.26 | PASS |
| ERP Implementation - BAST-to-Cash (Days) | 50.56 | 50.56 | PASS |
| Custom App Dev - Deals | 102 | 102 | PASS |
| Custom App Dev - Recognized Revenue | 77,582,000,000 | 77,582,000,000 | PASS |
| Custom App Dev - Unbilled Leakage | 12,464,000,000 | 12,464,000,000 | PASS |
| Custom App Dev - Overrun Rate (%) | 13.37 | 13.37 | PASS |
| Custom App Dev - BAST-to-Cash (Days) | 32.69 | 32.69 | PASS |
| Managed Services - Deals | 148 | 148 | PASS |
| Managed Services - Recognized Revenue | 76,264,000,000 | 76,264,000,000 | PASS |
| Managed Services - Unbilled Leakage | 16,221,000,000 | 16,221,000,000 | PASS |
| Managed Services - Overrun Rate (%) | 8.54 | 8.54 | PASS |
| Managed Services - BAST-to-Cash (Days) | 23.73 | 23.73 | PASS |
| Cloud Migration - Deals | 125 | 125 | PASS |
| Cloud Migration - Recognized Revenue | 56,124,000,000 | 56,124,000,000 | PASS |
| Cloud Migration - Unbilled Leakage | 14,113,000,000 | 14,113,000,000 | PASS |
| Cloud Migration - Overrun Rate (%) | 8.29 | 8.29 | PASS |
| Cloud Migration - BAST-to-Cash (Days) | 30.12 | 30.12 | PASS |

**`VERIFICATION_STATUS: PASSED`**
