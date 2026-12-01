# Daily B2B IT Revenue & Operations Self-Audit Report

- **Generated At:** `2026-12-01 20:40:51`
- **Warehouse:** `warehouse/b2b_it.duckdb`
- **Semantic Layer:** `semantic_layer/metrics.yaml` (v1.3.0)
- **Audit Engine Mode:** `deterministic-template (no GEMINI_API_KEY)`

## 1. Executive KPI & P&L Summary

| KPI Metric | Value | Semantic Definition |
| :--- | ---: | :--- |
| Recognized Revenue (IDR) | Rp 423,060,000,000 | Total `billed_amount_idr` where `bast_status = 'Signed'` |
| Actual Delivery Cost (IDR) | Rp 342,859,400,000 | Total `actual_man_days * daily_cost_rate_idr` (COGS) |
| Gross Profit (IDR) | Rp 80,200,600,000 | `recognized_revenue_idr - actual_delivery_cost_idr` |
| Actual Gross Margin (%) | 18.96% | `(gross_profit_idr / recognized_revenue_idr) * 100` |
| Unbilled Revenue Leakage (IDR) | Rp 69,014,000,000 | `Closed Won` deals unbilled > 30 days (54 deals) |
| Man-Days Overrun Rate (%) | 19.91% | `(actual_man_days - estimated_man_days) / estimated_man_days` |
| BAST-to-Cash Cycle (Days) | 34.10 | Avg days from `bast_date` to `paid_date` for `Paid` invoices |
| Avg BAST Approval Duration (Days) | 13.65 | Avg days in `Pending`/`Revised` before `Signed` (20 transitions) |
| Stuck Pending/Revised Invoices | 55 | Active SCD2 invoices currently awaiting `Signed` BAST |
| Trapped Pending BAST Value (IDR) | Rp 73,770,000,000 | Contract/billed IDR trapped in `Pending`/`Revised` BAST |
| SCD2 Total History Rows | 472 | Total versions stored in `silver_project_status_history` |
| SCD2 Current Active Rows | 411 | Current invoice snapshots (`is_current = TRUE`) |
| SCD2 Historical Snapshots | 61 | Expired Day-1 snapshots preserved (`is_current = FALSE`) |
| Silver Quarantine Records | 56 | Defective/duplicate rows isolated without deletion |
| Premature Billing Violations | 18 | ERP rows with `billed_amount_idr > 0` while `bast_status = 'Pending'` |
| Duplicate Invoice Submissions | 20 | Duplicate `invoice_id` rows quarantined from Bronze ERP |
| Flagged High-Risk Clients | 12 | Clients with >30% overrun, unbilled leakage, or <15% margin |
| Margin Erosion Clients (<15% GM) | 7 | Clients flagged `MARGIN_EROSION_RISK` (30 projects) |

## 2. Service Line Performance & P&L (`gold_service_line_summary`)

| Service Line | Deals | Recognized Revenue (IDR) | Delivery Cost (IDR) | Gross Profit (IDR) | Gross Margin (%) | Unbilled Leakage (IDR) | Man-Days Overrun (%) | BAST-to-Cash (Days) | SOP / Margin Status |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| ERP Implementation | 123 | Rp 206,258,000,000 | Rp 185,490,000,000 | Rp 20,768,000,000 | 10.07% | Rp 30,692,000,000 | 31.22% | 51.95 | MARGIN_EROSION_RISK; OVERRUN >25% |
| Managed Services | 148 | Rp 79,397,000,000 | Rp 53,785,600,000 | Rp 25,611,400,000 | 32.26% | Rp 16,221,000,000 | 10.59% | 23.48 | OK |
| Custom App Dev | 102 | Rp 78,226,000,000 | Rp 59,299,800,000 | Rp 18,926,200,000 | 24.19% | Rp 10,079,000,000 | 13.41% | 34.93 | OK |
| Cloud Migration | 125 | Rp 59,179,000,000 | Rp 44,284,000,000 | Rp 14,895,000,000 | 25.17% | Rp 12,022,000,000 | 10.20% | 30.50 | OK |

## 3. BAST Approval Bottlenecks (`gold_bast_bottleneck_summary`)

| Service Line | Completed Transitions | Avg BAST Approval (Days) | Stuck BAST Invoices | Pending | Revised | Trapped Pending BAST (IDR) | Bottleneck Status |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| ERP Implementation | 6 | 22.00 | 14 | 7 | 7 | Rp 33,657,000,000 | BOTTLENECK_CRITICAL |
| Custom App Dev | 3 | 16.00 | 14 | 7 | 7 | Rp 16,772,000,000 | BOTTLENECK_CRITICAL |
| Cloud Migration | 3 | 9.67 | 14 | 9 | 5 | Rp 12,204,000,000 | OK |
| Managed Services | 8 | 8.00 | 13 | 3 | 10 | Rp 11,137,000,000 | OK |

## 4. Detected SOP Violations, Bottlenecks & Anomalies

- **[CRITICAL] BAST Approval Bottleneck (BOTTLENECK_CRITICAL):** Service line **ERP Implementation** breached BAST governance SLA with average BAST approval duration of **22.00 days** (threshold: >14.0 days) and **Rp 33,657,000,000** trapped in **14** stuck Pending/Revised invoices (threshold: >Rp 15,000,000,000).
- **[CRITICAL] BAST Approval Bottleneck (BOTTLENECK_CRITICAL):** Service line **Custom App Dev** breached BAST governance SLA with average BAST approval duration of **16.00 days** (threshold: >14.0 days) and **Rp 16,772,000,000** trapped in **14** stuck Pending/Revised invoices (threshold: >Rp 15,000,000,000).
- **[CRITICAL] Service-Line Margin Erosion (MARGIN_EROSION_RISK):** Service line **ERP Implementation** fell to **10.07%** gross margin (floor: <15.00%, target: 35.00%), generating only **Rp 20,768,000,000** gross profit on **Rp 206,258,000,000** recognized revenue due to **31.22%** man-days overrun.
- **[CRITICAL] Client Margin Erosion (MARGIN_EROSION_RISK):** **7** enterprise client(s) breached the <15% gross margin floor (alongside **30** flagged project records): PT Indosat Ooredoo (13.77% GM, 18.20% overrun); PT Pertamina Persero (-21.32% GM, 20.63% overrun); PT Semen Indonesia (0.56% GM, 35.48% overrun); PT Sinar Mas Agro (-64.33% GM, 21.53% overrun); PT Jasa Marga (12.51% GM, 29.65% overrun); PT Garudafood Putra Putri (13.95% GM, 26.52% overrun); PT Mayora Indah (7.66% GM, 19.21% overrun).
- **[CRITICAL] Delivery Scope Creep (SOP Violation):** Service line **ERP Implementation** recorded a man-days overrun rate of **31.22%** (threshold: >25.00%), consuming 37,098 actual man-days vs 28,271 estimated man-days.
- **[CRITICAL] Premature Billing (Revenue Recognition SOP Violation):** Detected **18** ERP billing records with `billed_amount_idr > 0` while `bast_status = 'Pending'` (threshold: >=5). All affected rows were isolated in `silver_quarantine`.
- **[HIGH] Unbilled Revenue Leakage:** **54** Closed Won deals remain unbilled more than 30 days after `closed_date`, representing **Rp 69,014,000,000** in unrecognized revenue at risk.
- **[HIGH] Upstream ERP Data Quality Degradation:** ERP quarantine rate reached **10.27%** (threshold: >5.00%), including **20** duplicate `invoice_id` submissions.
- **[MEDIUM] Working Capital / BAST-to-Cash Outlier:** Service line **ERP Implementation** averages **51.95 days** from BAST sign-off to cash receipt (warning threshold: >45.0 days; cross-line z-score: 1.60).
- **[CRITICAL] Compound Client Risk (Overrun / Leakage / Margin Erosion):** **6** enterprise client(s) triggered compound `CRITICAL` risk flags: PT Indosat Ooredoo, PT Pertamina Persero, PT Semen Indonesia, PT Sinar Mas Agro, PT Jasa Marga, PT Adaro Energy.

## 5. High-Risk Client Watchlist (`gold_client_risk_summary`)

| Client Name | Risk Level | Recognized Revenue (IDR) | Gross Margin (%) | Unbilled Leakage (IDR) | Man-Days Overrun (%) | Risk Flags |
| :--- | :---: | ---: | ---: | ---: | ---: | :--- |
| PT Indosat Ooredoo | `CRITICAL` | Rp 20,191,000,000 | 13.77% | Rp 8,700,000,000 | 18.20% | `UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Pertamina Persero | `CRITICAL` | Rp 14,347,000,000 | -21.32% | Rp 6,933,000,000 | 20.63% | `UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Semen Indonesia | `CRITICAL` | Rp 17,564,000,000 | 0.56% | Rp 6,916,000,000 | 35.48% | `SEVERE_MAN_DAYS_OVERRUN; UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Sinar Mas Agro | `CRITICAL` | Rp 4,461,000,000 | -64.33% | Rp 6,378,000,000 | 21.53% | `UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Jasa Marga | `CRITICAL` | Rp 28,474,000,000 | 12.51% | Rp 1,300,000,000 | 29.65% | `UNBILLED_DEAL_LEAKAGE; MARGIN_EROSION_RISK` |
| PT Adaro Energy | `CRITICAL` | Rp 26,072,000,000 | 23.15% | Rp 6,189,000,000 | 33.06% | `SEVERE_MAN_DAYS_OVERRUN; UNBILLED_DEAL_LEAKAGE` |
| PT Garudafood Putra Putri | `HIGH` | Rp 29,938,000,000 | 13.95% | Rp 0 | 26.52% | `MARGIN_EROSION_RISK` |
| PT Mayora Indah | `HIGH` | Rp 21,853,000,000 | 7.66% | Rp 0 | 19.21% | `MARGIN_EROSION_RISK` |
| PT Mitra Adiperkasa | `HIGH` | Rp 12,649,000,000 | 22.60% | Rp 10,630,000,000 | 14.18% | `UNBILLED_DEAL_LEAKAGE` |
| PT Telkom Indonesia | `HIGH` | Rp 25,533,000,000 | 31.86% | Rp 9,576,000,000 | 19.46% | `UNBILLED_DEAL_LEAKAGE` |
| PT Bukit Asam | `HIGH` | Rp 17,775,000,000 | 19.56% | Rp 7,444,000,000 | 19.05% | `UNBILLED_DEAL_LEAKAGE` |
| PT United Tractors | `HIGH` | Rp 19,586,000,000 | 37.57% | Rp 4,948,000,000 | 4.61% | `UNBILLED_DEAL_LEAKAGE` |

## 6. Data Quality, SCD2 & Quarantine Breakdown (`silver_quarantine`)

- **Bronze CRM Deals:** `500` | **Bronze ERP Day-1:** `450` | **Bronze ERP Day-2:** `76` | **Bronze Rate Cards:** `4`
- **Silver Rate Cards:** `4` | **Silver Clean Projects:** `528` | **Silver SCD2 History:** `472` | **Silver Quarantine:** `56`

| Source Table | Quarantine Reason | Record Count |
| :--- | :--- | ---: |
| `bronze_erp_billing` | `DUPLICATE_INVOICE_ID` | 20 |
| `bronze_erp_billing` | `PREMATURE_BILLING_PENDING_BAST` | 18 |
| `bronze_erp_billing` | `NEGATIVE_BILLED_AMOUNT` | 6 |
| `bronze_erp_billing` | `NULL_BILLED_AMOUNT` | 4 |
| `bronze_erp_billing` | `UNPARSEABLE_BAST_DATE` | 4 |
| `bronze_crm_deals` | `UNPARSEABLE_CLOSED_DATE` | 2 |
| `bronze_erp_billing` | `UNPARSEABLE_PAID_DATE` | 2 |

## 7. Executive Insights & Remediation Plan

### Executive Commentary
- **Revenue & P&L Profitability:** Post Day-2 incremental updates, clean recognized revenue stands at **Rp 423,060,000,000** against **Rp 342,859,400,000** in actual delivery COGS, yielding **Rp 80,200,600,000** gross profit (**18.96%** blended gross margin).
- **BAST Approval Bottlenecks (SCD Type 2):** Historical state tracking across **472** SCD2 snapshots (**61** prior versions expired, **411** active) measured **13.65 days** average approval cycle across **20** completed transitions, while **55** invoices remain stuck with **Rp 73,770,000,000** trapped in Pending/Revised BAST (bottlenecked lines: **ERP Implementation, Custom App Dev**).
- **Margin Erosion & Scope Creep:** Overall man-days overrun is **19.91%**. Service line(s) breaching >25% overrun: **ERP Implementation**; service line(s) in `<15%` `MARGIN_EROSION_RISK`: **ERP Implementation**.
- **Unbilled Leakage & Controls:** **Rp 69,014,000,000** across **54** `Closed Won` deals remains unbilled past 30 days. Zero-loss quarantine isolated **56** defective/duplicate records.

### Recommended Remediation Actions
1. **[Delivery PMO / Client Governance — Unblock BAST]** Establish a 14-day BAST sign-off escalation SLA and executive sponsor sign-off cadence for bottlenecked service lines to unlock trapped pending BAST revenue.
2. **[FP&A / Commercial — Margin Protection]** Freeze unapproved scope additions on service lines and clients with `MARGIN_EROSION_RISK` (<15% gross margin); enforce commercial Change Requests (CRs) before logging additional man-days.
3. **[Finance / ERP Controls]** Enforce a hard ERP billing gate blocking invoice creation whenever `bast_status = 'Pending'`, and add a unique constraint on `invoice_id` to eliminate duplicate submissions.
4. **[RevOps / Accounts Receivable]** Trigger invoicing follow-ups for Closed Won deals past 30 days and tighten AR collections on service lines exceeding 45 days BAST-to-Cash.

---

## 8. Programmatic Verification Guardrail

Cross-checked **66** reported KPI, P&L, SCD2, and BAST bottleneck values directly against fresh SQL queries on `warehouse/b2b_it.duckdb` (**66/66** exact matches).

| Verified Metric | DuckDB Ground Truth | Reported Value | Check |
| :--- | ---: | ---: | :---: |
| Recognized Revenue (IDR) | 423,060,000,000 | 423,060,000,000 | PASS |
| Actual Delivery Cost (IDR) | 342,859,400,000 | 342,859,400,000 | PASS |
| Gross Profit (IDR) | 80,200,600,000 | 80,200,600,000 | PASS |
| Actual Gross Margin (%) | 18.96 | 18.96 | PASS |
| Unbilled Revenue Leakage (IDR) | 69,014,000,000 | 69,014,000,000 | PASS |
| Man-Days Overrun Rate (%) | 19.91 | 19.91 | PASS |
| BAST-to-Cash Cycle (Days) | 34.10 | 34.10 | PASS |
| Avg BAST Approval Duration (Days) | 13.65 | 13.65 | PASS |
| Stuck Pending/Revised Invoices | 55 | 55 | PASS |
| Trapped Pending BAST Value (IDR) | 73,770,000,000 | 73,770,000,000 | PASS |
| SCD2 Total History Rows | 472 | 472 | PASS |
| SCD2 Current Active Rows | 411 | 411 | PASS |
| SCD2 Historical Snapshots | 61 | 61 | PASS |
| Silver Quarantine Records | 56 | 56 | PASS |
| Premature Billing Violations | 18 | 18 | PASS |
| Duplicate Invoice Submissions | 20 | 20 | PASS |
| Flagged High-Risk Clients | 12 | 12 | PASS |
| Margin Erosion Clients (<15% GM) | 7 | 7 | PASS |
| ERP Implementation - Deals | 123 | 123 | PASS |
| ERP Implementation - Recognized Revenue | 206,258,000,000 | 206,258,000,000 | PASS |
| ERP Implementation - Delivery Cost | 185,490,000,000 | 185,490,000,000 | PASS |
| ERP Implementation - Gross Profit | 20,768,000,000 | 20,768,000,000 | PASS |
| ERP Implementation - Gross Margin (%) | 10.07 | 10.07 | PASS |
| ERP Implementation - Unbilled Leakage | 30,692,000,000 | 30,692,000,000 | PASS |
| ERP Implementation - Overrun Rate (%) | 31.22 | 31.22 | PASS |
| ERP Implementation - BAST-to-Cash (Days) | 51.95 | 51.95 | PASS |
| Managed Services - Deals | 148 | 148 | PASS |
| Managed Services - Recognized Revenue | 79,397,000,000 | 79,397,000,000 | PASS |
| Managed Services - Delivery Cost | 53,785,600,000 | 53,785,600,000 | PASS |
| Managed Services - Gross Profit | 25,611,400,000 | 25,611,400,000 | PASS |
| Managed Services - Gross Margin (%) | 32.26 | 32.26 | PASS |
| Managed Services - Unbilled Leakage | 16,221,000,000 | 16,221,000,000 | PASS |
| Managed Services - Overrun Rate (%) | 10.59 | 10.59 | PASS |
| Managed Services - BAST-to-Cash (Days) | 23.48 | 23.48 | PASS |
| Custom App Dev - Deals | 102 | 102 | PASS |
| Custom App Dev - Recognized Revenue | 78,226,000,000 | 78,226,000,000 | PASS |
| Custom App Dev - Delivery Cost | 59,299,800,000 | 59,299,800,000 | PASS |
| Custom App Dev - Gross Profit | 18,926,200,000 | 18,926,200,000 | PASS |
| Custom App Dev - Gross Margin (%) | 24.19 | 24.19 | PASS |
| Custom App Dev - Unbilled Leakage | 10,079,000,000 | 10,079,000,000 | PASS |
| Custom App Dev - Overrun Rate (%) | 13.41 | 13.41 | PASS |
| Custom App Dev - BAST-to-Cash (Days) | 34.93 | 34.93 | PASS |
| Cloud Migration - Deals | 125 | 125 | PASS |
| Cloud Migration - Recognized Revenue | 59,179,000,000 | 59,179,000,000 | PASS |
| Cloud Migration - Delivery Cost | 44,284,000,000 | 44,284,000,000 | PASS |
| Cloud Migration - Gross Profit | 14,895,000,000 | 14,895,000,000 | PASS |
| Cloud Migration - Gross Margin (%) | 25.17 | 25.17 | PASS |
| Cloud Migration - Unbilled Leakage | 12,022,000,000 | 12,022,000,000 | PASS |
| Cloud Migration - Overrun Rate (%) | 10.20 | 10.20 | PASS |
| Cloud Migration - BAST-to-Cash (Days) | 30.50 | 30.50 | PASS |
| ERP Implementation - BAST Transitions | 6 | 6 | PASS |
| ERP Implementation - Avg BAST Approval (Days) | 22 | 22 | PASS |
| ERP Implementation - Stuck BAST Invoices | 14 | 14 | PASS |
| ERP Implementation - Trapped Pending BAST (IDR) | 33,657,000,000 | 33,657,000,000 | PASS |
| Custom App Dev - BAST Transitions | 3 | 3 | PASS |
| Custom App Dev - Avg BAST Approval (Days) | 16 | 16 | PASS |
| Custom App Dev - Stuck BAST Invoices | 14 | 14 | PASS |
| Custom App Dev - Trapped Pending BAST (IDR) | 16,772,000,000 | 16,772,000,000 | PASS |
| Cloud Migration - BAST Transitions | 3 | 3 | PASS |
| Cloud Migration - Avg BAST Approval (Days) | 9.67 | 9.67 | PASS |
| Cloud Migration - Stuck BAST Invoices | 14 | 14 | PASS |
| Cloud Migration - Trapped Pending BAST (IDR) | 12,204,000,000 | 12,204,000,000 | PASS |
| Managed Services - BAST Transitions | 8 | 8 | PASS |
| Managed Services - Avg BAST Approval (Days) | 8 | 8 | PASS |
| Managed Services - Stuck BAST Invoices | 13 | 13 | PASS |
| Managed Services - Trapped Pending BAST (IDR) | 11,137,000,000 | 11,137,000,000 | PASS |

**`VERIFICATION_STATUS: PASSED`**
