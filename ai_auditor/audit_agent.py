"""
Self-Auditing AI & Statistical Governance Agent.

Reads Gold tables, Silver Quarantine metrics, SCD Type 2 history, and
semantic_layer/metrics.yaml from warehouse/b2b_it.duckdb, detects SOP violations,
margin erosion (<15% GM), BAST approval bottlenecks (>14 days or >Rp 15B trapped),
and statistical anomalies, generates reports/daily_audit_report.md (using
google-genai if GEMINI_API_KEY is configured, with a deterministic executive
fallback), and runs a strict programmatic Verification Guardrail against DuckDB
before appending VERIFICATION_STATUS: PASSED or FAILED.
"""

from __future__ import annotations

import json
import math
import os
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import yaml


def load_semantic_layer(metrics_path: Path) -> dict[str, Any]:
    with metrics_path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def fmt_idr(amount: int | float) -> str:
    val = int(round(amount))
    if val < 0:
        return f"-Rp {abs(val):,}"
    return f"Rp {val:,}"


def fetch_ground_truth(db_path: Path, semantic_cfg: dict[str, Any]) -> dict[str, Any]:
    """Query DuckDB directly for all executive KPIs, P&L, SCD2 history, BAST bottlenecks, and Quarantine stats."""
    metrics = semantic_cfg["metrics"]
    recognized_expr = metrics["recognized_revenue_idr"]["sql_expression"]
    bast_to_cash_expr = metrics["bast_to_cash_days"]["sql_expression"]
    overrun_expr = metrics["man_days_overrun_rate"]["sql_expression"]
    delivery_cost_expr = metrics["actual_delivery_cost_idr"]["sql_expression"]
    gross_margin_expr = metrics["actual_gross_margin_pct"]["sql_expression"]
    avg_bast_approval_expr = metrics["avg_bast_approval_days"]["sql_expression"]

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        # Table row counts
        table_counts: dict[str, int] = {}
        for tbl in [
            "bronze_crm_deals",
            "bronze_erp_billing",
            "bronze_erp_billing_day2",
            "bronze_rate_cards",
            "silver_rate_cards",
            "silver_clean_projects",
            "silver_project_status_history",
            "silver_quarantine",
            "gold_service_line_summary",
            "gold_client_risk_summary",
            "gold_bast_bottleneck_summary",
        ]:
            table_counts[tbl] = int(con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])

        # Overall Executive KPIs + P&L computed directly from Silver via semantic layer
        exec_row = con.execute(
            f"""
            WITH deal_grain AS (
                SELECT
                    deal_id,
                    ANY_VALUE(deal_value_idr) AS deal_value_idr,
                    ANY_VALUE(estimated_man_days) AS estimated_man_days,
                    SUM(actual_man_days) AS total_actual_man_days,
                    BOOL_OR(is_unbilled_leakage) AS is_unbilled_leakage
                FROM silver_clean_projects
                GROUP BY deal_id
            ),
            deal_totals AS (
                SELECT
                    COALESCE(SUM(CASE WHEN is_unbilled_leakage THEN deal_value_idr ELSE 0 END), 0)::BIGINT AS unbilled_revenue_leakage_idr,
                    SUM(CASE WHEN is_unbilled_leakage THEN 1 ELSE 0 END)::BIGINT AS unbilled_leakage_deal_count,
                    {overrun_expr} AS man_days_overrun_rate
                FROM (
                    SELECT
                        deal_value_idr,
                        CASE WHEN total_actual_man_days IS NOT NULL THEN estimated_man_days ELSE NULL END AS estimated_man_days,
                        total_actual_man_days,
                        is_unbilled_leakage
                    FROM deal_grain
                ) d
            ),
            invoice_totals AS (
                SELECT
                    ({recognized_expr})::BIGINT AS recognized_revenue_idr,
                    ({delivery_cost_expr})::BIGINT AS actual_delivery_cost_idr,
                    {bast_to_cash_expr} AS bast_to_cash_days
                FROM silver_clean_projects
            ),
            pnl_totals AS (
                SELECT
                    recognized_revenue_idr,
                    actual_delivery_cost_idr,
                    (recognized_revenue_idr - actual_delivery_cost_idr)::BIGINT AS gross_profit_idr,
                    {gross_margin_expr} AS actual_gross_margin_pct,
                    bast_to_cash_days
                FROM invoice_totals
            )
            SELECT
                p.recognized_revenue_idr,
                d.unbilled_revenue_leakage_idr,
                d.unbilled_leakage_deal_count,
                d.man_days_overrun_rate,
                p.bast_to_cash_days,
                p.actual_delivery_cost_idr,
                p.gross_profit_idr,
                p.actual_gross_margin_pct
            FROM pnl_totals p
            CROSS JOIN deal_totals d;
            """
        ).fetchone()

        # SCD Type 2 History Stats & Overall BAST Approval Duration
        scd2_row = con.execute(
            """
            SELECT
                COUNT(*)::BIGINT AS total_rows,
                SUM(CASE WHEN is_current THEN 1 ELSE 0 END)::BIGINT AS current_rows,
                SUM(CASE WHEN NOT is_current THEN 1 ELSE 0 END)::BIGINT AS historical_rows,
                COUNT(DISTINCT CASE WHEN NOT is_current THEN invoice_id END)::BIGINT AS changed_invoices
            FROM silver_project_status_history;
            """
        ).fetchone()

        bast_overall_row = con.execute(
            f"""
            WITH transitions AS (
                SELECT
                    {avg_bast_approval_expr} AS overall_avg_bast_approval_days,
                    COUNT(*)::BIGINT AS total_completed_transitions
                FROM silver_project_status_history h_prev
                JOIN silver_project_status_history h_curr
                    ON h_prev.invoice_id = h_curr.invoice_id
                   AND h_prev.valid_to = h_curr.valid_from
                WHERE h_prev.bast_status IN ('Pending', 'Revised')
                  AND h_curr.bast_status = 'Signed'
            ),
            stuck AS (
                SELECT
                    COALESCE(SUM(stuck_bast_invoice_count), 0)::BIGINT AS total_stuck_invoices,
                    COALESCE(SUM(trapped_pending_bast_idr), 0)::BIGINT AS total_trapped_bast_idr
                FROM gold_bast_bottleneck_summary
            )
            SELECT
                t.overall_avg_bast_approval_days,
                t.total_completed_transitions,
                s.total_stuck_invoices,
                s.total_trapped_bast_idr
            FROM transitions t
            CROSS JOIN stuck s;
            """
        ).fetchone()

        margin_erosion_projects_count = int(
            con.execute(
                """
                SELECT COUNT(DISTINCT deal_id)
                FROM silver_clean_projects
                WHERE margin_risk_flag = 'MARGIN_EROSION_RISK'
                """
            ).fetchone()[0]
        )

        # Quarantine breakdown
        quar_reasons_rows = con.execute(
            """
            SELECT
                source_table,
                quarantine_reason,
                COUNT(*)::BIGINT AS record_count
            FROM silver_quarantine
            GROUP BY source_table, quarantine_reason
            ORDER BY record_count DESC, source_table, quarantine_reason;
            """
        ).fetchall()

        premature_billing_count = int(
            con.execute(
                """
                SELECT COUNT(*)
                FROM silver_quarantine
                WHERE quarantine_reason LIKE '%PREMATURE_BILLING_PENDING_BAST%'
                """
            ).fetchone()[0]
        )

        duplicate_invoice_count = int(
            con.execute(
                """
                SELECT COUNT(*)
                FROM silver_quarantine
                WHERE quarantine_reason LIKE '%DUPLICATE_INVOICE_ID%'
                """
            ).fetchone()[0]
        )

        # Gold Service Line Summary (including P&L & Margin Risk)
        sl_rows = con.execute(
            """
            SELECT
                service_line,
                total_deals,
                closed_won_deals,
                billed_deals,
                unbilled_leakage_deals,
                recognized_revenue_idr,
                unbilled_revenue_leakage_idr,
                daily_cost_rate_idr,
                target_gross_margin_pct,
                actual_delivery_cost_idr,
                gross_profit_idr,
                actual_gross_margin_pct,
                total_estimated_man_days,
                total_actual_man_days,
                man_days_overrun_rate,
                bast_to_cash_days,
                overrun_anomaly_flag,
                margin_erosion_flag,
                margin_risk_flag
            FROM gold_service_line_summary
            ORDER BY recognized_revenue_idr DESC;
            """
        ).fetchall()

        service_lines = [
            {
                "service_line": r[0],
                "total_deals": int(r[1]),
                "closed_won_deals": int(r[2]),
                "billed_deals": int(r[3]),
                "unbilled_leakage_deals": int(r[4]),
                "recognized_revenue_idr": int(r[5]),
                "unbilled_revenue_leakage_idr": int(r[6]),
                "daily_cost_rate_idr": int(r[7]),
                "target_gross_margin_pct": round(float(r[8]), 2),
                "actual_delivery_cost_idr": int(r[9]),
                "gross_profit_idr": int(r[10]),
                "actual_gross_margin_pct": round(float(r[11]), 2) if r[11] is not None else 0.0,
                "total_estimated_man_days": int(r[12]),
                "total_actual_man_days": int(r[13]),
                "man_days_overrun_rate": round(float(r[14]), 2),
                "bast_to_cash_days": round(float(r[15]), 2),
                "overrun_anomaly_flag": bool(r[16]),
                "margin_erosion_flag": bool(r[17]),
                "margin_risk_flag": str(r[18]),
            }
            for r in sl_rows
        ]

        # Gold BAST Bottleneck Summary
        bn_rows = con.execute(
            """
            SELECT
                service_line,
                completed_bast_transitions,
                avg_bast_approval_days,
                stuck_bast_invoice_count,
                stuck_pending_count,
                stuck_revised_count,
                trapped_pending_bast_idr,
                duration_bottleneck_flag,
                trapped_value_bottleneck_flag,
                bottleneck_status
            FROM gold_bast_bottleneck_summary
            ORDER BY trapped_pending_bast_idr DESC, avg_bast_approval_days DESC;
            """
        ).fetchall()

        bast_bottlenecks = [
            {
                "service_line": r[0],
                "completed_bast_transitions": int(r[1]),
                "avg_bast_approval_days": round(float(r[2]), 2),
                "stuck_bast_invoice_count": int(r[3]),
                "stuck_pending_count": int(r[4]),
                "stuck_revised_count": int(r[5]),
                "trapped_pending_bast_idr": int(r[6]),
                "duration_bottleneck_flag": bool(r[7]),
                "trapped_value_bottleneck_flag": bool(r[8]),
                "bottleneck_status": str(r[9]),
            }
            for r in bn_rows
        ]

        # Gold Client Risk Summary (including P&L & Margin Risk)
        client_rows = con.execute(
            """
            SELECT
                client_name,
                total_deals,
                closed_won_deals,
                recognized_revenue_idr,
                unbilled_revenue_leakage_idr,
                unbilled_leakage_deal_count,
                actual_delivery_cost_idr,
                gross_profit_idr,
                actual_gross_margin_pct,
                man_days_overrun_rate,
                bast_to_cash_days,
                has_severe_overrun,
                has_unbilled_leakage,
                has_margin_erosion,
                risk_level,
                risk_flags
            FROM gold_client_risk_summary
            ORDER BY
                CASE risk_level WHEN 'CRITICAL' THEN 1 WHEN 'HIGH' THEN 2 ELSE 3 END,
                has_margin_erosion DESC,
                unbilled_revenue_leakage_idr DESC,
                man_days_overrun_rate DESC;
            """
        ).fetchall()

        clients = [
            {
                "client_name": r[0],
                "total_deals": int(r[1]),
                "closed_won_deals": int(r[2]),
                "recognized_revenue_idr": int(r[3]),
                "unbilled_revenue_leakage_idr": int(r[4]),
                "unbilled_leakage_deal_count": int(r[5]),
                "actual_delivery_cost_idr": int(r[6]),
                "gross_profit_idr": int(r[7]),
                "actual_gross_margin_pct": round(float(r[8]), 2) if r[8] is not None else 0.0,
                "man_days_overrun_rate": round(float(r[9]), 2),
                "bast_to_cash_days": round(float(r[10]), 2),
                "has_severe_overrun": bool(r[11]),
                "has_unbilled_leakage": bool(r[12]),
                "has_margin_erosion": bool(r[13]),
                "risk_level": r[14],
                "risk_flags": r[15],
            }
            for r in client_rows
        ]

        flagged_clients = [c for c in clients if c["risk_level"] in ("CRITICAL", "HIGH")]
        margin_erosion_clients = [c for c in clients if c["has_margin_erosion"]]

        erp_quarantine_count = int(
            con.execute(
                """
                SELECT COUNT(*)
                FROM silver_quarantine
                WHERE source_table IN ('bronze_erp_billing', 'bronze_erp_billing_day2')
                """
            ).fetchone()[0]
        )
        total_erp_bronze = max(1, table_counts["bronze_erp_billing"] + table_counts["bronze_erp_billing_day2"])
        erp_quarantine_rate_pct = round((erp_quarantine_count * 100.0) / total_erp_bronze, 2)

        return {
            "table_counts": table_counts,
            "executive_kpis": {
                "recognized_revenue_idr": int(exec_row[0]),
                "actual_delivery_cost_idr": int(exec_row[5]),
                "gross_profit_idr": int(exec_row[6]),
                "actual_gross_margin_pct": round(float(exec_row[7]), 2),
                "unbilled_revenue_leakage_idr": int(exec_row[1]),
                "unbilled_leakage_deal_count": int(exec_row[2]),
                "man_days_overrun_rate": round(float(exec_row[3]), 2),
                "bast_to_cash_days": round(float(exec_row[4]), 2),
                "avg_bast_approval_days": round(float(bast_overall_row[0]), 2),
                "completed_bast_transitions": int(bast_overall_row[1]),
                "stuck_bast_invoice_count": int(bast_overall_row[2]),
                "trapped_pending_bast_idr": int(bast_overall_row[3]),
                "scd2_total_rows": int(scd2_row[0]),
                "scd2_current_rows": int(scd2_row[1]),
                "scd2_historical_rows": int(scd2_row[2]),
                "scd2_changed_invoices": int(scd2_row[3]),
                "total_quarantined_records": table_counts["silver_quarantine"],
                "premature_billing_count": premature_billing_count,
                "duplicate_invoice_count": duplicate_invoice_count,
                "erp_quarantine_rate_pct": erp_quarantine_rate_pct,
                "flagged_high_risk_clients": len(flagged_clients),
                "margin_erosion_clients_count": len(margin_erosion_clients),
                "margin_erosion_projects_count": margin_erosion_projects_count,
            },
            "quarantine_breakdown": [
                {"source_table": r[0], "quarantine_reason": r[1], "record_count": int(r[2])}
                for r in quar_reasons_rows
            ],
            "service_lines": service_lines,
            "bast_bottlenecks": bast_bottlenecks,
            "flagged_clients": flagged_clients,
            "margin_erosion_clients": margin_erosion_clients,
            "total_clients": len(clients),
        }
    finally:
        con.close()


def detect_anomalies_and_violations(
    truth: dict[str, Any], semantic_cfg: dict[str, Any]
) -> list[dict[str, str]]:
    """Detect SOP violations, severe margin erosion (<15% GM), BAST bottlenecks, and statistical anomalies."""
    gov = semantic_cfg["governance"]
    sl_overrun_thresh = float(gov["service_line_overrun_threshold_pct"])
    margin_thresh = float(gov["margin_erosion_threshold_pct"])
    bast_days_thresh = float(gov["bast_approval_bottleneck_days"])
    trapped_idr_thresh = int(gov["trapped_pending_bast_threshold_idr"])
    premature_thresh = int(gov["premature_billing_sop_threshold_count"])
    cash_warn_days = float(gov["bast_to_cash_warning_days"])
    quar_warn_pct = float(gov["quarantine_rate_warning_pct"])

    findings: list[dict[str, str]] = []
    kpis = truth["executive_kpis"]

    # 1. BAST Approval Bottlenecks (>14 days duration OR >Rp 15B trapped pending BAST)
    for bn in truth["bast_bottlenecks"]:
        if bn["duration_bottleneck_flag"] or bn["trapped_value_bottleneck_flag"]:
            triggers = []
            if bn["duration_bottleneck_flag"]:
                triggers.append(
                    f"average BAST approval duration of **{bn['avg_bast_approval_days']:.2f} days** "
                    f"(threshold: >{bast_days_thresh:.1f} days)"
                )
            if bn["trapped_value_bottleneck_flag"]:
                triggers.append(
                    f"**{fmt_idr(bn['trapped_pending_bast_idr'])}** trapped in **{bn['stuck_bast_invoice_count']}** "
                    f"stuck Pending/Revised invoices (threshold: >{fmt_idr(trapped_idr_thresh)})"
                )
            severity = "CRITICAL" if (bn["duration_bottleneck_flag"] and bn["trapped_value_bottleneck_flag"]) else "HIGH"
            findings.append(
                {
                    "severity": severity,
                    "category": f"BAST Approval Bottleneck ({bn['bottleneck_status']})",
                    "detail": (
                        f"Service line **{bn['service_line']}** breached BAST governance SLA with "
                        + " and ".join(triggers)
                        + "."
                    ),
                }
            )

    # 2. Service Line Margin Erosion (<15% Gross Margin) driven by Man-Days Overrun
    for sl in truth["service_lines"]:
        if sl["margin_erosion_flag"]:
            findings.append(
                {
                    "severity": "CRITICAL",
                    "category": "Service-Line Margin Erosion (MARGIN_EROSION_RISK)",
                    "detail": (
                        f"Service line **{sl['service_line']}** fell to **{sl['actual_gross_margin_pct']:.2f}%** "
                        f"gross margin (floor: <{margin_thresh:.2f}%, target: {sl['target_gross_margin_pct']:.2f}%), "
                        f"generating only **{fmt_idr(sl['gross_profit_idr'])}** gross profit on "
                        f"**{fmt_idr(sl['recognized_revenue_idr'])}** recognized revenue due to "
                        f"**{sl['man_days_overrun_rate']:.2f}%** man-days overrun."
                    ),
                }
            )

    # 3. Client-Level Margin Erosion (<15% Gross Margin)
    if truth["margin_erosion_clients"]:
        client_summaries = "; ".join(
            f"{c['client_name']} ({c['actual_gross_margin_pct']:.2f}% GM, {c['man_days_overrun_rate']:.2f}% overrun)"
            for c in truth["margin_erosion_clients"]
        )
        findings.append(
            {
                "severity": "CRITICAL",
                "category": "Client Margin Erosion (MARGIN_EROSION_RISK)",
                "detail": (
                    f"**{len(truth['margin_erosion_clients'])}** enterprise client(s) breached the "
                    f"<{margin_thresh:.0f}% gross margin floor (alongside **{kpis['margin_erosion_projects_count']}** "
                    f"flagged project records): {client_summaries}."
                ),
            }
        )

    # 4. Service Line Man-Days Overrun > 25%
    for sl in truth["service_lines"]:
        if sl["man_days_overrun_rate"] > sl_overrun_thresh:
            findings.append(
                {
                    "severity": "CRITICAL",
                    "category": "Delivery Scope Creep (SOP Violation)",
                    "detail": (
                        f"Service line **{sl['service_line']}** recorded a man-days overrun rate of "
                        f"**{sl['man_days_overrun_rate']:.2f}%** (threshold: >{sl_overrun_thresh:.2f}%), "
                        f"consuming {sl['total_actual_man_days']:,} actual man-days vs "
                        f"{sl['total_estimated_man_days']:,} estimated man-days."
                    ),
                }
            )

    # 5. Premature Billing SOP Violations
    if kpis["premature_billing_count"] >= premature_thresh:
        findings.append(
            {
                "severity": "CRITICAL",
                "category": "Premature Billing (Revenue Recognition SOP Violation)",
                "detail": (
                    f"Detected **{kpis['premature_billing_count']}** ERP billing records with "
                    f"`billed_amount_idr > 0` while `bast_status = 'Pending'` "
                    f"(threshold: >={premature_thresh}). All affected rows were isolated in `silver_quarantine`."
                ),
            }
        )

    # 6. Unbilled Revenue Leakage (> 30 days post Closed Won)
    if kpis["unbilled_revenue_leakage_idr"] > 0:
        findings.append(
            {
                "severity": "HIGH",
                "category": "Unbilled Revenue Leakage",
                "detail": (
                    f"**{kpis['unbilled_leakage_deal_count']}** Closed Won deals remain unbilled more than "
                    f"{gov['leakage_grace_days']} days after `closed_date`, representing "
                    f"**{fmt_idr(kpis['unbilled_revenue_leakage_idr'])}** in unrecognized revenue at risk."
                ),
            }
        )

    # 7. ERP Quarantine Rate Anomaly
    if kpis["erp_quarantine_rate_pct"] > quar_warn_pct:
        findings.append(
            {
                "severity": "HIGH",
                "category": "Upstream ERP Data Quality Degradation",
                "detail": (
                    f"ERP quarantine rate reached **{kpis['erp_quarantine_rate_pct']:.2f}%** "
                    f"(threshold: >{quar_warn_pct:.2f}%), including **{kpis['duplicate_invoice_count']}** "
                    f"duplicate `invoice_id` submissions."
                ),
            }
        )

    # 8. Statistical BAST-to-Cash Cycle Outlier (z-score / threshold check)
    cash_vals = [sl["bast_to_cash_days"] for sl in truth["service_lines"]]
    mean_cash = sum(cash_vals) / max(1, len(cash_vals))
    std_cash = math.sqrt(sum((x - mean_cash) ** 2 for x in cash_vals) / max(1, len(cash_vals)))
    for sl in truth["service_lines"]:
        z_score = (sl["bast_to_cash_days"] - mean_cash) / std_cash if std_cash > 0 else 0.0
        if sl["bast_to_cash_days"] > cash_warn_days or z_score >= 1.25:
            findings.append(
                {
                    "severity": "MEDIUM",
                    "category": "Working Capital / BAST-to-Cash Outlier",
                    "detail": (
                        f"Service line **{sl['service_line']}** averages **{sl['bast_to_cash_days']:.2f} days** "
                        f"from BAST sign-off to cash receipt (warning threshold: >{cash_warn_days:.1f} days; "
                        f"cross-line z-score: {z_score:.2f})."
                    ),
                }
            )

    # 9. Compound High-Risk Client Concentration
    critical_clients = [c for c in truth["flagged_clients"] if c["risk_level"] == "CRITICAL"]
    if critical_clients:
        names = ", ".join(c["client_name"] for c in critical_clients)
        findings.append(
            {
                "severity": "CRITICAL",
                "category": "Compound Client Risk (Overrun / Leakage / Margin Erosion)",
                "detail": (
                    f"**{len(critical_clients)}** enterprise client(s) triggered compound `CRITICAL` risk flags: "
                    f"{names}."
                ),
            }
        )

    return findings


def generate_executive_narrative(
    truth: dict[str, Any], findings: list[dict[str, str]], semantic_cfg: dict[str, Any]
) -> tuple[str, str]:
    """
    Generate executive commentary and remediation recommendations.
    Uses google-genai if GEMINI_API_KEY is available; otherwise uses a deterministic template.
    """
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if api_key:
        try:
            from google import genai

            client = genai.Client(api_key=api_key)
            prompt = (
                "You are a Senior Revenue Operations, FP&A & Data Governance Auditor for an enterprise B2B IT services firm.\n"
                "Write a concise 2-section Markdown commentary:\n"
                "### Executive Commentary\n"
                "(4 crisp bullet points summarizing revenue & P&L health, BAST approval bottlenecks from SCD2 history, delivery margin erosion, and data integrity)\n"
                "### Recommended Remediation Actions\n"
                "(4 prioritized actions assigned to Finance/FP&A, Delivery PMO, Legal/BAST Ops, or RevOps)\n\n"
                "CRITICAL RULE: Only cite exact numbers from the JSON payload below. Do NOT invent or alter numbers.\n\n"
                f"Ground Truth JSON:\n{json.dumps({'executive_kpis': truth['executive_kpis'], 'findings': findings}, indent=2)}"
            )
            response = client.models.generate_content(
                model="gemini-2.5-flash",
                contents=prompt,
            )
            text = (response.text or "").strip()
            if text:
                return text, "google-genai (gemini-2.5-flash)"
        except Exception as exc:
            fallback_note = f"deterministic-template (google-genai fallback: {type(exc).__name__})"
            return build_deterministic_narrative(truth, findings, semantic_cfg), fallback_note

    return build_deterministic_narrative(truth, findings, semantic_cfg), "deterministic-template (no GEMINI_API_KEY)"


def build_deterministic_narrative(
    truth: dict[str, Any], findings: list[dict[str, str]], semantic_cfg: dict[str, Any]
) -> str:
    kpis = truth["executive_kpis"]
    gov = semantic_cfg["governance"]
    overrun_lines = [sl["service_line"] for sl in truth["service_lines"] if sl["overrun_anomaly_flag"]]
    erosion_lines = [sl["service_line"] for sl in truth["service_lines"] if sl["margin_erosion_flag"]]
    bottleneck_lines = [
        bn["service_line"]
        for bn in truth["bast_bottlenecks"]
        if bn["duration_bottleneck_flag"] or bn["trapped_value_bottleneck_flag"]
    ]
    overrun_line_str = ", ".join(overrun_lines) if overrun_lines else "None"
    erosion_line_str = ", ".join(erosion_lines) if erosion_lines else "None"
    bottleneck_str = ", ".join(bottleneck_lines) if bottleneck_lines else "None"

    return "\n".join(
        [
            "### Executive Commentary",
            f"- **Revenue & P&L Profitability:** Post Day-2 incremental updates, clean recognized revenue stands at "
            f"**{fmt_idr(kpis['recognized_revenue_idr'])}** against **{fmt_idr(kpis['actual_delivery_cost_idr'])}** "
            f"in actual delivery COGS, yielding **{fmt_idr(kpis['gross_profit_idr'])}** gross profit "
            f"(**{kpis['actual_gross_margin_pct']:.2f}%** blended gross margin).",
            f"- **BAST Approval Bottlenecks (SCD Type 2):** Historical state tracking across **{kpis['scd2_total_rows']}** "
            f"SCD2 snapshots (**{kpis['scd2_historical_rows']}** prior versions expired, **{kpis['scd2_current_rows']}** active) "
            f"measured **{kpis['avg_bast_approval_days']:.2f} days** average approval cycle across **{kpis['completed_bast_transitions']}** "
            f"completed transitions, while **{kpis['stuck_bast_invoice_count']}** invoices remain stuck with "
            f"**{fmt_idr(kpis['trapped_pending_bast_idr'])}** trapped in Pending/Revised BAST (bottlenecked lines: **{bottleneck_str}**).",
            f"- **Margin Erosion & Scope Creep:** Overall man-days overrun is **{kpis['man_days_overrun_rate']:.2f}%**. "
            f"Service line(s) breaching >{gov['service_line_overrun_threshold_pct']:.0f}% overrun: **{overrun_line_str}**; "
            f"service line(s) in `<{gov['margin_erosion_threshold_pct']:.0f}%` `MARGIN_EROSION_RISK`: **{erosion_line_str}**.",
            f"- **Unbilled Leakage & Controls:** **{fmt_idr(kpis['unbilled_revenue_leakage_idr'])}** across "
            f"**{kpis['unbilled_leakage_deal_count']}** `Closed Won` deals remains unbilled past {gov['leakage_grace_days']} days. "
            f"Zero-loss quarantine isolated **{kpis['total_quarantined_records']}** defective/duplicate records.",
            "",
            "### Recommended Remediation Actions",
            "1. **[Delivery PMO / Client Governance — Unblock BAST]** Establish a 14-day BAST sign-off escalation SLA and executive sponsor sign-off cadence for bottlenecked service lines to unlock trapped pending BAST revenue.",
            "2. **[FP&A / Commercial — Margin Protection]** Freeze unapproved scope additions on service lines and clients with `MARGIN_EROSION_RISK` (<15% gross margin); enforce commercial Change Requests (CRs) before logging additional man-days.",
            "3. **[Finance / ERP Controls]** Enforce a hard ERP billing gate blocking invoice creation whenever `bast_status = 'Pending'`, and add a unique constraint on `invoice_id` to eliminate duplicate submissions.",
            "4. **[RevOps / Accounts Receivable]** Trigger invoicing follow-ups for Closed Won deals past 30 days and tighten AR collections on service lines exceeding 45 days BAST-to-Cash.",
        ]
    )


def render_report_body(
    truth: dict[str, Any],
    findings: list[dict[str, str]],
    narrative: str,
    generation_mode: str,
    semantic_cfg: dict[str, Any],
) -> str:
    kpis = truth["executive_kpis"]
    counts = truth["table_counts"]
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    lines = [
        "# Daily B2B IT Revenue & Operations Self-Audit Report",
        "",
        f"- **Generated At:** `{ts}`",
        f"- **Warehouse:** `warehouse/b2b_it.duckdb`",
        f"- **Semantic Layer:** `semantic_layer/metrics.yaml` (v{semantic_cfg['version']})",
        f"- **Audit Engine Mode:** `{generation_mode}`",
        "",
        "## 1. Executive KPI & P&L Summary",
        "",
        "| KPI Metric | Value | Semantic Definition |",
        "| :--- | ---: | :--- |",
        f"| Recognized Revenue (IDR) | {fmt_idr(kpis['recognized_revenue_idr'])} | Total `billed_amount_idr` where `bast_status = 'Signed'` |",
        f"| Actual Delivery Cost (IDR) | {fmt_idr(kpis['actual_delivery_cost_idr'])} | Total `actual_man_days * daily_cost_rate_idr` (COGS) |",
        f"| Gross Profit (IDR) | {fmt_idr(kpis['gross_profit_idr'])} | `recognized_revenue_idr - actual_delivery_cost_idr` |",
        f"| Actual Gross Margin (%) | {kpis['actual_gross_margin_pct']:.2f}% | `(gross_profit_idr / recognized_revenue_idr) * 100` |",
        f"| Unbilled Revenue Leakage (IDR) | {fmt_idr(kpis['unbilled_revenue_leakage_idr'])} | `Closed Won` deals unbilled > {semantic_cfg['governance']['leakage_grace_days']} days ({kpis['unbilled_leakage_deal_count']} deals) |",
        f"| Man-Days Overrun Rate (%) | {kpis['man_days_overrun_rate']:.2f}% | `(actual_man_days - estimated_man_days) / estimated_man_days` |",
        f"| BAST-to-Cash Cycle (Days) | {kpis['bast_to_cash_days']:.2f} | Avg days from `bast_date` to `paid_date` for `Paid` invoices |",
        f"| Avg BAST Approval Duration (Days) | {kpis['avg_bast_approval_days']:.2f} | Avg days in `Pending`/`Revised` before `Signed` ({kpis['completed_bast_transitions']} transitions) |",
        f"| Stuck Pending/Revised Invoices | {kpis['stuck_bast_invoice_count']} | Active SCD2 invoices currently awaiting `Signed` BAST |",
        f"| Trapped Pending BAST Value (IDR) | {fmt_idr(kpis['trapped_pending_bast_idr'])} | Contract/billed IDR trapped in `Pending`/`Revised` BAST |",
        f"| SCD2 Total History Rows | {kpis['scd2_total_rows']} | Total versions stored in `silver_project_status_history` |",
        f"| SCD2 Current Active Rows | {kpis['scd2_current_rows']} | Current invoice snapshots (`is_current = TRUE`) |",
        f"| SCD2 Historical Snapshots | {kpis['scd2_historical_rows']} | Expired Day-1 snapshots preserved (`is_current = FALSE`) |",
        f"| Silver Quarantine Records | {kpis['total_quarantined_records']} | Defective/duplicate rows isolated without deletion |",
        f"| Premature Billing Violations | {kpis['premature_billing_count']} | ERP rows with `billed_amount_idr > 0` while `bast_status = 'Pending'` |",
        f"| Duplicate Invoice Submissions | {kpis['duplicate_invoice_count']} | Duplicate `invoice_id` rows quarantined from Bronze ERP |",
        f"| Flagged High-Risk Clients | {kpis['flagged_high_risk_clients']} | Clients with >30% overrun, unbilled leakage, or <15% margin |",
        f"| Margin Erosion Clients (<15% GM) | {kpis['margin_erosion_clients_count']} | Clients flagged `MARGIN_EROSION_RISK` ({kpis['margin_erosion_projects_count']} projects) |",
        "",
        "## 2. Service Line Performance & P&L (`gold_service_line_summary`)",
        "",
        "| Service Line | Deals | Recognized Revenue (IDR) | Delivery Cost (IDR) | Gross Profit (IDR) | Gross Margin (%) | Unbilled Leakage (IDR) | Man-Days Overrun (%) | BAST-to-Cash (Days) | SOP / Margin Status |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |",
    ]

    for sl in truth["service_lines"]:
        statuses = []
        if sl["margin_erosion_flag"]:
            statuses.append("MARGIN_EROSION_RISK")
        if sl["overrun_anomaly_flag"]:
            statuses.append("OVERRUN >25%")
        status_label = "; ".join(statuses) if statuses else "OK"
        lines.append(
            f"| {sl['service_line']} | {sl['total_deals']} | {fmt_idr(sl['recognized_revenue_idr'])} | "
            f"{fmt_idr(sl['actual_delivery_cost_idr'])} | {fmt_idr(sl['gross_profit_idr'])} | "
            f"{sl['actual_gross_margin_pct']:.2f}% | {fmt_idr(sl['unbilled_revenue_leakage_idr'])} | "
            f"{sl['man_days_overrun_rate']:.2f}% | {sl['bast_to_cash_days']:.2f} | {status_label} |"
        )

    lines.extend(
        [
            "",
            "## 3. BAST Approval Bottlenecks (`gold_bast_bottleneck_summary`)",
            "",
            "| Service Line | Completed Transitions | Avg BAST Approval (Days) | Stuck BAST Invoices | Pending | Revised | Trapped Pending BAST (IDR) | Bottleneck Status |",
            "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :---: |",
        ]
    )
    for bn in truth["bast_bottlenecks"]:
        lines.append(
            f"| {bn['service_line']} | {bn['completed_bast_transitions']} | {bn['avg_bast_approval_days']:.2f} | "
            f"{bn['stuck_bast_invoice_count']} | {bn['stuck_pending_count']} | {bn['stuck_revised_count']} | "
            f"{fmt_idr(bn['trapped_pending_bast_idr'])} | {bn['bottleneck_status']} |"
        )

    lines.extend(
        [
            "",
            "## 4. Detected SOP Violations, Bottlenecks & Anomalies",
            "",
        ]
    )
    if findings:
        for f in findings:
            lines.append(f"- **[{f['severity']}] {f['category']}:** {f['detail']}")
    else:
        lines.append("- No SOP violations, bottlenecks, or statistical anomalies detected.")

    lines.extend(
        [
            "",
            "## 5. High-Risk Client Watchlist (`gold_client_risk_summary`)",
            "",
            "| Client Name | Risk Level | Recognized Revenue (IDR) | Gross Margin (%) | Unbilled Leakage (IDR) | Man-Days Overrun (%) | Risk Flags |",
            "| :--- | :---: | ---: | ---: | ---: | ---: | :--- |",
        ]
    )
    for c in truth["flagged_clients"][:12]:
        lines.append(
            f"| {c['client_name']} | `{c['risk_level']}` | {fmt_idr(c['recognized_revenue_idr'])} | "
            f"{c['actual_gross_margin_pct']:.2f}% | {fmt_idr(c['unbilled_revenue_leakage_idr'])} | "
            f"{c['man_days_overrun_rate']:.2f}% | `{c['risk_flags']}` |"
        )

    lines.extend(
        [
            "",
            "## 6. Data Quality, SCD2 & Quarantine Breakdown (`silver_quarantine`)",
            "",
            f"- **Bronze CRM Deals:** `{counts['bronze_crm_deals']}` | **Bronze ERP Day-1:** `{counts['bronze_erp_billing']}` | **Bronze ERP Day-2:** `{counts['bronze_erp_billing_day2']}` | **Bronze Rate Cards:** `{counts['bronze_rate_cards']}`",
            f"- **Silver Rate Cards:** `{counts['silver_rate_cards']}` | **Silver Clean Projects:** `{counts['silver_clean_projects']}` | **Silver SCD2 History:** `{counts['silver_project_status_history']}` | **Silver Quarantine:** `{counts['silver_quarantine']}`",
            "",
            "| Source Table | Quarantine Reason | Record Count |",
            "| :--- | :--- | ---: |",
        ]
    )
    for q in truth["quarantine_breakdown"]:
        lines.append(f"| `{q['source_table']}` | `{q['quarantine_reason']}` | {q['record_count']} |")

    lines.extend(
        [
            "",
            "## 7. Executive Insights & Remediation Plan",
            "",
            narrative,
            "",
        ]
    )

    return "\n".join(lines)


def _parse_numeric(raw: str) -> float:
    cleaned = raw.replace("Rp", "").replace(",", "").replace("%", "").strip()
    return float(cleaned)


def run_verification_guardrail(
    report_body: str, db_path: Path, semantic_cfg: dict[str, Any]
) -> tuple[bool, str]:
    """
    Independent Verification Guardrail:
    Re-queries DuckDB fresh and cross-checks EVERY numeric KPI (including P&L,
    SCD Type 2 row counts, and BAST bottleneck metrics) against exact SQL results.
    """
    fresh_truth = fetch_ground_truth(db_path, semantic_cfg)
    kpis = fresh_truth["executive_kpis"]

    checks: list[tuple[str, float, float | None, float, bool]] = []

    def check_exec_row(label: str, expected: float, tol: float) -> None:
        pattern = rf"^\|\s*{re.escape(label)}\s*\|\s*([^|]+?)\s*\|"
        m = re.search(pattern, report_body, flags=re.MULTILINE)
        if not m:
            checks.append((label, expected, None, tol, False))
            return
        reported = _parse_numeric(m.group(1))
        ok = abs(reported - expected) <= tol
        checks.append((label, expected, reported, tol, ok))

    # 1. Verify Executive KPIs, P&L, SCD2 Counts & BAST Bottleneck Totals
    check_exec_row("Recognized Revenue (IDR)", float(kpis["recognized_revenue_idr"]), 0.0)
    check_exec_row("Actual Delivery Cost (IDR)", float(kpis["actual_delivery_cost_idr"]), 0.0)
    check_exec_row("Gross Profit (IDR)", float(kpis["gross_profit_idr"]), 0.0)
    check_exec_row("Actual Gross Margin (%)", float(kpis["actual_gross_margin_pct"]), 0.01)
    check_exec_row("Unbilled Revenue Leakage (IDR)", float(kpis["unbilled_revenue_leakage_idr"]), 0.0)
    check_exec_row("Man-Days Overrun Rate (%)", float(kpis["man_days_overrun_rate"]), 0.01)
    check_exec_row("BAST-to-Cash Cycle (Days)", float(kpis["bast_to_cash_days"]), 0.01)
    check_exec_row("Avg BAST Approval Duration (Days)", float(kpis["avg_bast_approval_days"]), 0.01)
    check_exec_row("Stuck Pending/Revised Invoices", float(kpis["stuck_bast_invoice_count"]), 0.0)
    check_exec_row("Trapped Pending BAST Value (IDR)", float(kpis["trapped_pending_bast_idr"]), 0.0)
    check_exec_row("SCD2 Total History Rows", float(kpis["scd2_total_rows"]), 0.0)
    check_exec_row("SCD2 Current Active Rows", float(kpis["scd2_current_rows"]), 0.0)
    check_exec_row("SCD2 Historical Snapshots", float(kpis["scd2_historical_rows"]), 0.0)
    check_exec_row("Silver Quarantine Records", float(kpis["total_quarantined_records"]), 0.0)
    check_exec_row("Premature Billing Violations", float(kpis["premature_billing_count"]), 0.0)
    check_exec_row("Duplicate Invoice Submissions", float(kpis["duplicate_invoice_count"]), 0.0)
    check_exec_row("Flagged High-Risk Clients", float(kpis["flagged_high_risk_clients"]), 0.0)
    check_exec_row("Margin Erosion Clients (<15% GM)", float(kpis["margin_erosion_clients_count"]), 0.0)

    # Extract Section 2 and Section 3 slices so matching service_line names don't collide across tables
    sec2_match = re.search(r"## 2\. Service Line Performance.*?(?=## 3\.)", report_body, flags=re.DOTALL)
    sec2_text = sec2_match.group(0) if sec2_match else ""
    sec3_match = re.search(r"## 3\. BAST Approval Bottlenecks.*?(?=## 4\.)", report_body, flags=re.DOTALL)
    sec3_text = sec3_match.group(0) if sec3_match else ""

    # 2. Verify every Service Line row in Section 2 (Revenue, Cost, Profit, Gross Margin, Leakage, Overrun, Cash)
    for sl in fresh_truth["service_lines"]:
        sl_name = sl["service_line"]
        sl_pattern = (
            rf"^\|\s*{re.escape(sl_name)}\s*\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|"
            rf"\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|"
        )
        m = re.search(sl_pattern, sec2_text, flags=re.MULTILINE)
        if not m:
            checks.append((f"{sl_name} (P&L Row Present)", 1.0, None, 0.0, False))
            continue

        rep_deals = _parse_numeric(m.group(1))
        rep_rev = _parse_numeric(m.group(2))
        rep_cost = _parse_numeric(m.group(3))
        rep_gp = _parse_numeric(m.group(4))
        rep_gm = _parse_numeric(m.group(5))
        rep_leak = _parse_numeric(m.group(6))
        rep_overrun = _parse_numeric(m.group(7))
        rep_cash = _parse_numeric(m.group(8))

        checks.append((f"{sl_name} - Deals", float(sl["total_deals"]), rep_deals, 0.0, rep_deals == sl["total_deals"]))
        checks.append((f"{sl_name} - Recognized Revenue", float(sl["recognized_revenue_idr"]), rep_rev, 0.0, rep_rev == sl["recognized_revenue_idr"]))
        checks.append((f"{sl_name} - Delivery Cost", float(sl["actual_delivery_cost_idr"]), rep_cost, 0.0, rep_cost == sl["actual_delivery_cost_idr"]))
        checks.append((f"{sl_name} - Gross Profit", float(sl["gross_profit_idr"]), rep_gp, 0.0, rep_gp == sl["gross_profit_idr"]))
        checks.append((f"{sl_name} - Gross Margin (%)", float(sl["actual_gross_margin_pct"]), rep_gm, 0.01, abs(rep_gm - sl["actual_gross_margin_pct"]) <= 0.01))
        checks.append((f"{sl_name} - Unbilled Leakage", float(sl["unbilled_revenue_leakage_idr"]), rep_leak, 0.0, rep_leak == sl["unbilled_revenue_leakage_idr"]))
        checks.append((f"{sl_name} - Overrun Rate (%)", float(sl["man_days_overrun_rate"]), rep_overrun, 0.01, abs(rep_overrun - sl["man_days_overrun_rate"]) <= 0.01))
        checks.append((f"{sl_name} - BAST-to-Cash (Days)", float(sl["bast_to_cash_days"]), rep_cash, 0.01, abs(rep_cash - sl["bast_to_cash_days"]) <= 0.01))

    # 3. Verify every Service Line row in Section 3 (BAST Bottlenecks)
    for bn in fresh_truth["bast_bottlenecks"]:
        sl_name = bn["service_line"]
        bn_pattern = (
            rf"^\|\s*{re.escape(sl_name)}\s*\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|"
            rf"\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|\s*([^|]+?)\s*\|"
        )
        m = re.search(bn_pattern, sec3_text, flags=re.MULTILINE)
        if not m:
            checks.append((f"{sl_name} (BAST Bottleneck Row Present)", 1.0, None, 0.0, False))
            continue

        rep_trans = _parse_numeric(m.group(1))
        rep_avg_days = _parse_numeric(m.group(2))
        rep_stuck = _parse_numeric(m.group(3))
        rep_trapped = _parse_numeric(m.group(6))

        checks.append((f"{sl_name} - BAST Transitions", float(bn["completed_bast_transitions"]), rep_trans, 0.0, rep_trans == bn["completed_bast_transitions"]))
        checks.append((f"{sl_name} - Avg BAST Approval (Days)", float(bn["avg_bast_approval_days"]), rep_avg_days, 0.01, abs(rep_avg_days - bn["avg_bast_approval_days"]) <= 0.01))
        checks.append((f"{sl_name} - Stuck BAST Invoices", float(bn["stuck_bast_invoice_count"]), rep_stuck, 0.0, rep_stuck == bn["stuck_bast_invoice_count"]))
        checks.append((f"{sl_name} - Trapped Pending BAST (IDR)", float(bn["trapped_pending_bast_idr"]), rep_trapped, 0.0, rep_trapped == bn["trapped_pending_bast_idr"]))

    all_passed = all(c[4] for c in checks)
    passed_count = sum(1 for c in checks if c[4])
    status_str = "PASSED" if all_passed else "FAILED"

    section_lines = [
        "---",
        "",
        "## 8. Programmatic Verification Guardrail",
        "",
        f"Cross-checked **{len(checks)}** reported KPI, P&L, SCD2, and BAST bottleneck values directly against fresh SQL queries on `warehouse/b2b_it.duckdb` "
        f"(**{passed_count}/{len(checks)}** exact matches).",
        "",
        "| Verified Metric | DuckDB Ground Truth | Reported Value | Check |",
        "| :--- | ---: | ---: | :---: |",
    ]
    for label, expected, reported, _tol, ok in checks:
        exp_fmt = f"{expected:,.2f}" if not expected.is_integer() else f"{int(expected):,}"
        if reported is None:
            rep_fmt = "MISSING"
        else:
            rep_fmt = f"{reported:,.2f}" if not reported.is_integer() else f"{int(reported):,}"
        section_lines.append(f"| {label} | {exp_fmt} | {rep_fmt} | {'PASS' if ok else 'FAIL'} |")

    section_lines.extend(
        [
            "",
            f"**`VERIFICATION_STATUS: {status_str}`**",
            "",
        ]
    )

    return all_passed, "\n".join(section_lines)


def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    db_path = project_root / "warehouse" / "b2b_it.duckdb"
    metrics_path = project_root / "semantic_layer" / "metrics.yaml"
    reports_dir = project_root / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    report_path = reports_dir / "daily_audit_report.md"

    if not db_path.exists():
        raise FileNotFoundError("DuckDB warehouse not found. Run pipeline/run_medallion.py first.")

    semantic_cfg = load_semantic_layer(metrics_path)
    truth = fetch_ground_truth(db_path, semantic_cfg)
    findings = detect_anomalies_and_violations(truth, semantic_cfg)
    narrative, generation_mode = generate_executive_narrative(truth, findings, semantic_cfg)

    report_body = render_report_body(truth, findings, narrative, generation_mode, semantic_cfg)
    passed, guardrail_section = run_verification_guardrail(report_body, db_path, semantic_cfg)

    final_report = report_body + "\n" + guardrail_section
    report_path.write_text(final_report, encoding="utf-8")

    status = "PASSED" if passed else "FAILED"
    print(f"[OK] Audit report generated: {report_path}")
    print(f"[OK] Generation mode: {generation_mode}")
    print(f"[OK] Anomalies/SOP violations/bottlenecks detected: {len(findings)}")
    print(f"[OK] VERIFICATION_STATUS: {status}")

    if not passed:
        sys.exit(1)


if __name__ == "__main__":
    main()
