"""
Static Dashboard Snapshot Exporter & Shared Warehouse Query Layer.

Queries warehouse/b2b_it.duckdb (gold_service_line_summary, gold_client_risk_summary,
gold_bast_bottleneck_summary, silver_quarantine, silver_project_status_history,
and gold_alert_dispatch_log), parses reports/daily_audit_report.md and
reports/outbox_alerts.json, and writes a clean structured JSON snapshot to
dashboard/site/data.json.

Also imported by dashboard/api.py so live FastAPI GET /data.json and the static
dashboard/site/data.json export share an identical JSON schema.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import yaml


TRACKED_TABLES = [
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
    "gold_alert_dispatch_log",
]


def load_semantic_layer(metrics_path: Path) -> dict[str, Any]:
    with metrics_path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def parse_audit_report(report_path: Path) -> dict[str, Any]:
    """Extract verification status, findings, executive commentary, actions, and guardrail checks."""
    if not report_path.exists():
        return {
            "verification_status": "MISSING",
            "verification_badge": "VERIFICATION_STATUS: MISSING",
            "generated_at": None,
            "audit_engine_mode": "unknown",
            "findings": [],
            "executive_commentary": [],
            "remediation_actions": [],
            "guardrail_checks": [],
            "checks_passed": 0,
            "checks_total": 0,
            "raw_markdown": "",
        }

    text = report_path.read_text(encoding="utf-8")
    non_empty_lines = [line.strip() for line in text.splitlines() if line.strip()]
    last_clean = non_empty_lines[-1].strip("*`_ ").strip() if non_empty_lines else "VERIFICATION_STATUS: UNKNOWN"
    if last_clean == "VERIFICATION_STATUS: PASSED":
        v_status = "PASSED"
    elif last_clean == "VERIFICATION_STATUS: FAILED":
        v_status = "FAILED"
    else:
        v_status = "UNKNOWN"

    gen_match = re.search(r"\*\*Generated At:\*\*\s*`([^`]+)`", text)
    mode_match = re.search(r"\*\*Audit Engine Mode:\*\*\s*`([^`]+)`", text)

    # Parse Section 4 findings
    findings: list[dict[str, str]] = []
    sec4 = re.search(r"## 4\. Detected SOP Violations.*?(?=## 5\.)", text, flags=re.DOTALL)
    if sec4:
        for m in re.finditer(r"^- \*\*\[([A-Z]+)\]\s*([^:]+):\*\*\s*(.+)$", sec4.group(0), flags=re.MULTILINE):
            findings.append(
                {
                    "severity": m.group(1).strip(),
                    "category": m.group(2).strip(),
                    "detail": m.group(3).strip(),
                }
            )

    # Parse Executive Commentary bullets
    commentary: list[str] = []
    comm_sec = re.search(r"### Executive Commentary\s*(.*?)(?=### Recommended Remediation Actions)", text, flags=re.DOTALL)
    if comm_sec:
        for line in comm_sec.group(1).splitlines():
            s = line.strip()
            if s.startswith("- "):
                commentary.append(s[2:].strip())

    # Parse Recommended Remediation Actions
    actions: list[str] = []
    act_sec = re.search(r"### Recommended Remediation Actions\s*(.*?)(?=---|\Z)", text, flags=re.DOTALL)
    if act_sec:
        for line in act_sec.group(1).splitlines():
            m = re.match(r"^\d+\.\s+(.+)$", line.strip())
            if m:
                actions.append(m.group(1).strip())

    # Parse Guardrail Check Matrix (Section 8)
    guardrail_checks: list[dict[str, str]] = []
    sec8 = re.search(r"## 8\. Programmatic Verification Guardrail.*", text, flags=re.DOTALL)
    if sec8:
        for line in sec8.group(0).splitlines():
            s = line.strip()
            if not s.startswith("|"):
                continue
            parts = [p.strip() for p in s.strip("|").split("|")]
            if len(parts) == 4 and parts[3] in ("PASS", "FAIL"):
                guardrail_checks.append(
                    {
                        "metric": parts[0],
                        "ground_truth": parts[1],
                        "reported_value": parts[2],
                        "status": parts[3],
                    }
                )

    checks_passed = sum(1 for c in guardrail_checks if c["status"] == "PASS")

    return {
        "verification_status": v_status,
        "verification_badge": last_clean,
        "generated_at": gen_match.group(1) if gen_match else None,
        "audit_engine_mode": mode_match.group(1) if mode_match else "deterministic-template",
        "findings": findings,
        "executive_commentary": commentary,
        "remediation_actions": actions,
        "guardrail_checks": guardrail_checks,
        "checks_passed": checks_passed,
        "checks_total": len(guardrail_checks),
        "raw_markdown": text,
    }


def fetch_health_payload(project_root: Path) -> dict[str, Any]:
    """Return lightweight warehouse table row counts and latest VERIFICATION_STATUS badge."""
    db_path = project_root / "warehouse" / "b2b_it.duckdb"
    metrics_path = project_root / "semantic_layer" / "metrics.yaml"
    report_path = project_root / "reports" / "daily_audit_report.md"

    semantic_cfg = load_semantic_layer(metrics_path)
    audit_meta = parse_audit_report(report_path)

    table_counts: dict[str, int] = {}
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        existing_tables = {
            row[0] for row in con.execute("SHOW TABLES").fetchall()
        }
        for tbl in TRACKED_TABLES:
            if tbl in existing_tables:
                table_counts[tbl] = int(con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
            else:
                table_counts[tbl] = 0
    finally:
        con.close()

    return {
        "status": "healthy" if audit_meta["verification_status"] == "PASSED" else "degraded",
        "verification_status": audit_meta["verification_badge"],
        "verification_passed": audit_meta["verification_status"] == "PASSED",
        "verification_checks": f"{audit_meta['checks_passed']}/{audit_meta['checks_total']}",
        "warehouse_path": "warehouse/b2b_it.duckdb",
        "semantic_layer_version": str(semantic_cfg.get("version", "unknown")),
        "report_generated_at": audit_meta["generated_at"],
        "checked_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "table_counts": table_counts,
    }


def build_dashboard_snapshot(project_root: Path) -> dict[str, Any]:
    """Build complete dashboard JSON payload from DuckDB warehouse, audit report, and alert outbox."""
    db_path = project_root / "warehouse" / "b2b_it.duckdb"
    metrics_path = project_root / "semantic_layer" / "metrics.yaml"
    report_path = project_root / "reports" / "daily_audit_report.md"
    outbox_path = project_root / "reports" / "outbox_alerts.json"

    if not db_path.exists():
        raise FileNotFoundError(f"DuckDB warehouse not found at {db_path}. Run pipeline/run_all.py first.")

    semantic_cfg = load_semantic_layer(metrics_path)
    metrics = semantic_cfg["metrics"]
    audit_info = parse_audit_report(report_path)

    recognized_expr = metrics["recognized_revenue_idr"]["sql_expression"]
    bast_to_cash_expr = metrics["bast_to_cash_days"]["sql_expression"]
    overrun_expr = metrics["man_days_overrun_rate"]["sql_expression"]
    delivery_cost_expr = metrics["actual_delivery_cost_idr"]["sql_expression"]
    gross_margin_expr = metrics["actual_gross_margin_pct"]["sql_expression"]
    avg_bast_approval_expr = metrics["avg_bast_approval_days"]["sql_expression"]

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        existing_tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
        table_counts: dict[str, int] = {}
        for tbl in TRACKED_TABLES:
            table_counts[tbl] = (
                int(con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
                if tbl in existing_tables
                else 0
            )

        # Executive KPIs & P&L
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
                p.actual_delivery_cost_idr,
                p.gross_profit_idr,
                p.actual_gross_margin_pct,
                d.unbilled_revenue_leakage_idr,
                d.unbilled_leakage_deal_count,
                d.man_days_overrun_rate,
                p.bast_to_cash_days
            FROM pnl_totals p
            CROSS JOIN deal_totals d;
            """
        ).fetchone()

        # Gold Service Line Summary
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
                "service_line": str(r[0]),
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

        # Gold Client Risk Summary (all normalized clients)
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
                "client_name": str(r[0]),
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
                "risk_level": str(r[14]),
                "risk_flags": str(r[15]),
            }
            for r in client_rows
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
                "service_line": str(r[0]),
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

        # SCD Type 2 Summary & Recent State Transitions
        scd2_summary_row = con.execute(
            f"""
            WITH stats AS (
                SELECT
                    COUNT(*)::BIGINT AS total_rows,
                    SUM(CASE WHEN is_current THEN 1 ELSE 0 END)::BIGINT AS current_rows,
                    SUM(CASE WHEN NOT is_current THEN 1 ELSE 0 END)::BIGINT AS historical_rows,
                    COUNT(DISTINCT CASE WHEN NOT is_current THEN invoice_id END)::BIGINT AS changed_invoices,
                    SUM(CASE WHEN _batch_id = 'DAY_1' THEN 1 ELSE 0 END)::BIGINT AS day1_rows,
                    SUM(CASE WHEN _batch_id = 'DAY_2' THEN 1 ELSE 0 END)::BIGINT AS day2_rows
                FROM silver_project_status_history
            ),
            trans AS (
                SELECT
                    {avg_bast_approval_expr} AS overall_avg_bast_approval_days,
                    COUNT(*)::BIGINT AS total_completed_transitions
                FROM silver_project_status_history h_prev
                JOIN silver_project_status_history h_curr
                    ON h_prev.invoice_id = h_curr.invoice_id
                   AND h_prev.valid_to = h_curr.valid_from
                WHERE h_prev.bast_status IN ('Pending', 'Revised')
                  AND h_curr.bast_status = 'Signed'
            )
            SELECT
                s.total_rows,
                s.current_rows,
                s.historical_rows,
                s.changed_invoices,
                s.day1_rows,
                s.day2_rows,
                t.overall_avg_bast_approval_days,
                t.total_completed_transitions
            FROM stats s
            CROSS JOIN trans t;
            """
        ).fetchone()

        scd2_transitions_rows = con.execute(
            """
            SELECT
                h_prev.invoice_id,
                h_prev.deal_id,
                h_prev.client_name,
                h_prev.service_line,
                h_prev.bast_status AS prev_status,
                h_curr.bast_status AS curr_status,
                h_prev.actual_man_days AS prev_man_days,
                h_curr.actual_man_days AS curr_man_days,
                h_prev.actual_gross_margin_pct AS prev_margin_pct,
                h_curr.actual_gross_margin_pct AS curr_margin_pct,
                DATEDIFF('day', h_prev.valid_from, h_prev.valid_to) AS duration_days,
                STRFTIME(h_prev.valid_from, '%Y-%m-%d') AS prev_valid_from,
                STRFTIME(h_curr.valid_from, '%Y-%m-%d') AS curr_valid_from
            FROM silver_project_status_history h_prev
            JOIN silver_project_status_history h_curr
                ON h_prev.invoice_id = h_curr.invoice_id
               AND h_prev.valid_to = h_curr.valid_from
            ORDER BY
                CASE WHEN h_prev.bast_status <> h_curr.bast_status THEN 0 ELSE 1 END,
                duration_days DESC,
                h_prev.invoice_id
            LIMIT 30;
            """
        ).fetchall()
        scd2_transitions = [
            {
                "invoice_id": str(r[0]),
                "deal_id": str(r[1]),
                "client_name": str(r[2]),
                "service_line": str(r[3]),
                "prev_status": str(r[4]),
                "curr_status": str(r[5]),
                "prev_man_days": int(r[6]) if r[6] is not None else 0,
                "curr_man_days": int(r[7]) if r[7] is not None else 0,
                "prev_margin_pct": round(float(r[8]), 2) if r[8] is not None else None,
                "curr_margin_pct": round(float(r[9]), 2) if r[9] is not None else None,
                "duration_days": int(r[10]),
                "prev_valid_from": str(r[11]),
                "curr_valid_from": str(r[12]),
                "change_type": "BAST_TRANSITION" if r[4] != r[5] else "MAN_DAYS_UPDATE",
            }
            for r in scd2_transitions_rows
        ]

        # Silver Quarantine summary + full zero-loss rows
        quar_summary_rows = con.execute(
            """
            SELECT source_table, quarantine_reason, COUNT(*)::BIGINT AS cnt
            FROM silver_quarantine
            GROUP BY source_table, quarantine_reason
            ORDER BY cnt DESC, source_table, quarantine_reason;
            """
        ).fetchall()
        quar_records_rows = con.execute(
            """
            SELECT
                source_table,
                record_id,
                deal_id,
                quarantine_reason,
                raw_payload,
                STRFTIME(_ingested_at, '%Y-%m-%d %H:%M:%S') AS ingested_at,
                STRFTIME(_quarantined_at, '%Y-%m-%d %H:%M:%S') AS quarantined_at
            FROM silver_quarantine
            ORDER BY quarantine_reason, source_table, record_id;
            """
        ).fetchall()
        quarantine_records = []
        for r in quar_records_rows:
            raw_obj: Any = r[4]
            if isinstance(raw_obj, str):
                try:
                    raw_obj = json.loads(raw_obj)
                except json.JSONDecodeError:
                    pass
            quarantine_records.append(
                {
                    "source_table": str(r[0]),
                    "record_id": str(r[1]) if r[1] is not None else "",
                    "deal_id": str(r[2]) if r[2] is not None else "",
                    "quarantine_reason": str(r[3]),
                    "raw_payload": raw_obj,
                    "ingested_at": str(r[5]),
                    "quarantined_at": str(r[6]),
                }
            )

        premature_count = int(
            con.execute(
                "SELECT COUNT(*) FROM silver_quarantine WHERE quarantine_reason LIKE '%PREMATURE_BILLING_PENDING_BAST%'"
            ).fetchone()[0]
        )
        dup_inv_count = int(
            con.execute(
                "SELECT COUNT(*) FROM silver_quarantine WHERE quarantine_reason LIKE '%DUPLICATE_INVOICE_ID%'"
            ).fetchone()[0]
        )

        # Gold Alert Dispatch Log (if created)
        dispatch_log_rows = []
        if "gold_alert_dispatch_log" in existing_tables:
            dl_rows = con.execute(
                """
                SELECT
                    alert_id,
                    category,
                    severity,
                    target_channel,
                    entity_key,
                    STRFTIME(dispatched_at, '%Y-%m-%d %H:%M:%S') AS dispatched_at,
                    delivery_mode
                FROM gold_alert_dispatch_log
                ORDER BY
                    CASE severity WHEN 'CRITICAL' THEN 1 WHEN 'HIGH' THEN 2 ELSE 3 END,
                    target_channel,
                    alert_id;
                """
            ).fetchall()
            dispatch_log_rows = [
                {
                    "alert_id": str(r[0]),
                    "category": str(r[1]),
                    "severity": str(r[2]),
                    "target_channel": str(r[3]),
                    "entity_key": str(r[4]),
                    "dispatched_at": str(r[5]),
                    "delivery_mode": str(r[6]),
                }
                for r in dl_rows
            ]
    finally:
        con.close()

    # Load Outbox Alerts JSON
    outbox_data: dict[str, Any] = {
        "last_run_at": None,
        "circuit_breaker_status": audit_info["verification_badge"],
        "total_logged_alerts_in_db": len(dispatch_log_rows),
        "summary_by_channel": {},
        "summary_by_category": {},
        "summary_by_severity": {},
        "alerts": [],
    }
    if outbox_path.exists():
        try:
            loaded = json.loads(outbox_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                outbox_data = loaded
        except json.JSONDecodeError:
            pass

    total_stuck_invoices = sum(b["stuck_bast_invoice_count"] for b in bast_bottlenecks)
    total_trapped_bast = sum(b["trapped_pending_bast_idr"] for b in bast_bottlenecks)
    flagged_clients_count = sum(1 for c in clients if c["risk_level"] in ("CRITICAL", "HIGH"))
    margin_erosion_clients_count = sum(1 for c in clients if c["has_margin_erosion"])

    snapshot = {
        "meta": {
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "report_generated_at": audit_info["generated_at"],
            "warehouse_path": "warehouse/b2b_it.duckdb",
            "semantic_layer_version": str(semantic_cfg.get("version", "1.3.0")),
            "verification_status": audit_info["verification_status"],
            "verification_badge": audit_info["verification_badge"],
            "verification_checks_passed": audit_info["checks_passed"],
            "verification_checks_total": audit_info["checks_total"],
            "table_counts": table_counts,
        },
        "governance": semantic_cfg.get("governance", {}),
        "alert_routing": semantic_cfg.get("alert_routing", {}),
        "executive_kpis": {
            "recognized_revenue_idr": int(exec_row[0]),
            "actual_delivery_cost_idr": int(exec_row[1]),
            "gross_profit_idr": int(exec_row[2]),
            "actual_gross_margin_pct": round(float(exec_row[3]), 2),
            "unbilled_revenue_leakage_idr": int(exec_row[4]),
            "unbilled_leakage_deal_count": int(exec_row[5]),
            "man_days_overrun_rate": round(float(exec_row[6]), 2),
            "bast_to_cash_days": round(float(exec_row[7]), 2),
            "avg_bast_approval_days": round(float(scd2_summary_row[6]), 2),
            "completed_bast_transitions": int(scd2_summary_row[7]),
            "stuck_bast_invoice_count": total_stuck_invoices,
            "trapped_pending_bast_idr": total_trapped_bast,
            "scd2_total_rows": int(scd2_summary_row[0]),
            "scd2_current_rows": int(scd2_summary_row[1]),
            "scd2_historical_rows": int(scd2_summary_row[2]),
            "scd2_changed_invoices": int(scd2_summary_row[3]),
            "total_quarantined_records": table_counts["silver_quarantine"],
            "premature_billing_count": premature_count,
            "duplicate_invoice_count": dup_inv_count,
            "flagged_high_risk_clients": flagged_clients_count,
            "margin_erosion_clients_count": margin_erosion_clients_count,
            "total_clients": len(clients),
            "dispatched_alerts_total": table_counts["gold_alert_dispatch_log"],
        },
        "service_lines": service_lines,
        "clients": clients,
        "bast_bottlenecks": bast_bottlenecks,
        "scd2_lineage": {
            "summary": {
                "total_rows": int(scd2_summary_row[0]),
                "current_rows": int(scd2_summary_row[1]),
                "historical_rows": int(scd2_summary_row[2]),
                "changed_invoices": int(scd2_summary_row[3]),
                "day1_rows": int(scd2_summary_row[4]),
                "day2_rows": int(scd2_summary_row[5]),
            },
            "recent_transitions": scd2_transitions,
        },
        "quarantine": {
            "total_records": len(quarantine_records),
            "summary_by_reason": [
                {
                    "source_table": str(r[0]),
                    "quarantine_reason": str(r[1]),
                    "record_count": int(r[2]),
                }
                for r in quar_summary_rows
            ],
            "records": quarantine_records,
        },
        "audit_report": audit_info,
        "alerts": {
            **outbox_data,
            "dispatch_log": dispatch_log_rows,
        },
    }
    return snapshot


def export_static_snapshot(project_root: Path) -> Path:
    snapshot = build_dashboard_snapshot(project_root)
    site_dir = project_root / "dashboard" / "site"
    site_dir.mkdir(parents=True, exist_ok=True)
    out_path = site_dir / "data.json"
    out_path.write_text(json.dumps(snapshot, indent=2), encoding="utf-8")
    return out_path


def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    out_path = export_static_snapshot(project_root)
    data = json.loads(out_path.read_text(encoding="utf-8"))
    meta = data["meta"]
    print(f"[OK] Static dashboard snapshot exported: {out_path}")
    print(
        f"[OK] Verification: {meta['verification_badge']} "
        f"({meta['verification_checks_passed']}/{meta['verification_checks_total']} checks) | "
        f"Quarantine rows: {data['quarantine']['total_records']} | "
        f"Routed alerts: {len(data['alerts'].get('alerts', []))}"
    )


if __name__ == "__main__":
    main()
