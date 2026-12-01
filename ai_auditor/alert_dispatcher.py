"""
Event-Driven Alert Dispatcher with Verification Circuit Breaker & Idempotent State Tracking.

Reads:
  - reports/daily_audit_report.md (Verification Circuit Breaker gate)
  - semantic_layer/metrics.yaml (alert_routing & governance thresholds)
  - warehouse/b2b_it.duckdb (gold_service_line_summary, gold_client_risk_summary,
    gold_bast_bottleneck_summary, silver_quarantine)

Guarantees:
  - Verification Circuit Breaker: Aborts immediately (exit code 2) if
    reports/daily_audit_report.md does not end with VERIFICATION_STATUS: PASSED.
  - Idempotent State Tracking: Logs dispatched alert fingerprints in DuckDB
    table `gold_alert_dispatch_log` so duplicate alerts for the exact same issue
    state are never re-dispatched on repeated runs.
  - Actionable Slack/Webhook JSON payloads written to reports/outbox_alerts.json
    and optionally POSTed to ALERT_WEBHOOK_URL when set in the environment.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import urllib.error
import urllib.request
from collections import Counter
from datetime import datetime, timezone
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


def verify_circuit_breaker(report_path: Path) -> str:
    """
    Verification Circuit Breaker:
    Ensures reports/daily_audit_report.md exists and ends with VERIFICATION_STATUS: PASSED.
    Aborts immediately if verification did not pass.
    """
    if not report_path.exists():
        print(
            f"[CRITICAL][CIRCUIT_BREAKER] Missing audit report at {report_path}. "
            "Aborting alert dispatch.",
            file=sys.stderr,
        )
        sys.exit(2)

    lines = [line.strip() for line in report_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not lines:
        print(
            "[CRITICAL][CIRCUIT_BREAKER] Audit report is empty. Aborting alert dispatch.",
            file=sys.stderr,
        )
        sys.exit(2)

    last_line = lines[-1]
    normalized_last = last_line.strip("*`_ ").strip()
    if normalized_last != "VERIFICATION_STATUS: PASSED":
        print(
            f"[CRITICAL][CIRCUIT_BREAKER] Audit report verification gate FAILED "
            f"(found trailing badge: '{normalized_last}'). "
            "Aborting alert dispatch to prevent unverified notifications.",
            file=sys.stderr,
        )
        sys.exit(2)

    return normalized_last


def make_fingerprint(category: str, entity_key: str, state_signature: str) -> str:
    raw = f"{category}|{entity_key}|{state_signature}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def ensure_dispatch_log_table(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_alert_dispatch_log (
            alert_id VARCHAR PRIMARY KEY,
            alert_fingerprint VARCHAR UNIQUE,
            category VARCHAR,
            severity VARCHAR,
            target_channel VARCHAR,
            entity_key VARCHAR,
            dispatched_at TIMESTAMP,
            delivery_mode VARCHAR
        );
        """
    )


def collect_candidate_alerts(
    con: duckdb.DuckDBPyConnection, semantic_cfg: dict[str, Any]
) -> list[dict[str, Any]]:
    """Query DuckDB Gold & Quarantine tables to build actionable operational alerts."""
    gov = semantic_cfg["governance"]
    routing = semantic_cfg["alert_routing"]
    premature_thresh = int(gov["premature_billing_sop_threshold_count"])
    bast_days_thresh = float(gov["bast_approval_bottleneck_days"])
    trapped_idr_thresh = int(gov["trapped_pending_bast_threshold_idr"])
    sl_overrun_thresh = float(gov["service_line_overrun_threshold_pct"])
    margin_thresh = float(gov["margin_erosion_threshold_pct"])

    candidates: list[dict[str, Any]] = []

    def add_candidate(
        category: str,
        severity: str,
        entity_key: str,
        state_signature: str,
        title: str,
        summary: str,
        recommended_action: str,
        metrics_payload: dict[str, Any],
    ) -> None:
        route = routing[category]
        fp = make_fingerprint(category, entity_key, state_signature)
        candidates.append(
            {
                "alert_id": f"ALT-{fp[:12].upper()}",
                "alert_fingerprint": fp,
                "category": category,
                "severity": severity,
                "target_channel": route["channel"],
                "owner": route["owner"],
                "sla_hours": int(route.get("sla_hours", 48)),
                "entity_key": entity_key,
                "title": title,
                "summary": summary,
                "recommended_action": recommended_action,
                "metrics": metrics_payload,
            }
        )

    # 1. PREMATURE_BILLING -> #finance-ar-controls (Finance Controller)
    premature_count = int(
        con.execute(
            """
            SELECT COUNT(*)
            FROM silver_quarantine
            WHERE quarantine_reason LIKE '%PREMATURE_BILLING_PENDING_BAST%'
            """
        ).fetchone()[0]
    )
    if premature_count >= premature_thresh:
        add_candidate(
            category="PREMATURE_BILLING",
            severity="CRITICAL",
            entity_key="ERP_CONTROLS:PREMATURE_BILLING",
            state_signature=f"premature_count={premature_count}",
            title=f"Premature Billing SOP Breach ({premature_count} Quarantined Invoices)",
            summary=(
                f"Detected {premature_count} ERP billing rows with billed_amount_idr > 0 while "
                f"bast_status = 'Pending' (threshold: >= {premature_thresh}). All affected rows "
                "were isolated in silver_quarantine."
            ),
            recommended_action=(
                "Enable a hard ERP billing gate blocking invoice issuance while BAST is Pending "
                "and review quarantined invoices for credit-note reversal."
            ),
            metrics_payload={
                "premature_billing_count": premature_count,
                "sop_threshold_count": premature_thresh,
            },
        )

    # 2. BAST_BOTTLENECK -> #finance-ar-controls (Finance Controller)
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
        WHERE duration_bottleneck_flag = TRUE OR trapped_value_bottleneck_flag = TRUE
        ORDER BY trapped_pending_bast_idr DESC;
        """
    ).fetchall()
    for r in bn_rows:
        sl_name = str(r[0])
        avg_days = round(float(r[2]), 2)
        stuck_cnt = int(r[3])
        pending_cnt = int(r[4])
        revised_cnt = int(r[5])
        trapped_idr = int(r[6])
        dur_flag = bool(r[7])
        val_flag = bool(r[8])
        severity = "CRITICAL" if (dur_flag and val_flag) else "HIGH"
        add_candidate(
            category="BAST_BOTTLENECK",
            severity=severity,
            entity_key=f"SERVICE_LINE:{sl_name}",
            state_signature=f"avg_days={avg_days:.2f}|stuck={stuck_cnt}|trapped={trapped_idr}",
            title=f"BAST Approval Bottleneck: {sl_name} ({avg_days:.2f}d | {fmt_idr(trapped_idr)} Trapped)",
            summary=(
                f"{sl_name} averages {avg_days:.2f} days for BAST approval (SLA: <= {bast_days_thresh:.1f}d) "
                f"with {fmt_idr(trapped_idr)} trapped across {stuck_cnt} stuck invoices "
                f"({pending_cnt} Pending, {revised_cnt} Revised; threshold: > {fmt_idr(trapped_idr_thresh)})."
            ),
            recommended_action=(
                f"Escalate pending/revised BAST sign-offs for {sl_name} with client project sponsors "
                "to unlock revenue recognition within 48 hours."
            ),
            metrics_payload={
                "service_line": sl_name,
                "avg_bast_approval_days": avg_days,
                "stuck_bast_invoice_count": stuck_cnt,
                "stuck_pending_count": pending_cnt,
                "stuck_revised_count": revised_cnt,
                "trapped_pending_bast_idr": trapped_idr,
                "bottleneck_status": str(r[9]),
            },
        )

    # 3. DELIVERY_OVERRUN & SERVICE-LINE MARGIN_EROSION_RISK -> #pmo-delivery-ops (Head of PMO)
    sl_rows = con.execute(
        """
        SELECT
            service_line,
            recognized_revenue_idr,
            actual_delivery_cost_idr,
            gross_profit_idr,
            actual_gross_margin_pct,
            target_gross_margin_pct,
            total_estimated_man_days,
            total_actual_man_days,
            man_days_overrun_rate,
            overrun_anomaly_flag,
            margin_erosion_flag
        FROM gold_service_line_summary
        ORDER BY recognized_revenue_idr DESC;
        """
    ).fetchall()
    for r in sl_rows:
        sl_name = str(r[0])
        rev = int(r[1])
        cost = int(r[2])
        gp = int(r[3])
        gm_pct = round(float(r[4]), 2)
        target_gm = round(float(r[5]), 2)
        est_md = int(r[6])
        act_md = int(r[7])
        overrun = round(float(r[8]), 2)
        overrun_flag = bool(r[9])
        margin_flag = bool(r[10])

        if overrun_flag:
            add_candidate(
                category="DELIVERY_OVERRUN",
                severity="CRITICAL",
                entity_key=f"SERVICE_LINE:{sl_name}",
                state_signature=f"overrun={overrun:.2f}|act_md={act_md}|est_md={est_md}",
                title=f"Delivery Scope Overrun Breach: {sl_name} ({overrun:.2f}%)",
                summary=(
                    f"{sl_name} logged {act_md:,} actual man-days vs {est_md:,} estimated man-days "
                    f"({overrun:.2f}% overrun vs >{sl_overrun_thresh:.1f}% SOP threshold)."
                ),
                recommended_action=(
                    f"Initiate mandatory PMO scope audit for active {sl_name} engagements and freeze "
                    "unbilled effort until formal Change Requests (CRs) are approved."
                ),
                metrics_payload={
                    "service_line": sl_name,
                    "man_days_overrun_rate": overrun,
                    "actual_man_days": act_md,
                    "estimated_man_days": est_md,
                },
            )

        if margin_flag:
            add_candidate(
                category="MARGIN_EROSION_RISK",
                severity="CRITICAL",
                entity_key=f"SERVICE_LINE:{sl_name}",
                state_signature=f"gm={gm_pct:.2f}|gp={gp}|rev={rev}",
                title=f"Service-Line Margin Erosion: {sl_name} ({gm_pct:.2f}% GM)",
                summary=(
                    f"{sl_name} gross margin compressed to {gm_pct:.2f}% (floor: <{margin_thresh:.1f}%, "
                    f"target: {target_gm:.1f}%), generating {fmt_idr(gp)} gross profit on "
                    f"{fmt_idr(rev)} recognized revenue (COGS: {fmt_idr(cost)})."
                ),
                recommended_action=(
                    f"Review rate-card pricing and staffing mix for {sl_name}; require Head of PMO "
                    "and FP&A sign-off on all new proposals."
                ),
                metrics_payload={
                    "service_line": sl_name,
                    "actual_gross_margin_pct": gm_pct,
                    "target_gross_margin_pct": target_gm,
                    "gross_profit_idr": gp,
                    "recognized_revenue_idr": rev,
                    "actual_delivery_cost_idr": cost,
                },
            )

    # 4. CLIENT MARGIN_EROSION_RISK (#pmo-delivery-ops) & UNBILLED_DEAL_LEAKAGE (#revops-bde-alerts)
    client_rows = con.execute(
        """
        SELECT
            client_name,
            recognized_revenue_idr,
            unbilled_revenue_leakage_idr,
            unbilled_leakage_deal_count,
            gross_profit_idr,
            actual_gross_margin_pct,
            man_days_overrun_rate,
            has_margin_erosion,
            has_unbilled_leakage,
            risk_level,
            risk_flags
        FROM gold_client_risk_summary
        WHERE has_margin_erosion = TRUE OR has_unbilled_leakage = TRUE
        ORDER BY
            CASE risk_level WHEN 'CRITICAL' THEN 1 WHEN 'HIGH' THEN 2 ELSE 3 END,
            unbilled_revenue_leakage_idr DESC,
            actual_gross_margin_pct ASC;
        """
    ).fetchall()
    for r in client_rows:
        client_name = str(r[0])
        rev = int(r[1])
        leak_idr = int(r[2])
        leak_cnt = int(r[3])
        gp = int(r[4])
        gm_pct = round(float(r[5]), 2) if r[5] is not None else 0.0
        overrun = round(float(r[6]), 2)
        has_margin = bool(r[7])
        has_leak = bool(r[8])
        risk_level = str(r[9])
        risk_flags = str(r[10])

        if has_margin:
            sev = "CRITICAL" if risk_level == "CRITICAL" else "HIGH"
            add_candidate(
                category="MARGIN_EROSION_RISK",
                severity=sev,
                entity_key=f"CLIENT:{client_name}",
                state_signature=f"gm={gm_pct:.2f}|gp={gp}|overrun={overrun:.2f}",
                title=f"Client Margin Erosion: {client_name} ({gm_pct:.2f}% GM)",
                summary=(
                    f"{client_name} dropped to {gm_pct:.2f}% gross margin (GP: {fmt_idr(gp)}, "
                    f"overrun: {overrun:.2f}%, risk flags: {risk_flags})."
                ),
                recommended_action=(
                    f"Convene delivery-commercial recovery review for {client_name} to curb scope creep "
                    "and negotiate a paid Change Request."
                ),
                metrics_payload={
                    "client_name": client_name,
                    "actual_gross_margin_pct": gm_pct,
                    "gross_profit_idr": gp,
                    "recognized_revenue_idr": rev,
                    "man_days_overrun_rate": overrun,
                    "risk_level": risk_level,
                },
            )

        if has_leak:
            sev = "CRITICAL" if risk_level == "CRITICAL" else "HIGH"
            add_candidate(
                category="UNBILLED_DEAL_LEAKAGE",
                severity=sev,
                entity_key=f"CLIENT:{client_name}",
                state_signature=f"leak_idr={leak_idr}|leak_cnt={leak_cnt}",
                title=f"Unbilled Deal Leakage: {client_name} ({fmt_idr(leak_idr)} | {leak_cnt} Deals)",
                summary=(
                    f"{client_name} has {leak_cnt} Closed Won deal(s) unbilled >30 days after close, "
                    f"exposing {fmt_idr(leak_idr)} in revenue leakage."
                ),
                recommended_action=(
                    f"Assign BDE owner follow-up with {client_name} procurement to obtain PO/BAST "
                    "and issue clean ERP invoices within 24 hours."
                ),
                metrics_payload={
                    "client_name": client_name,
                    "unbilled_revenue_leakage_idr": leak_idr,
                    "unbilled_leakage_deal_count": leak_cnt,
                    "risk_level": risk_level,
                },
            )

    return candidates


def build_slack_webhook_payload(alert: dict[str, Any], dispatched_at_iso: str) -> dict[str, Any]:
    """Format an actionable Slack/Webhook-compatible Block Kit JSON payload."""
    sev_tag = f"[{alert['severity']}]"
    return {
        "channel": alert["target_channel"],
        "username": "B2B-IT-Pipeline-Auditor",
        "text": f"{sev_tag} {alert['title']} (Owner: {alert['owner']})",
        "blocks": [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": f"{sev_tag} {alert['title']}"[:150],
                },
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Category:*\n`{alert['category']}`"},
                    {"type": "mrkdwn", "text": f"*Owner:*\n{alert['owner']}"},
                    {"type": "mrkdwn", "text": f"*Channel:*\n`{alert['target_channel']}`"},
                    {"type": "mrkdwn", "text": f"*SLA:*\n{alert['sla_hours']}h"},
                ],
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Finding:* {alert['summary']}\n*Action:* {alert['recommended_action']}",
                },
            },
            {
                "type": "context",
                "elements": [
                    {
                        "type": "mrkdwn",
                        "text": (
                            f"Alert ID: `{alert['alert_id']}` | Entity: `{alert['entity_key']}` | "
                            f"Dispatched: `{dispatched_at_iso}` | Guardrail: `VERIFICATION_STATUS: PASSED`"
                        ),
                    }
                ],
            },
        ],
        "metadata": {
            "alert_id": alert["alert_id"],
            "alert_fingerprint": alert["alert_fingerprint"],
            "category": alert["category"],
            "severity": alert["severity"],
            "target_channel": alert["target_channel"],
            "owner": alert["owner"],
            "entity_key": alert["entity_key"],
            "sla_hours": alert["sla_hours"],
            "dispatched_at": dispatched_at_iso,
            "metrics": alert["metrics"],
        },
    }


def post_webhook(webhook_url: str, payload: dict[str, Any]) -> bool:
    """Optionally POST alert JSON payload to ALERT_WEBHOOK_URL."""
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return 200 <= resp.status < 300
    except (urllib.error.URLError, TimeoutError):
        return False


def dispatch_alerts() -> dict[str, Any]:
    project_root = Path(__file__).resolve().parents[1]
    report_path = project_root / "reports" / "daily_audit_report.md"
    outbox_path = project_root / "reports" / "outbox_alerts.json"
    metrics_path = project_root / "semantic_layer" / "metrics.yaml"
    db_path = project_root / "warehouse" / "b2b_it.duckdb"

    # 1. Verification Circuit Breaker Gate
    verification_badge = verify_circuit_breaker(report_path)

    if not db_path.exists():
        raise FileNotFoundError("DuckDB warehouse not found. Run pipeline/run_medallion.py first.")

    semantic_cfg = load_semantic_layer(metrics_path)
    webhook_url = os.environ.get("ALERT_WEBHOOK_URL", "").strip()
    now_utc = datetime.now(timezone.utc)
    now_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    now_sql = now_utc.strftime("%Y-%m-%d %H:%M:%S")

    con = duckdb.connect(str(db_path))
    try:
        ensure_dispatch_log_table(con)
        candidates = collect_candidate_alerts(con, semantic_cfg)

        existing_fps = {
            str(row[0])
            for row in con.execute("SELECT alert_fingerprint FROM gold_alert_dispatch_log").fetchall()
        }

        newly_dispatched: list[dict[str, Any]] = []
        skipped_duplicates = 0

        for alert in candidates:
            fp = alert["alert_fingerprint"]
            if fp in existing_fps:
                skipped_duplicates += 1
                continue

            payload = build_slack_webhook_payload(alert, now_iso)
            if webhook_url:
                ok = post_webhook(webhook_url, payload)
                delivery_mode = "WEBHOOK_POSTED" if ok else "WEBHOOK_FAILED_OUTBOX_SAVED"
            else:
                delivery_mode = "OUTBOX_JSON_LOCAL"

            payload["metadata"]["delivery_mode"] = delivery_mode

            con.execute(
                """
                INSERT INTO gold_alert_dispatch_log (
                    alert_id,
                    alert_fingerprint,
                    category,
                    severity,
                    target_channel,
                    entity_key,
                    dispatched_at,
                    delivery_mode
                ) VALUES (?, ?, ?, ?, ?, ?, CAST(? AS TIMESTAMP), ?)
                """,
                [
                    alert["alert_id"],
                    fp,
                    alert["category"],
                    alert["severity"],
                    alert["target_channel"],
                    alert["entity_key"],
                    now_sql,
                    delivery_mode,
                ],
            )
            existing_fps.add(fp)
            newly_dispatched.append(payload)

        total_logged = int(con.execute("SELECT COUNT(*) FROM gold_alert_dispatch_log").fetchone()[0])
        channel_rows = con.execute(
            """
            SELECT target_channel, category, COUNT(*)::BIGINT AS cnt
            FROM gold_alert_dispatch_log
            GROUP BY target_channel, category
            ORDER BY target_channel, category;
            """
        ).fetchall()
    finally:
        con.close()

    # Persist outbox_alerts.json cleanly (preserve prior dispatched payloads on idempotent 0-new runs)
    prior_alerts: list[dict[str, Any]] = []
    if outbox_path.exists():
        try:
            existing_doc = json.loads(outbox_path.read_text(encoding="utf-8"))
            if isinstance(existing_doc, dict) and isinstance(existing_doc.get("alerts"), list):
                prior_alerts = existing_doc["alerts"]
        except json.JSONDecodeError:
            prior_alerts = []

    merged_alerts = prior_alerts + newly_dispatched
    by_channel = Counter(a["channel"] for a in merged_alerts)
    by_category = Counter(a["metadata"]["category"] for a in merged_alerts)
    by_severity = Counter(a["metadata"]["severity"] for a in merged_alerts)

    outbox_doc = {
        "last_run_at": now_iso,
        "circuit_breaker_status": verification_badge,
        "last_run_candidates_evaluated": len(candidates),
        "last_run_newly_dispatched": len(newly_dispatched),
        "last_run_skipped_duplicates": skipped_duplicates,
        "total_logged_alerts_in_db": total_logged,
        "summary_by_channel": dict(sorted(by_channel.items())),
        "summary_by_category": dict(sorted(by_category.items())),
        "summary_by_severity": dict(sorted(by_severity.items())),
        "alerts": merged_alerts,
    }
    outbox_path.parent.mkdir(parents=True, exist_ok=True)
    outbox_path.write_text(json.dumps(outbox_doc, indent=2), encoding="utf-8")

    return {
        "circuit_breaker_status": verification_badge,
        "candidates_evaluated": len(candidates),
        "newly_dispatched": len(newly_dispatched),
        "skipped_duplicates": skipped_duplicates,
        "total_logged_alerts": total_logged,
        "channel_breakdown": channel_rows,
        "outbox_path": str(outbox_path),
    }


def main() -> None:
    result = dispatch_alerts()
    print(f"[OK] Circuit Breaker Passed: {result['circuit_breaker_status']}")
    print(
        f"[OK] Alerts evaluated: {result['candidates_evaluated']} | "
        f"Newly dispatched: {result['newly_dispatched']} | "
        f"Skipped (idempotent duplicates): {result['skipped_duplicates']}"
    )
    print(f"[OK] gold_alert_dispatch_log total rows: {result['total_logged_alerts']}")
    print(f"[OK] Outbox payloads saved: {result['outbox_path']}")
    print("\nRouted Alert Log Breakdown (gold_alert_dispatch_log):")
    for channel, category, cnt in result["channel_breakdown"]:
        print(f"  - {channel:<24} | {category:<24} : {cnt:>3}")


if __name__ == "__main__":
    main()
