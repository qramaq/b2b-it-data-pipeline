"""
Idempotent Medallion Architecture ETL Pipeline (Bronze -> Silver -> Gold).

Stores all tables in a single local DuckDB database at warehouse/b2b_it.duckdb.
All business metric definitions and governance thresholds are loaded from
semantic_layer/metrics.yaml as the single source of truth.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import yaml


def load_semantic_layer(metrics_path: Path) -> dict[str, Any]:
    with metrics_path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def run_pipeline() -> dict[str, int]:
    project_root = Path(__file__).resolve().parents[1]
    raw_crm = project_root / "data" / "raw" / "crm_deals.csv"
    raw_erp = project_root / "data" / "raw" / "erp_billing_bast.csv"
    raw_rate_cards = project_root / "data" / "raw" / "service_rate_cards.csv"
    metrics_path = project_root / "semantic_layer" / "metrics.yaml"
    warehouse_dir = project_root / "warehouse"
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    db_path = warehouse_dir / "b2b_it.duckdb"

    if not raw_crm.exists() or not raw_erp.exists() or not raw_rate_cards.exists():
        raise FileNotFoundError(
            "Raw CSV files not found in data/raw/. Run data_generator/generate_b2b_it_data.py first."
        )

    semantic_cfg = load_semantic_layer(metrics_path)
    gov = semantic_cfg["governance"]
    metrics = semantic_cfg["metrics"]

    leakage_grace_days = int(gov["leakage_grace_days"])
    service_line_overrun_threshold = float(gov["service_line_overrun_threshold_pct"])
    client_severe_overrun_threshold = float(gov["client_severe_overrun_threshold_pct"])
    margin_erosion_threshold = float(gov["margin_erosion_threshold_pct"])

    recognized_revenue_expr = metrics["recognized_revenue_idr"]["sql_expression"]
    bast_to_cash_expr = metrics["bast_to_cash_days"]["sql_expression"]
    overrun_rate_expr = metrics["man_days_overrun_rate"]["sql_expression"]
    delivery_cost_row_expr = metrics["actual_delivery_cost_idr"]["row_expression"]
    delivery_cost_agg_expr = metrics["actual_delivery_cost_idr"]["sql_expression"]
    gross_margin_expr = metrics["actual_gross_margin_pct"]["sql_expression"]

    con = duckdb.connect(str(db_path))
    try:
        # ------------------------------------------------------------------
        # Helper SQL Macros (mixed date parsing & client name normalization)
        # ------------------------------------------------------------------
        con.execute(
            """
            CREATE OR REPLACE MACRO parse_mixed_date(val) AS (
                CASE
                    WHEN NULLIF(TRIM(val), '') IS NULL THEN NULL
                    ELSE COALESCE(
                        TRY_STRPTIME(TRIM(val), '%Y-%m-%d'),
                        TRY_STRPTIME(TRIM(val), '%d/%m/%Y')
                    )::DATE
                END
            );

            CREATE OR REPLACE MACRO normalize_client_name(raw_name) AS (
                list_aggregate(
                    list_transform(
                        string_split(
                            TRIM(
                                REGEXP_REPLACE(
                                    REGEXP_REPLACE(COALESCE(raw_name, ''), '[.,]+', ' ', 'g'),
                                    '\\s+',
                                    ' ',
                                    'g'
                                )
                            ),
                            ' '
                        ),
                        lambda w: CASE
                            WHEN UPPER(w) IN ('PT', 'CV', 'UD', 'XL', 'BCA', 'BRI', 'BNI', 'IT') THEN UPPER(w)
                            WHEN UPPER(w) = 'TBK' THEN 'Tbk'
                            WHEN LENGTH(w) > 0 THEN UPPER(SUBSTR(w, 1, 1)) || LOWER(SUBSTR(w, 2))
                            ELSE ''
                        END
                    ),
                    'string_agg',
                    ' '
                )
            );
            """
        )

        # ------------------------------------------------------------------
        # 1. BRONZE LAYER: Load raw CSVs as-is (all_varchar=true) + metadata
        # ------------------------------------------------------------------
        crm_posix = raw_crm.as_posix()
        erp_posix = raw_erp.as_posix()
        rate_cards_posix = raw_rate_cards.as_posix()

        con.execute(
            f"""
            CREATE OR REPLACE TABLE bronze_crm_deals AS
            SELECT
                *,
                ROW_NUMBER() OVER () AS _source_row_num,
                CURRENT_TIMESTAMP AS _ingested_at
            FROM read_csv('{crm_posix}', header=true, all_varchar=true);
            """
        )

        con.execute(
            f"""
            CREATE OR REPLACE TABLE bronze_erp_billing AS
            SELECT
                *,
                ROW_NUMBER() OVER () AS _source_row_num,
                CURRENT_TIMESTAMP AS _ingested_at
            FROM read_csv('{erp_posix}', header=true, all_varchar=true);
            """
        )

        con.execute(
            f"""
            CREATE OR REPLACE TABLE bronze_rate_cards AS
            SELECT
                *,
                ROW_NUMBER() OVER () AS _source_row_num,
                CURRENT_TIMESTAMP AS _ingested_at
            FROM read_csv('{rate_cards_posix}', header=true, all_varchar=true);
            """
        )

        # ------------------------------------------------------------------
        # 2. SILVER LAYER: Validate, Quarantine (zero data loss), and Clean
        # ------------------------------------------------------------------
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _staged_crm AS
            WITH evaluated AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (PARTITION BY TRIM(deal_id) ORDER BY _source_row_num) AS _rn,
                    parse_mixed_date(closed_date) AS parsed_closed_date,
                    TRY_CAST(estimated_man_days AS BIGINT) AS parsed_estimated_man_days,
                    TRY_CAST(deal_value_idr AS BIGINT) AS parsed_deal_value_idr
                FROM bronze_crm_deals
            )
            SELECT
                *,
                array_to_string(
                    list_filter(
                        [
                            CASE WHEN _rn > 1 THEN 'DUPLICATE_DEAL_ID' END,
                            CASE
                                WHEN NULLIF(TRIM(closed_date), '') IS NOT NULL AND parsed_closed_date IS NULL
                                THEN 'UNPARSEABLE_CLOSED_DATE'
                            END,
                            CASE
                                WHEN parsed_deal_value_idr IS NULL OR parsed_deal_value_idr <= 0
                                THEN 'INVALID_DEAL_VALUE'
                            END
                        ],
                        lambda x: x IS NOT NULL
                    ),
                    '; '
                ) AS quarantine_reason
            FROM evaluated;
            """
        )

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _staged_erp AS
            WITH evaluated AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (PARTITION BY TRIM(invoice_id) ORDER BY _source_row_num) AS _rn,
                    parse_mixed_date(bast_date) AS parsed_bast_date,
                    parse_mixed_date(paid_date) AS parsed_paid_date,
                    TRY_CAST(actual_man_days AS BIGINT) AS parsed_actual_man_days,
                    TRY_CAST(billed_amount_idr AS BIGINT) AS parsed_billed_amount_idr
                FROM bronze_erp_billing
            )
            SELECT
                *,
                array_to_string(
                    list_filter(
                        [
                            CASE WHEN _rn > 1 THEN 'DUPLICATE_INVOICE_ID' END,
                            CASE
                                WHEN NULLIF(TRIM(billed_amount_idr), '') IS NULL
                                     OR parsed_billed_amount_idr IS NULL
                                THEN 'NULL_BILLED_AMOUNT'
                            END,
                            CASE
                                WHEN parsed_billed_amount_idr < 0
                                THEN 'NEGATIVE_BILLED_AMOUNT'
                            END,
                            CASE
                                WHEN UPPER(TRIM(COALESCE(bast_status, ''))) = 'PENDING'
                                     AND COALESCE(parsed_billed_amount_idr, 0) > 0
                                THEN 'PREMATURE_BILLING_PENDING_BAST'
                            END,
                            CASE
                                WHEN NULLIF(TRIM(bast_date), '') IS NOT NULL AND parsed_bast_date IS NULL
                                THEN 'UNPARSEABLE_BAST_DATE'
                            END,
                            CASE
                                WHEN NULLIF(TRIM(paid_date), '') IS NOT NULL AND parsed_paid_date IS NULL
                                THEN 'UNPARSEABLE_PAID_DATE'
                            END
                        ],
                        lambda x: x IS NOT NULL
                    ),
                    '; '
                ) AS quarantine_reason
            FROM evaluated;
            """
        )

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _staged_rate_cards AS
            WITH evaluated AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (PARTITION BY TRIM(service_line) ORDER BY _source_row_num) AS _rn,
                    TRY_CAST(daily_cost_rate_idr AS BIGINT) AS parsed_daily_cost_rate_idr,
                    TRY_CAST(target_gross_margin_pct AS DOUBLE) AS parsed_target_gross_margin_pct,
                    TRY_CAST(min_acceptable_margin_pct AS DOUBLE) AS parsed_min_acceptable_margin_pct,
                    parse_mixed_date(effective_date) AS parsed_effective_date
                FROM bronze_rate_cards
            )
            SELECT
                *,
                array_to_string(
                    list_filter(
                        [
                            CASE WHEN _rn > 1 THEN 'DUPLICATE_SERVICE_LINE_RATE_CARD' END,
                            CASE
                                WHEN parsed_daily_cost_rate_idr IS NULL OR parsed_daily_cost_rate_idr <= 0
                                THEN 'INVALID_DAILY_COST_RATE'
                            END,
                            CASE
                                WHEN parsed_target_gross_margin_pct IS NULL
                                     OR parsed_target_gross_margin_pct <= 0
                                     OR parsed_target_gross_margin_pct >= 100
                                THEN 'INVALID_TARGET_MARGIN'
                            END,
                            CASE
                                WHEN NULLIF(TRIM(effective_date), '') IS NOT NULL AND parsed_effective_date IS NULL
                                THEN 'UNPARSEABLE_EFFECTIVE_DATE'
                            END
                        ],
                        lambda x: x IS NOT NULL
                    ),
                    '; '
                ) AS quarantine_reason
            FROM evaluated;
            """
        )

        # Clean Silver Rate Cards reference table
        con.execute(
            """
            CREATE OR REPLACE TABLE silver_rate_cards AS
            SELECT
                TRIM(rate_card_id) AS rate_card_id,
                TRIM(service_line) AS service_line,
                parsed_daily_cost_rate_idr AS daily_cost_rate_idr,
                ROUND(parsed_target_gross_margin_pct, 2) AS target_gross_margin_pct,
                ROUND(COALESCE(parsed_min_acceptable_margin_pct, 15.0), 2) AS min_acceptable_margin_pct,
                parsed_effective_date AS effective_date,
                UPPER(TRIM(COALESCE(currency, 'IDR'))) AS currency,
                _ingested_at,
                CURRENT_TIMESTAMP AS _silver_loaded_at
            FROM _staged_rate_cards
            WHERE quarantine_reason = ''
            ORDER BY rate_card_id;
            """
        )

        # Unified Silver Quarantine Table (never deletes invalid or duplicate data)
        con.execute(
            """
            CREATE OR REPLACE TABLE silver_quarantine AS
            SELECT
                'bronze_crm_deals' AS source_table,
                TRIM(deal_id) AS record_id,
                TRIM(deal_id) AS deal_id,
                quarantine_reason,
                to_json({
                    'deal_id': deal_id,
                    'client_name': client_name,
                    'service_line': service_line,
                    'estimated_man_days': estimated_man_days,
                    'deal_value_idr': deal_value_idr,
                    'deal_stage': deal_stage,
                    'closed_date': closed_date,
                    'bde_owner': bde_owner
                }) AS raw_payload,
                _ingested_at,
                CURRENT_TIMESTAMP AS _quarantined_at
            FROM _staged_crm
            WHERE quarantine_reason <> ''

            UNION ALL

            SELECT
                'bronze_erp_billing' AS source_table,
                TRIM(invoice_id) AS record_id,
                TRIM(deal_id) AS deal_id,
                quarantine_reason,
                to_json({
                    'invoice_id': invoice_id,
                    'deal_id': deal_id,
                    'po_number': po_number,
                    'bast_status': bast_status,
                    'bast_date': bast_date,
                    'actual_man_days': actual_man_days,
                    'billed_amount_idr': billed_amount_idr,
                    'payment_status': payment_status,
                    'paid_date': paid_date
                }) AS raw_payload,
                _ingested_at,
                CURRENT_TIMESTAMP AS _quarantined_at
            FROM _staged_erp
            WHERE quarantine_reason <> ''

            UNION ALL

            SELECT
                'bronze_rate_cards' AS source_table,
                TRIM(rate_card_id) AS record_id,
                NULL::VARCHAR AS deal_id,
                quarantine_reason,
                to_json({
                    'rate_card_id': rate_card_id,
                    'service_line': service_line,
                    'daily_cost_rate_idr': daily_cost_rate_idr,
                    'target_gross_margin_pct': target_gross_margin_pct,
                    'min_acceptable_margin_pct': min_acceptable_margin_pct,
                    'effective_date': effective_date,
                    'currency': currency
                }) AS raw_payload,
                _ingested_at,
                CURRENT_TIMESTAMP AS _quarantined_at
            FROM _staged_rate_cards
            WHERE quarantine_reason <> '';
            """
        )

        # Silver Clean Projects (standardized YYYY-MM-DD dates, normalized client_name,
        # deduplicated left join + Rate Card COGS & Project P&L profitability)
        con.execute(
            f"""
            CREATE OR REPLACE TABLE silver_clean_projects AS
            WITH clean_crm AS (
                SELECT
                    TRIM(deal_id) AS deal_id,
                    normalize_client_name(client_name) AS client_name,
                    TRIM(client_name) AS raw_client_name,
                    TRIM(service_line) AS service_line,
                    parsed_estimated_man_days AS estimated_man_days,
                    parsed_deal_value_idr AS deal_value_idr,
                    TRIM(deal_stage) AS deal_stage,
                    parsed_closed_date AS closed_date,
                    TRIM(bde_owner) AS bde_owner,
                    _ingested_at AS crm_ingested_at
                FROM _staged_crm
                WHERE quarantine_reason = ''
            ),
            clean_erp AS (
                SELECT
                    TRIM(invoice_id) AS invoice_id,
                    TRIM(deal_id) AS deal_id,
                    TRIM(po_number) AS po_number,
                    TRIM(bast_status) AS bast_status,
                    parsed_bast_date AS bast_date,
                    parsed_actual_man_days AS actual_man_days,
                    parsed_billed_amount_idr AS billed_amount_idr,
                    TRIM(payment_status) AS payment_status,
                    parsed_paid_date AS paid_date,
                    _ingested_at AS erp_ingested_at
                FROM _staged_erp
                WHERE quarantine_reason = ''
            ),
            joined_base AS (
                SELECT
                    c.deal_id,
                    c.client_name,
                    c.raw_client_name,
                    c.service_line,
                    c.estimated_man_days,
                    c.deal_value_idr,
                    c.deal_stage,
                    c.closed_date,
                    c.bde_owner,
                    e.invoice_id,
                    e.po_number,
                    e.bast_status,
                    e.bast_date,
                    e.actual_man_days,
                    e.billed_amount_idr,
                    e.payment_status,
                    e.paid_date,
                    r.daily_cost_rate_idr,
                    r.target_gross_margin_pct,
                    CASE
                        WHEN e.bast_status = 'Signed' THEN COALESCE(e.billed_amount_idr, 0)
                        ELSE 0
                    END::BIGINT AS recognized_revenue_idr,
                    ({delivery_cost_row_expr})::BIGINT AS actual_delivery_cost_idr,
                    CASE
                        WHEN c.deal_stage = 'Closed Won'
                             AND e.invoice_id IS NULL
                             AND DATEDIFF('day', c.closed_date, CURRENT_DATE) > {leakage_grace_days}
                        THEN TRUE
                        ELSE FALSE
                    END AS is_unbilled_leakage
                FROM clean_crm c
                LEFT JOIN clean_erp e
                    ON c.deal_id = e.deal_id
                LEFT JOIN silver_rate_cards r
                    ON c.service_line = r.service_line
            ),
            with_pnl AS (
                SELECT
                    *,
                    (recognized_revenue_idr - actual_delivery_cost_idr)::BIGINT AS gross_profit_idr,
                    {gross_margin_expr} AS actual_gross_margin_pct
                FROM joined_base
            )
            SELECT
                *,
                CASE
                    WHEN actual_gross_margin_pct IS NOT NULL
                         AND actual_gross_margin_pct < {margin_erosion_threshold}
                    THEN 'MARGIN_EROSION_RISK'
                    ELSE 'OK'
                END AS margin_risk_flag,
                CURRENT_TIMESTAMP AS _silver_loaded_at
            FROM with_pnl;
            """
        )

        # Row-conservation integrity check (zero silent data loss across all Bronze sources)
        reconciliation = con.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM bronze_crm_deals) AS bronze_crm,
                (SELECT COUNT(*) FROM _staged_crm WHERE quarantine_reason = '') AS clean_crm,
                (SELECT COUNT(*) FROM silver_quarantine WHERE source_table = 'bronze_crm_deals') AS quar_crm,
                (SELECT COUNT(*) FROM bronze_erp_billing) AS bronze_erp,
                (SELECT COUNT(*) FROM _staged_erp WHERE quarantine_reason = '') AS clean_erp,
                (SELECT COUNT(*) FROM silver_quarantine WHERE source_table = 'bronze_erp_billing') AS quar_erp,
                (SELECT COUNT(*) FROM bronze_rate_cards) AS bronze_rc,
                (SELECT COUNT(*) FROM silver_rate_cards) AS clean_rc,
                (SELECT COUNT(*) FROM silver_quarantine WHERE source_table = 'bronze_rate_cards') AS quar_rc
            """
        ).fetchone()
        assert reconciliation is not None
        b_crm, c_crm, q_crm, b_erp, c_erp, q_erp, b_rc, c_rc, q_rc = reconciliation
        if b_crm != c_crm + q_crm or b_erp != c_erp + q_erp or b_rc != c_rc + q_rc:
            raise RuntimeError(
                f"Row conservation violation! CRM: {b_crm}!={c_crm}+{q_crm}; "
                f"ERP: {b_erp}!={c_erp}+{q_erp}; RateCards: {b_rc}!={c_rc}+{q_rc}"
            )

        # ------------------------------------------------------------------
        # 3. GOLD LAYER: Semantic-Layer Aggregations (Revenue + P&L)
        # ------------------------------------------------------------------
        con.execute(
            f"""
            CREATE OR REPLACE TABLE gold_service_line_summary AS
            WITH deal_grain AS (
                SELECT
                    deal_id,
                    ANY_VALUE(service_line) AS service_line,
                    ANY_VALUE(deal_stage) AS deal_stage,
                    ANY_VALUE(deal_value_idr) AS deal_value_idr,
                    ANY_VALUE(estimated_man_days) AS estimated_man_days,
                    ANY_VALUE(closed_date) AS closed_date,
                    COUNT(invoice_id) AS invoice_count,
                    SUM(actual_man_days) AS total_actual_man_days,
                    BOOL_OR(is_unbilled_leakage) AS is_unbilled_leakage
                FROM silver_clean_projects
                GROUP BY deal_id
            ),
            service_deal_agg AS (
                SELECT
                    service_line,
                    COUNT(*) AS total_deals,
                    SUM(CASE WHEN deal_stage = 'Closed Won' THEN 1 ELSE 0 END) AS closed_won_deals,
                    SUM(CASE WHEN invoice_count > 0 THEN 1 ELSE 0 END) AS billed_deals,
                    SUM(CASE WHEN is_unbilled_leakage THEN 1 ELSE 0 END) AS unbilled_leakage_deals,
                    COALESCE(SUM(CASE WHEN is_unbilled_leakage THEN deal_value_idr ELSE 0 END), 0)::BIGINT AS unbilled_revenue_leakage_idr,
                    COALESCE(SUM(CASE WHEN total_actual_man_days IS NOT NULL THEN estimated_man_days ELSE 0 END), 0)::BIGINT AS total_estimated_man_days,
                    COALESCE(SUM(CASE WHEN total_actual_man_days IS NOT NULL THEN total_actual_man_days ELSE 0 END), 0)::BIGINT AS total_actual_man_days,
                    {overrun_rate_expr} AS man_days_overrun_rate
                FROM (
                    SELECT
                        service_line,
                        deal_stage,
                        deal_value_idr,
                        CASE WHEN total_actual_man_days IS NOT NULL THEN estimated_man_days ELSE NULL END AS estimated_man_days,
                        total_actual_man_days,
                        invoice_count,
                        is_unbilled_leakage
                    FROM deal_grain
                ) d
                GROUP BY service_line
            ),
            service_invoice_agg AS (
                SELECT
                    service_line,
                    ({recognized_revenue_expr})::BIGINT AS recognized_revenue_idr,
                    ({delivery_cost_agg_expr})::BIGINT AS actual_delivery_cost_idr,
                    {bast_to_cash_expr} AS bast_to_cash_days
                FROM silver_clean_projects
                GROUP BY service_line
            ),
            combined AS (
                SELECT
                    d.service_line,
                    d.total_deals,
                    d.closed_won_deals,
                    d.billed_deals,
                    d.unbilled_leakage_deals,
                    i.recognized_revenue_idr,
                    d.unbilled_revenue_leakage_idr,
                    r.daily_cost_rate_idr,
                    r.target_gross_margin_pct,
                    i.actual_delivery_cost_idr,
                    (i.recognized_revenue_idr - i.actual_delivery_cost_idr)::BIGINT AS gross_profit_idr,
                    d.total_estimated_man_days,
                    d.total_actual_man_days,
                    d.man_days_overrun_rate,
                    i.bast_to_cash_days
                FROM service_deal_agg d
                JOIN service_invoice_agg i
                    ON d.service_line = i.service_line
                JOIN silver_rate_cards r
                    ON d.service_line = r.service_line
            ),
            with_margin AS (
                SELECT
                    *,
                    {gross_margin_expr} AS actual_gross_margin_pct
                FROM combined
            )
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
                (man_days_overrun_rate > {service_line_overrun_threshold}) AS overrun_anomaly_flag,
                (actual_gross_margin_pct IS NOT NULL AND actual_gross_margin_pct < {margin_erosion_threshold}) AS margin_erosion_flag,
                CASE
                    WHEN actual_gross_margin_pct IS NOT NULL AND actual_gross_margin_pct < {margin_erosion_threshold}
                    THEN 'MARGIN_EROSION_RISK'
                    ELSE 'OK'
                END AS margin_risk_flag,
                CURRENT_TIMESTAMP AS _gold_loaded_at
            FROM with_margin
            ORDER BY recognized_revenue_idr DESC;
            """
        )

        con.execute(
            f"""
            CREATE OR REPLACE TABLE gold_client_risk_summary AS
            WITH deal_grain AS (
                SELECT
                    deal_id,
                    ANY_VALUE(client_name) AS client_name,
                    ANY_VALUE(deal_stage) AS deal_stage,
                    ANY_VALUE(deal_value_idr) AS deal_value_idr,
                    ANY_VALUE(estimated_man_days) AS estimated_man_days,
                    ANY_VALUE(closed_date) AS closed_date,
                    COUNT(invoice_id) AS invoice_count,
                    SUM(actual_man_days) AS total_actual_man_days,
                    BOOL_OR(is_unbilled_leakage) AS is_unbilled_leakage
                FROM silver_clean_projects
                GROUP BY deal_id
            ),
            client_deal_agg AS (
                SELECT
                    client_name,
                    COUNT(*) AS total_deals,
                    SUM(CASE WHEN deal_stage = 'Closed Won' THEN 1 ELSE 0 END) AS closed_won_deals,
                    SUM(CASE WHEN is_unbilled_leakage THEN 1 ELSE 0 END) AS unbilled_leakage_deal_count,
                    COALESCE(SUM(CASE WHEN is_unbilled_leakage THEN deal_value_idr ELSE 0 END), 0)::BIGINT AS unbilled_revenue_leakage_idr,
                    COALESCE(SUM(CASE WHEN total_actual_man_days IS NOT NULL THEN estimated_man_days ELSE 0 END), 0)::BIGINT AS total_estimated_man_days,
                    COALESCE(SUM(CASE WHEN total_actual_man_days IS NOT NULL THEN total_actual_man_days ELSE 0 END), 0)::BIGINT AS total_actual_man_days,
                    {overrun_rate_expr} AS man_days_overrun_rate
                FROM (
                    SELECT
                        client_name,
                        deal_stage,
                        deal_value_idr,
                        CASE WHEN total_actual_man_days IS NOT NULL THEN estimated_man_days ELSE NULL END AS estimated_man_days,
                        total_actual_man_days,
                        is_unbilled_leakage
                    FROM deal_grain
                ) d
                GROUP BY client_name
            ),
            client_invoice_agg AS (
                SELECT
                    client_name,
                    ({recognized_revenue_expr})::BIGINT AS recognized_revenue_idr,
                    ({delivery_cost_agg_expr})::BIGINT AS actual_delivery_cost_idr,
                    {bast_to_cash_expr} AS bast_to_cash_days
                FROM silver_clean_projects
                GROUP BY client_name
            ),
            combined AS (
                SELECT
                    d.client_name,
                    d.total_deals,
                    d.closed_won_deals,
                    i.recognized_revenue_idr,
                    d.unbilled_revenue_leakage_idr,
                    d.unbilled_leakage_deal_count,
                    i.actual_delivery_cost_idr,
                    (i.recognized_revenue_idr - i.actual_delivery_cost_idr)::BIGINT AS gross_profit_idr,
                    d.total_estimated_man_days,
                    d.total_actual_man_days,
                    d.man_days_overrun_rate,
                    i.bast_to_cash_days
                FROM client_deal_agg d
                JOIN client_invoice_agg i
                    ON d.client_name = i.client_name
            ),
            with_margin AS (
                SELECT
                    *,
                    {gross_margin_expr} AS actual_gross_margin_pct
                FROM combined
            ),
            with_flags AS (
                SELECT
                    *,
                    (man_days_overrun_rate > {client_severe_overrun_threshold}) AS has_severe_overrun,
                    (unbilled_revenue_leakage_idr > 0) AS has_unbilled_leakage,
                    (actual_gross_margin_pct IS NOT NULL AND actual_gross_margin_pct < {margin_erosion_threshold}) AS has_margin_erosion
                FROM with_margin
            )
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
                total_estimated_man_days,
                total_actual_man_days,
                man_days_overrun_rate,
                bast_to_cash_days,
                has_severe_overrun,
                has_unbilled_leakage,
                has_margin_erosion,
                CASE
                    WHEN (has_severe_overrun AND has_unbilled_leakage)
                         OR (has_margin_erosion AND (has_severe_overrun OR has_unbilled_leakage))
                    THEN 'CRITICAL'
                    WHEN has_severe_overrun OR has_unbilled_leakage OR has_margin_erosion
                    THEN 'HIGH'
                    ELSE 'NORMAL'
                END AS risk_level,
                COALESCE(
                    NULLIF(
                        array_to_string(
                            list_filter(
                                [
                                    CASE WHEN has_severe_overrun THEN 'SEVERE_MAN_DAYS_OVERRUN' END,
                                    CASE WHEN has_unbilled_leakage THEN 'UNBILLED_DEAL_LEAKAGE' END,
                                    CASE WHEN has_margin_erosion THEN 'MARGIN_EROSION_RISK' END
                                ],
                                lambda x: x IS NOT NULL
                            ),
                            '; '
                        ),
                        ''
                    ),
                    'NONE'
                ) AS risk_flags,
                CURRENT_TIMESTAMP AS _gold_loaded_at
            FROM with_flags
            ORDER BY
                CASE risk_level WHEN 'CRITICAL' THEN 1 WHEN 'HIGH' THEN 2 ELSE 3 END,
                has_margin_erosion DESC,
                unbilled_revenue_leakage_idr DESC,
                man_days_overrun_rate DESC;
            """
        )

        tables = [
            "bronze_crm_deals",
            "bronze_erp_billing",
            "bronze_rate_cards",
            "silver_rate_cards",
            "silver_clean_projects",
            "silver_quarantine",
            "gold_service_line_summary",
            "gold_client_risk_summary",
        ]
        counts = {}
        for tbl in tables:
            row = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()
            counts[tbl] = int(row[0]) if row else 0

        return counts
    finally:
        con.close()


def main() -> None:
    counts = run_pipeline()
    print("[OK] Medallion ETL Pipeline completed successfully (warehouse/b2b_it.duckdb).")
    print("\nTable Row Counts:")
    for tbl, cnt in counts.items():
        print(f"  - {tbl:<28}: {cnt:>6}")


if __name__ == "__main__":
    main()
