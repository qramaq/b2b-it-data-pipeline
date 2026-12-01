"""
Idempotent Medallion Architecture ETL Pipeline (Bronze -> Silver -> Gold).

Stores all tables in a single local DuckDB database at warehouse/b2b_it.duckdb.
Processes both the initial Day-1 ERP batch and Day-2 incremental ERP batch
sequentially to maintain an SCD Type 2 history table (silver_project_status_history)
and compute BAST approval bottleneck analytics (gold_bast_bottleneck_summary).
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


def _stage_erp_batch(con: duckdb.DuckDBPyConnection, bronze_table: str, staged_table: str) -> None:
    """Validate and stage an ERP Bronze table without losing defective rows."""
    cols = {
        row[0].lower()
        for row in con.execute(f"DESCRIBE {bronze_table}").fetchall()
    }
    status_updated_expr = (
        "parse_mixed_date(status_updated_at)"
        if "status_updated_at" in cols
        else "COALESCE(parse_mixed_date(bast_date), CURRENT_DATE)"
    )
    raw_status_updated_expr = "status_updated_at" if "status_updated_at" in cols else "NULL::VARCHAR"

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE {staged_table} AS
        WITH evaluated AS (
            SELECT
                *,
                {raw_status_updated_expr} AS raw_status_updated_at,
                ROW_NUMBER() OVER (PARTITION BY TRIM(invoice_id) ORDER BY _source_row_num) AS _rn,
                parse_mixed_date(bast_date) AS parsed_bast_date,
                parse_mixed_date(paid_date) AS parsed_paid_date,
                {status_updated_expr} AS parsed_status_updated_at,
                TRY_CAST(actual_man_days AS BIGINT) AS parsed_actual_man_days,
                TRY_CAST(billed_amount_idr AS BIGINT) AS parsed_billed_amount_idr
            FROM {bronze_table}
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


def _apply_scd2_batch(
    con: duckdb.DuckDBPyConnection,
    staged_erp_table: str,
    batch_label: str,
    delivery_cost_row_expr: str,
    gross_margin_expr: str,
) -> None:
    """
    Apply a clean ERP batch sequentially to silver_project_status_history using SCD Type 2:
      1. Expire current records whose record_hash changed (valid_to = effective_ts, is_current = FALSE).
      2. Insert new current versions for changed records and brand-new invoice_ids.
    """
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _scd2_incoming AS
        WITH clean_erp AS (
            SELECT
                TRIM(invoice_id) AS invoice_id,
                TRIM(deal_id) AS deal_id,
                TRIM(bast_status) AS bast_status,
                parsed_bast_date AS bast_date,
                parsed_actual_man_days AS actual_man_days,
                parsed_billed_amount_idr AS billed_amount_idr,
                TRIM(payment_status) AS payment_status,
                COALESCE(parsed_status_updated_at, parsed_bast_date, CURRENT_DATE)::TIMESTAMP AS effective_ts
            FROM {staged_erp_table}
            WHERE quarantine_reason = ''
        ),
        enriched AS (
            SELECT
                e.deal_id,
                e.invoice_id,
                c.client_name,
                c.service_line,
                e.bast_status,
                e.actual_man_days,
                e.billed_amount_idr,
                e.payment_status,
                CASE
                    WHEN e.bast_status = 'Signed' THEN COALESCE(e.billed_amount_idr, 0)
                    ELSE 0
                END::BIGINT AS recognized_revenue_idr,
                ({delivery_cost_row_expr})::BIGINT AS actual_delivery_cost_idr,
                e.effective_ts
            FROM clean_erp e
            JOIN _clean_crm c
                ON e.deal_id = c.deal_id
            LEFT JOIN silver_rate_cards r
                ON c.service_line = r.service_line
        ),
        with_margin AS (
            SELECT
                *,
                {gross_margin_expr} AS actual_gross_margin_pct
            FROM enriched
        )
        SELECT
            deal_id,
            invoice_id,
            client_name,
            service_line,
            bast_status,
            actual_man_days,
            actual_gross_margin_pct,
            MD5(
                CONCAT_WS(
                    '|',
                    COALESCE(bast_status, ''),
                    COALESCE(CAST(actual_man_days AS VARCHAR), ''),
                    COALESCE(CAST(billed_amount_idr AS VARCHAR), ''),
                    COALESCE(payment_status, ''),
                    COALESCE(CAST(actual_gross_margin_pct AS VARCHAR), '')
                )
            ) AS record_hash,
            effective_ts
        FROM with_margin;
        """
    )

    # Step 1: Expire existing current rows whose tracked attributes changed
    con.execute(
        """
        UPDATE silver_project_status_history AS hist
        SET
            valid_to = GREATEST(inc.effective_ts, hist.valid_from),
            is_current = FALSE
        FROM _scd2_incoming AS inc
        WHERE hist.invoice_id = inc.invoice_id
          AND hist.is_current = TRUE
          AND hist.record_hash <> inc.record_hash;
        """
    )

    # Step 2: Insert new versions for changed rows and brand-new invoices
    con.execute(
        f"""
        INSERT INTO silver_project_status_history (
            history_sk,
            deal_id,
            invoice_id,
            client_name,
            service_line,
            bast_status,
            actual_man_days,
            actual_gross_margin_pct,
            record_hash,
            valid_from,
            valid_to,
            is_current,
            _batch_id
        )
        WITH max_sk AS (
            SELECT COALESCE(MAX(history_sk), 0) AS base_sk
            FROM silver_project_status_history
        ),
        to_insert AS (
            SELECT inc.*
            FROM _scd2_incoming inc
            LEFT JOIN silver_project_status_history curr
                ON inc.invoice_id = curr.invoice_id
               AND curr.is_current = TRUE
            WHERE curr.invoice_id IS NULL
        )
        SELECT
            (SELECT base_sk FROM max_sk) + ROW_NUMBER() OVER (ORDER BY invoice_id) AS history_sk,
            deal_id,
            invoice_id,
            client_name,
            service_line,
            bast_status,
            actual_man_days,
            actual_gross_margin_pct,
            record_hash,
            effective_ts AS valid_from,
            TIMESTAMP '9999-12-31 23:59:59' AS valid_to,
            TRUE AS is_current,
            '{batch_label}' AS _batch_id
        FROM to_insert;
        """
    )


def run_pipeline() -> dict[str, int]:
    project_root = Path(__file__).resolve().parents[1]
    raw_crm = project_root / "data" / "raw" / "crm_deals.csv"
    raw_erp_day1 = project_root / "data" / "raw" / "erp_billing_bast.csv"
    raw_erp_day2 = project_root / "data" / "raw" / "erp_billing_bast_day2.csv"
    raw_rate_cards = project_root / "data" / "raw" / "service_rate_cards.csv"
    metrics_path = project_root / "semantic_layer" / "metrics.yaml"
    warehouse_dir = project_root / "warehouse"
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    db_path = warehouse_dir / "b2b_it.duckdb"

    if not raw_crm.exists() or not raw_erp_day1.exists() or not raw_rate_cards.exists():
        raise FileNotFoundError(
            "Raw CSV files not found in data/raw/. Run data_generator/generate_b2b_it_data.py first."
        )

    has_day2 = raw_erp_day2.exists()

    semantic_cfg = load_semantic_layer(metrics_path)
    gov = semantic_cfg["governance"]
    metrics = semantic_cfg["metrics"]

    leakage_grace_days = int(gov["leakage_grace_days"])
    service_line_overrun_threshold = float(gov["service_line_overrun_threshold_pct"])
    client_severe_overrun_threshold = float(gov["client_severe_overrun_threshold_pct"])
    margin_erosion_threshold = float(gov["margin_erosion_threshold_pct"])
    bast_approval_bottleneck_days = float(gov["bast_approval_bottleneck_days"])
    trapped_pending_threshold_idr = int(gov["trapped_pending_bast_threshold_idr"])

    recognized_revenue_expr = metrics["recognized_revenue_idr"]["sql_expression"]
    bast_to_cash_expr = metrics["bast_to_cash_days"]["sql_expression"]
    overrun_rate_expr = metrics["man_days_overrun_rate"]["sql_expression"]
    delivery_cost_row_expr = metrics["actual_delivery_cost_idr"]["row_expression"]
    delivery_cost_agg_expr = metrics["actual_delivery_cost_idr"]["sql_expression"]
    gross_margin_expr = metrics["actual_gross_margin_pct"]["sql_expression"]
    avg_bast_approval_expr = metrics["avg_bast_approval_days"]["sql_expression"]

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
        erp_day1_posix = raw_erp_day1.as_posix()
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
            FROM read_csv('{erp_day1_posix}', header=true, all_varchar=true);
            """
        )

        if has_day2:
            erp_day2_posix = raw_erp_day2.as_posix()
            con.execute(
                f"""
                CREATE OR REPLACE TABLE bronze_erp_billing_day2 AS
                SELECT
                    *,
                    ROW_NUMBER() OVER () AS _source_row_num,
                    CURRENT_TIMESTAMP AS _ingested_at
                FROM read_csv('{erp_day2_posix}', header=true, all_varchar=true);
                """
            )
        else:
            con.execute(
                """
                CREATE OR REPLACE TABLE bronze_erp_billing_day2 AS
                SELECT * FROM bronze_erp_billing WHERE 1 = 0;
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
        # 2. SILVER LAYER: Validate, Quarantine (zero data loss), Clean & SCD2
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

        _stage_erp_batch(con, "bronze_erp_billing", "_staged_erp_day1")
        _stage_erp_batch(con, "bronze_erp_billing_day2", "_staged_erp_day2")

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
                    'paid_date': paid_date,
                    'status_updated_at': raw_status_updated_at
                }) AS raw_payload,
                _ingested_at,
                CURRENT_TIMESTAMP AS _quarantined_at
            FROM _staged_erp_day1
            WHERE quarantine_reason <> ''

            UNION ALL

            SELECT
                'bronze_erp_billing_day2' AS source_table,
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
                    'paid_date': paid_date,
                    'status_updated_at': raw_status_updated_at
                }) AS raw_payload,
                _ingested_at,
                CURRENT_TIMESTAMP AS _quarantined_at
            FROM _staged_erp_day2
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

        # Materialize clean CRM temp table for SCD2 and Silver Clean Projects
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _clean_crm AS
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
            WHERE quarantine_reason = '';
            """
        )

        # ------------------------------------------------------------------
        # 2B. SCD TYPE 2 HISTORY TABLE (Day-1 -> Day-2 sequential snapshots)
        # ------------------------------------------------------------------
        con.execute(
            """
            CREATE OR REPLACE TABLE silver_project_status_history (
                history_sk BIGINT,
                deal_id VARCHAR,
                invoice_id VARCHAR,
                client_name VARCHAR,
                service_line VARCHAR,
                bast_status VARCHAR,
                actual_man_days BIGINT,
                actual_gross_margin_pct DOUBLE,
                record_hash VARCHAR,
                valid_from TIMESTAMP,
                valid_to TIMESTAMP,
                is_current BOOLEAN,
                _batch_id VARCHAR
            );
            """
        )

        # Process Day-1 initial batch, then Day-2 incremental batch sequentially
        _apply_scd2_batch(
            con,
            staged_erp_table="_staged_erp_day1",
            batch_label="DAY_1",
            delivery_cost_row_expr=delivery_cost_row_expr,
            gross_margin_expr=gross_margin_expr,
        )
        if has_day2:
            _apply_scd2_batch(
                con,
                staged_erp_table="_staged_erp_day2",
                batch_label="DAY_2",
                delivery_cost_row_expr=delivery_cost_row_expr,
                gross_margin_expr=gross_margin_expr,
            )

        # Latest clean ERP snapshot across Day-1 & Day-2 (Day-2 supersedes Day-1 per invoice_id)
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _current_clean_erp AS
            WITH combined_erp AS (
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
                    _ingested_at AS erp_ingested_at,
                    1 AS _batch_rank
                FROM _staged_erp_day1
                WHERE quarantine_reason = ''

                UNION ALL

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
                    _ingested_at AS erp_ingested_at,
                    2 AS _batch_rank
                FROM _staged_erp_day2
                WHERE quarantine_reason = ''
            ),
            ranked AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (PARTITION BY invoice_id ORDER BY _batch_rank DESC) AS _latest_rn
                FROM combined_erp
            )
            SELECT
                invoice_id,
                deal_id,
                po_number,
                bast_status,
                bast_date,
                actual_man_days,
                billed_amount_idr,
                payment_status,
                paid_date,
                erp_ingested_at
            FROM ranked
            WHERE _latest_rn = 1;
            """
        )

        # Silver Clean Projects (current operational state after Day-1 & Day-2 + Rate Card P&L)
        con.execute(
            f"""
            CREATE OR REPLACE TABLE silver_clean_projects AS
            WITH joined_base AS (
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
                FROM _clean_crm c
                LEFT JOIN _current_clean_erp e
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

        # Row-conservation & SCD2 invariant checks (zero silent data loss)
        reconciliation = con.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM bronze_crm_deals) AS bronze_crm,
                (SELECT COUNT(*) FROM _staged_crm WHERE quarantine_reason = '') AS clean_crm,
                (SELECT COUNT(*) FROM silver_quarantine WHERE source_table = 'bronze_crm_deals') AS quar_crm,
                (SELECT COUNT(*) FROM bronze_erp_billing) AS bronze_erp1,
                (SELECT COUNT(*) FROM _staged_erp_day1 WHERE quarantine_reason = '') AS clean_erp1,
                (SELECT COUNT(*) FROM silver_quarantine WHERE source_table = 'bronze_erp_billing') AS quar_erp1,
                (SELECT COUNT(*) FROM bronze_erp_billing_day2) AS bronze_erp2,
                (SELECT COUNT(*) FROM _staged_erp_day2 WHERE quarantine_reason = '') AS clean_erp2,
                (SELECT COUNT(*) FROM silver_quarantine WHERE source_table = 'bronze_erp_billing_day2') AS quar_erp2,
                (SELECT COUNT(*) FROM bronze_rate_cards) AS bronze_rc,
                (SELECT COUNT(*) FROM silver_rate_cards) AS clean_rc,
                (SELECT COUNT(*) FROM silver_quarantine WHERE source_table = 'bronze_rate_cards') AS quar_rc,
                (SELECT COUNT(*) FROM silver_project_status_history WHERE is_current = TRUE) AS scd2_curr,
                (SELECT COUNT(DISTINCT invoice_id) FROM silver_project_status_history WHERE is_current = TRUE) AS scd2_curr_distinct,
                (SELECT COUNT(*) FROM _current_clean_erp) AS curr_erp_cnt
            """
        ).fetchone()
        assert reconciliation is not None
        (
            b_crm, c_crm, q_crm,
            b_e1, c_e1, q_e1,
            b_e2, c_e2, q_e2,
            b_rc, c_rc, q_rc,
            scd2_curr, scd2_curr_distinct, curr_erp_cnt,
        ) = reconciliation
        if b_crm != c_crm + q_crm or b_e1 != c_e1 + q_e1 or b_e2 != c_e2 + q_e2 or b_rc != c_rc + q_rc:
            raise RuntimeError(
                f"Row conservation violation! CRM:{b_crm}!={c_crm}+{q_crm}; "
                f"ERP1:{b_e1}!={c_e1}+{q_e1}; ERP2:{b_e2}!={c_e2}+{q_e2}; RC:{b_rc}!={c_rc}+{q_rc}"
            )
        if scd2_curr != scd2_curr_distinct or scd2_curr != curr_erp_cnt:
            raise RuntimeError(
                f"SCD Type 2 invariant violation! is_current rows={scd2_curr}, "
                f"distinct current invoices={scd2_curr_distinct}, current clean ERP={curr_erp_cnt}"
            )

        # ------------------------------------------------------------------
        # 3. GOLD LAYER: Semantic-Layer Aggregations (Revenue, P&L & Bottlenecks)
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

        # Gold BAST Bottleneck Summary (driven by SCD Type 2 history & current stuck BAST invoices)
        con.execute(
            f"""
            CREATE OR REPLACE TABLE gold_bast_bottleneck_summary AS
            WITH approval_durations AS (
                SELECT
                    h_prev.service_line,
                    COUNT(*)::BIGINT AS completed_bast_transitions,
                    {avg_bast_approval_expr} AS avg_bast_approval_days
                FROM silver_project_status_history h_prev
                JOIN silver_project_status_history h_curr
                    ON h_prev.invoice_id = h_curr.invoice_id
                   AND h_prev.valid_to = h_curr.valid_from
                WHERE h_prev.bast_status IN ('Pending', 'Revised')
                  AND h_curr.bast_status = 'Signed'
                GROUP BY h_prev.service_line
            ),
            stuck_current AS (
                SELECT
                    h.service_line,
                    COUNT(*)::BIGINT AS stuck_bast_invoice_count,
                    SUM(CASE WHEN h.bast_status = 'Pending' THEN 1 ELSE 0 END)::BIGINT AS stuck_pending_count,
                    SUM(CASE WHEN h.bast_status = 'Revised' THEN 1 ELSE 0 END)::BIGINT AS stuck_revised_count,
                    COALESCE(
                        SUM(COALESCE(NULLIF(p.billed_amount_idr, 0), p.deal_value_idr)),
                        0
                    )::BIGINT AS trapped_pending_bast_idr
                FROM silver_project_status_history h
                JOIN silver_clean_projects p
                    ON h.invoice_id = p.invoice_id
                WHERE h.is_current = TRUE
                  AND h.bast_status IN ('Pending', 'Revised')
                GROUP BY h.service_line
            ),
            combined AS (
                SELECT
                    r.service_line,
                    COALESCE(a.completed_bast_transitions, 0)::BIGINT AS completed_bast_transitions,
                    COALESCE(a.avg_bast_approval_days, 0.0) AS avg_bast_approval_days,
                    COALESCE(s.stuck_bast_invoice_count, 0)::BIGINT AS stuck_bast_invoice_count,
                    COALESCE(s.stuck_pending_count, 0)::BIGINT AS stuck_pending_count,
                    COALESCE(s.stuck_revised_count, 0)::BIGINT AS stuck_revised_count,
                    COALESCE(s.trapped_pending_bast_idr, 0)::BIGINT AS trapped_pending_bast_idr
                FROM silver_rate_cards r
                LEFT JOIN approval_durations a
                    ON r.service_line = a.service_line
                LEFT JOIN stuck_current s
                    ON r.service_line = s.service_line
            )
            SELECT
                service_line,
                completed_bast_transitions,
                avg_bast_approval_days,
                stuck_bast_invoice_count,
                stuck_pending_count,
                stuck_revised_count,
                trapped_pending_bast_idr,
                (avg_bast_approval_days > {bast_approval_bottleneck_days}) AS duration_bottleneck_flag,
                (trapped_pending_bast_idr > {trapped_pending_threshold_idr}) AS trapped_value_bottleneck_flag,
                CASE
                    WHEN avg_bast_approval_days > {bast_approval_bottleneck_days}
                         AND trapped_pending_bast_idr > {trapped_pending_threshold_idr}
                    THEN 'BOTTLENECK_CRITICAL'
                    WHEN avg_bast_approval_days > {bast_approval_bottleneck_days}
                         OR trapped_pending_bast_idr > {trapped_pending_threshold_idr}
                    THEN 'BOTTLENECK_WARNING'
                    ELSE 'OK'
                END AS bottleneck_status,
                CURRENT_TIMESTAMP AS _gold_loaded_at
            FROM combined
            ORDER BY trapped_pending_bast_idr DESC, avg_bast_approval_days DESC;
            """
        )

        tables = [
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
    print("[OK] Medallion ETL Pipeline (Day-1 + Day-2 SCD2) completed successfully (warehouse/b2b_it.duckdb).")
    print("\nTable Row Counts:")
    for tbl, cnt in counts.items():
        print(f"  - {tbl:<32}: {cnt:>6}")


if __name__ == "__main__":
    main()
