"""
Synthetic B2B IT Enterprise Data Generator.

Generates three realistic enterprise CSV datasets in data/raw/:
  - crm_deals.csv (500 rows)
  - erp_billing_bast.csv (450 rows)
  - service_rate_cards.csv (4 rows: COGS daily delivery cost rates & target gross margins)

Intentionally injects realistic operational data issues:
  - ~5% orphan Closed Won deals in CRM with no matching deal_id in ERP (>30 days old)
  - ~4% premature billing rows in ERP (billed_amount_idr > 0 while bast_status == 'Pending')
  - ~10% projects with scope creep (actual_man_days exceeds estimated_man_days by 30% to 75%)
  - Duplicate invoice_id records and negative/null billing edge cases
  - Mixed date formats (YYYY-MM-DD and DD/MM/YYYY) and unparseable date edge cases
  - Inconsistent client name casing and punctuation (e.g., 'PT Astra' vs 'PT. ASTRA')
"""

from __future__ import annotations

import csv
import random
from datetime import date, timedelta
from pathlib import Path

from faker import Faker

SEED = 42
CRM_ROW_COUNT = 500
ERP_ROW_COUNT = 450

SERVICE_LINES = [
    "Custom App Dev",
    "ERP Implementation",
    "Cloud Migration",
    "Managed Services",
]

SERVICE_LINE_CONFIG = {
    "Custom App Dev": {"min_md": 60, "max_md": 260, "rate_idr": (6_500_000, 8_500_000), "cash_days": (20, 48)},
    "ERP Implementation": {"min_md": 120, "max_md": 420, "rate_idr": (7_500_000, 9_500_000), "cash_days": (35, 68)},
    "Cloud Migration": {"min_md": 45, "max_md": 180, "rate_idr": (6_000_000, 8_200_000), "cash_days": (18, 42)},
    "Managed Services": {"min_md": 50, "max_md": 220, "rate_idr": (5_000_000, 7_000_000), "cash_days": (14, 34)},
}

# Standard internal delivery COGS per man-day (IDR) and target gross margin thresholds
SERVICE_RATE_CARDS = [
    {
        "rate_card_id": "RC-001",
        "service_line": "ERP Implementation",
        "daily_cost_rate_idr": 5_000_000,
        "target_gross_margin_pct": 35.0,
        "min_acceptable_margin_pct": 15.0,
        "effective_date": "2026-01-01",
        "currency": "IDR",
    },
    {
        "rate_card_id": "RC-002",
        "service_line": "Custom App Dev",
        "daily_cost_rate_idr": 4_200_000,
        "target_gross_margin_pct": 38.0,
        "min_acceptable_margin_pct": 15.0,
        "effective_date": "2026-01-01",
        "currency": "IDR",
    },
    {
        "rate_card_id": "RC-003",
        "service_line": "Cloud Migration",
        "daily_cost_rate_idr": 4_000_000,
        "target_gross_margin_pct": 38.0,
        "min_acceptable_margin_pct": 15.0,
        "effective_date": "2026-01-01",
        "currency": "IDR",
    },
    {
        "rate_card_id": "RC-004",
        "service_line": "Managed Services",
        "daily_cost_rate_idr": 3_200_000,
        "target_gross_margin_pct": 40.0,
        "min_acceptable_margin_pct": 15.0,
        "effective_date": "2026-01-01",
        "currency": "IDR",
    },
]

CANONICAL_CLIENTS = [
    "PT Astra International",
    "PT Telkom Indonesia",
    "PT Bank Mandiri",
    "PT Bank Central Asia",
    "PT Pertamina Persero",
    "PT Indofood Sukses Makmur",
    "PT Kalbe Farma",
    "PT Unilever Indonesia",
    "PT Sinar Mas Agro",
    "PT Adaro Energy",
    "PT Garudafood Putra Putri",
    "PT Mayora Indah",
    "PT Semen Indonesia",
    "PT United Tractors",
    "PT Mitra Adiperkasa",
    "PT Siloam Hospitals",
    "PT XL Axiata",
    "PT Indosat Ooredoo",
    "PT Jasa Marga",
    "PT Bukit Asam",
]

# Clients intentionally concentrated with scope creep to trigger Gold client risk flags
HIGH_SCOPE_CREEP_CLIENTS = {
    "PT Adaro Energy",
    "PT Semen Indonesia",
    "PT Jasa Marga",
}

# Accounts with higher billing/BAST friction so the portfolio shows a realistic mix
# of CRITICAL, HIGH, and NORMAL clients in gold_client_risk_summary
BILLING_FRICTION_CLIENTS = [
    "PT Adaro Energy",
    "PT Semen Indonesia",
    "PT Jasa Marga",
    "PT Pertamina Persero",
    "PT Telkom Indonesia",
    "PT Sinar Mas Agro",
    "PT Mitra Adiperkasa",
    "PT Bukit Asam",
    "PT Indosat Ooredoo",
    "PT United Tractors",
]

BDE_OWNERS = [
    "Andi Pratama",
    "Budi Santoso",
    "Citra Lestari",
    "Dewi Anggraini",
    "Eko Nugroho",
    "Farah Hidayati",
    "Gilang Ramadhan",
    "Hendra Wijaya",
]


def mess_up_client_name(canonical: str, rng: random.Random) -> str:
    """Apply realistic casing and punctuation inconsistencies to client names."""
    roll = rng.random()
    if roll < 0.55:
        return canonical
    if roll < 0.70:
        # 'PT Astra International' -> 'PT. ASTRA INTERNATIONAL'
        return canonical.replace("PT ", "PT. ", 1).upper()
    if roll < 0.82:
        # 'PT Astra International' -> 'pt. astra international'
        return canonical.replace("PT ", "pt. ", 1).lower()
    if roll < 0.92:
        # Extra spacing and trailing period
        return canonical.replace("PT ", "PT.  ", 1) + "."
    # Mixed title/prefix without period
    return canonical.replace("PT ", "Pt ", 1).upper()


def format_mixed_date(dt: date, rng: random.Random) -> str:
    """Format date using mixed YYYY-MM-DD (65%) and DD/MM/YYYY (35%) formats."""
    if rng.random() < 0.35:
        return dt.strftime("%d/%m/%Y")
    return dt.strftime("%Y-%m-%d")


def generate_datasets(output_dir: Path) -> tuple[Path, Path]:
    rng = random.Random(SEED)
    fake = Faker("id_ID")
    Faker.seed(SEED)

    today = date.today()
    output_dir.mkdir(parents=True, exist_ok=True)

    # Plan CRM deal composition (500 rows total):
    # - 25 orphan Closed Won (>30 days old, no ERP row) -> 5.0% of CRM deals
    # - 5 recent Closed Won (<=30 days old, no ERP row) -> tests 30-day grace boundary
    # - 405 billed Closed Won deals -> matched in ERP
    # - 35 Negotiation (no ERP row)
    # - 30 Proposal (no ERP row; 2 get unparseable closed_date for CRM quarantine coverage)
    deal_plans: list[str] = (
        ["ORPHAN_CLOSED_WON"] * 25
        + ["RECENT_CLOSED_WON"] * 5
        + ["BILLED_CLOSED_WON"] * 405
        + ["NEGOTIATION"] * 35
        + ["PROPOSAL"] * 30
    )
    assert len(deal_plans) == CRM_ROW_COUNT
    rng.shuffle(deal_plans)

    crm_rows: list[dict[str, object]] = []
    billed_deals_meta: list[dict[str, object]] = []
    proposal_indices: list[int] = []

    for idx, plan in enumerate(deal_plans, start=1):
        deal_id = f"DEAL-{idx:04d}"
        if plan == "ORPHAN_CLOSED_WON":
            canonical_client = rng.choice(BILLING_FRICTION_CLIENTS)
        else:
            canonical_client = rng.choice(CANONICAL_CLIENTS)
        raw_client = mess_up_client_name(canonical_client, rng)
        service_line = rng.choice(SERVICE_LINES)
        cfg = SERVICE_LINE_CONFIG[service_line]

        estimated_md = rng.randint(cfg["min_md"], cfg["max_md"])
        rate_per_md = rng.randint(cfg["rate_idr"][0], cfg["rate_idr"][1])
        deal_value_idr = int(round((estimated_md * rate_per_md) / 1_000_000) * 1_000_000)
        bde_owner = rng.choice(BDE_OWNERS)

        if plan == "ORPHAN_CLOSED_WON":
            deal_stage = "Closed Won"
            closed_dt = today - timedelta(days=rng.randint(45, 240))
            closed_date_str = format_mixed_date(closed_dt, rng)
        elif plan == "RECENT_CLOSED_WON":
            deal_stage = "Closed Won"
            closed_dt = today - timedelta(days=rng.randint(5, 20))
            closed_date_str = format_mixed_date(closed_dt, rng)
        elif plan == "BILLED_CLOSED_WON":
            deal_stage = "Closed Won"
            closed_dt = today - timedelta(days=rng.randint(60, 340))
            closed_date_str = format_mixed_date(closed_dt, rng)
        elif plan == "NEGOTIATION":
            deal_stage = "Negotiation"
            closed_dt = today + timedelta(days=rng.randint(10, 60))
            closed_date_str = format_mixed_date(closed_dt, rng)
        else:
            deal_stage = "Proposal"
            closed_dt = today + timedelta(days=rng.randint(20, 90))
            closed_date_str = format_mixed_date(closed_dt, rng)
            proposal_indices.append(idx - 1)

        crm_row = {
            "deal_id": deal_id,
            "client_name": raw_client,
            "service_line": service_line,
            "estimated_man_days": estimated_md,
            "deal_value_idr": deal_value_idr,
            "deal_stage": deal_stage,
            "closed_date": closed_date_str,
            "bde_owner": bde_owner,
        }
        crm_rows.append(crm_row)

        if plan == "BILLED_CLOSED_WON":
            billed_deals_meta.append(
                {
                    "deal_id": deal_id,
                    "canonical_client": canonical_client,
                    "service_line": service_line,
                    "estimated_man_days": estimated_md,
                    "deal_value_idr": deal_value_idr,
                    "closed_dt": closed_dt,
                }
            )

    # Inject 2 unparseable closed_date rows on Proposal deals (tests CRM quarantine without altering Closed Won)
    bad_crm_dates = ["2025-13-40", "TBD-DATE"]
    for pos, bad_dt in zip(proposal_indices[:2], bad_crm_dates):
        crm_rows[pos]["closed_date"] = bad_dt

    # Plan ERP rows (450 rows total):
    # - 405 base rows (1 per billed Closed Won deal):
    #     * 18 premature billing rows (~4.0% of 450): bast_status='Pending' and billed_amount_idr > 0
    #     * 6 negative billed_amount_idr rows
    #     * 4 null/empty billed_amount_idr rows
    #     * 6 unparseable date rows
    #     * 371 clean primary invoices
    # - 25 clean second-milestone invoices (split from 25 clean primary deals)
    # - 20 duplicate invoice_id rows
    # Total = 405 + 25 + 20 = 450 rows
    # Assign the 34 defective ERP rows preferentially to BILLING_FRICTION_CLIENTS
    # so healthy enterprise accounts remain NORMAL in gold_client_risk_summary
    defect_pool = (
        ["PREMATURE_BILLING"] * 18
        + ["NEGATIVE_AMOUNT"] * 6
        + ["NULL_AMOUNT"] * 4
        + ["UNPARSEABLE_DATE"] * 6
    )
    rng.shuffle(defect_pool)

    friction_billed_indices = [
        i
        for i, m in enumerate(billed_deals_meta)
        if str(m["canonical_client"]) in BILLING_FRICTION_CLIENTS
    ]
    selected_defect_indices = rng.sample(friction_billed_indices, k=len(defect_pool))
    erp_defect_tags = ["CLEAN"] * len(billed_deals_meta)
    for idx_pos, defect_tag in zip(selected_defect_indices, defect_pool):
        erp_defect_tags[idx_pos] = defect_tag
    assert len(erp_defect_tags) == len(billed_deals_meta) == 405

    # Select ~50 clean deals (~10% of 500 CRM deals) for severe 30%-75% scope creep,
    # concentrating heavily in ERP Implementation & high-risk clients so Gold anomalies trigger cleanly.
    clean_indices = [i for i, tag in enumerate(erp_defect_tags) if tag == "CLEAN"]
    erp_impl_clean = [
        i for i in clean_indices if billed_deals_meta[i]["service_line"] == "ERP Implementation"
    ]
    high_risk_client_clean = [
        i
        for i in clean_indices
        if billed_deals_meta[i]["canonical_client"] in HIGH_SCOPE_CREEP_CLIENTS
        and i not in erp_impl_clean
    ]
    other_clean = [
        i for i in clean_indices if i not in erp_impl_clean and i not in high_risk_client_clean
    ]

    scope_creep_indices: set[int] = set()
    # ~30 scope creep projects in ERP Implementation
    scope_creep_indices.update(rng.sample(erp_impl_clean, k=min(30, len(erp_impl_clean))))
    # ~12 scope creep projects in designated high-risk clients
    scope_creep_indices.update(rng.sample(high_risk_client_clean, k=min(12, len(high_risk_client_clean))))
    # ~10 scope creep projects across other service lines
    remaining_needed = max(0, 52 - len(scope_creep_indices))
    scope_creep_indices.update(rng.sample(other_clean, k=min(remaining_needed, len(other_clean))))

    # Pick 25 clean non-scope-creep deals to split into 2 milestone invoices
    milestone_candidates = [i for i in clean_indices if i not in scope_creep_indices]
    milestone_indices = set(rng.sample(milestone_candidates, k=25))

    erp_rows: list[dict[str, object]] = []
    clean_rows_for_duplication: list[dict[str, object]] = []
    inv_counter = 1

    def next_inv_id() -> str:
        nonlocal inv_counter
        inv = f"INV-{today.year}-{inv_counter:04d}"
        inv_counter += 1
        return inv

    def make_po_number() -> str:
        return f"PO-{today.year}-{rng.randint(10000, 99999)}"

    for i, (meta, defect) in enumerate(zip(billed_deals_meta, erp_defect_tags)):
        deal_id = str(meta["deal_id"])
        service_line = str(meta["service_line"])
        est_md = int(meta["estimated_man_days"])
        deal_val = int(meta["deal_value_idr"])
        closed_dt = meta["closed_dt"]
        assert isinstance(closed_dt, date)
        cfg = SERVICE_LINE_CONFIG[service_line]

        # Determine actual man-days
        if i in scope_creep_indices:
            multiplier = rng.uniform(1.30, 1.75)
        elif service_line == "ERP Implementation":
            # Moderate systemic overrun across ERP Implementation so overall service-line rate > 25%
            multiplier = rng.uniform(1.12, 1.28)
        elif str(meta["canonical_client"]) in HIGH_SCOPE_CREEP_CLIENTS:
            multiplier = rng.uniform(1.18, 1.38)
        else:
            multiplier = rng.uniform(0.92, 1.15)
        actual_md = max(1, int(round(est_md * multiplier)))

        po_num = make_po_number()

        if defect == "PREMATURE_BILLING":
            # SOP violation: billed_amount_idr > 0 while bast_status == 'Pending'
            erp_rows.append(
                {
                    "invoice_id": next_inv_id(),
                    "deal_id": deal_id,
                    "po_number": po_num,
                    "bast_status": "Pending",
                    "bast_date": "",
                    "actual_man_days": actual_md,
                    "billed_amount_idr": deal_val,
                    "payment_status": rng.choice(["Unpaid", "Overdue"]),
                    "paid_date": "",
                }
            )
            continue

        if defect == "NEGATIVE_AMOUNT":
            bast_dt = min(today - timedelta(days=5), closed_dt + timedelta(days=rng.randint(15, 45)))
            erp_rows.append(
                {
                    "invoice_id": next_inv_id(),
                    "deal_id": deal_id,
                    "po_number": po_num,
                    "bast_status": "Signed",
                    "bast_date": format_mixed_date(bast_dt, rng),
                    "actual_man_days": actual_md,
                    "billed_amount_idr": -abs(rng.randint(15, 150) * 1_000_000),
                    "payment_status": "Unpaid",
                    "paid_date": "",
                }
            )
            continue

        if defect == "NULL_AMOUNT":
            bast_dt = min(today - timedelta(days=5), closed_dt + timedelta(days=rng.randint(15, 45)))
            erp_rows.append(
                {
                    "invoice_id": next_inv_id(),
                    "deal_id": deal_id,
                    "po_number": po_num,
                    "bast_status": "Signed",
                    "bast_date": format_mixed_date(bast_dt, rng),
                    "actual_man_days": actual_md,
                    "billed_amount_idr": "",
                    "payment_status": "Unpaid",
                    "paid_date": "",
                }
            )
            continue

        if defect == "UNPARSEABLE_DATE":
            bad_date_str = rng.choice(["2025-13-45", "32/02/2025", "TBD", "99/99/2025", "INVALID_DT"])
            corrupt_paid = rng.random() < 0.4
            bast_dt = min(today - timedelta(days=10), closed_dt + timedelta(days=rng.randint(15, 40)))
            erp_rows.append(
                {
                    "invoice_id": next_inv_id(),
                    "deal_id": deal_id,
                    "po_number": po_num,
                    "bast_status": "Signed",
                    "bast_date": format_mixed_date(bast_dt, rng) if corrupt_paid else bad_date_str,
                    "actual_man_days": actual_md,
                    "billed_amount_idr": deal_val,
                    "payment_status": "Paid" if corrupt_paid else "Unpaid",
                    "paid_date": bad_date_str if corrupt_paid else "",
                }
            )
            continue

        # Clean billing record(s)
        if i in milestone_indices:
            # Split into 2 milestone invoices (60% / 40%)
            md_1 = max(1, int(round(actual_md * 0.6)))
            md_2 = max(1, actual_md - md_1)
            amt_1 = int(round((deal_val * 0.6) / 1_000_000) * 1_000_000)
            amt_2 = deal_val - amt_1

            for m_idx, (m_md, m_amt) in enumerate([(md_1, amt_1), (md_2, amt_2)], start=1):
                bast_dt = min(
                    today - timedelta(days=12),
                    closed_dt + timedelta(days=rng.randint(15, 35) + (m_idx - 1) * 25),
                )
                pay_status = "Paid" if m_idx == 1 or rng.random() < 0.72 else rng.choice(["Unpaid", "Overdue"])
                if pay_status == "Paid":
                    cash_lag = rng.randint(cfg["cash_days"][0], cfg["cash_days"][1])
                    paid_dt = min(today - timedelta(days=1), bast_dt + timedelta(days=cash_lag))
                    paid_str = format_mixed_date(paid_dt, rng)
                else:
                    paid_str = ""

                row = {
                    "invoice_id": next_inv_id(),
                    "deal_id": deal_id,
                    "po_number": po_num,
                    "bast_status": "Signed",
                    "bast_date": format_mixed_date(bast_dt, rng),
                    "actual_man_days": m_md,
                    "billed_amount_idr": m_amt,
                    "payment_status": pay_status,
                    "paid_date": paid_str,
                }
                erp_rows.append(row)
                clean_rows_for_duplication.append(row)
        else:
            status_roll = rng.random()
            if status_roll < 0.84:
                bast_status = "Signed"
                bast_dt = min(today - timedelta(days=10), closed_dt + timedelta(days=rng.randint(15, 50)))
                bast_str = format_mixed_date(bast_dt, rng)
                billed_amt = deal_val
                pay_roll = rng.random()
                if pay_roll < 0.72:
                    payment_status = "Paid"
                    cash_lag = rng.randint(cfg["cash_days"][0], cfg["cash_days"][1])
                    paid_dt = min(today - timedelta(days=1), bast_dt + timedelta(days=cash_lag))
                    paid_str = format_mixed_date(paid_dt, rng)
                elif pay_roll < 0.88:
                    payment_status = "Unpaid"
                    paid_str = ""
                else:
                    payment_status = "Overdue"
                    paid_str = ""
            elif status_roll < 0.94:
                bast_status = "Revised"
                bast_dt = min(today - timedelta(days=5), closed_dt + timedelta(days=rng.randint(20, 60)))
                bast_str = format_mixed_date(bast_dt, rng)
                billed_amt = deal_val
                payment_status = "Unpaid"
                paid_str = ""
            else:
                # Valid Pending BAST with 0 billed amount (not premature)
                bast_status = "Pending"
                bast_str = ""
                billed_amt = 0
                payment_status = "Unpaid"
                paid_str = ""

            row = {
                "invoice_id": next_inv_id(),
                "deal_id": deal_id,
                "po_number": po_num,
                "bast_status": bast_status,
                "bast_date": bast_str,
                "actual_man_days": actual_md,
                "billed_amount_idr": billed_amt,
                "payment_status": payment_status,
                "paid_date": paid_str,
            }
            erp_rows.append(row)
            clean_rows_for_duplication.append(row)

    # Inject 20 duplicate invoice_id records
    duplicates = rng.sample(clean_rows_for_duplication, k=20)
    for dup in duplicates:
        erp_rows.append(dict(dup))

    assert len(erp_rows) == ERP_ROW_COUNT, f"Expected {ERP_ROW_COUNT} ERP rows, got {len(erp_rows)}"
    rng.shuffle(erp_rows)

    crm_path = output_dir / "crm_deals.csv"
    erp_path = output_dir / "erp_billing_bast.csv"

    crm_fields = [
        "deal_id",
        "client_name",
        "service_line",
        "estimated_man_days",
        "deal_value_idr",
        "deal_stage",
        "closed_date",
        "bde_owner",
    ]
    with crm_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=crm_fields)
        writer.writeheader()
        writer.writerows(crm_rows)

    erp_fields = [
        "invoice_id",
        "deal_id",
        "po_number",
        "bast_status",
        "bast_date",
        "actual_man_days",
        "billed_amount_idr",
        "payment_status",
        "paid_date",
    ]
    with erp_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=erp_fields)
        writer.writeheader()
        writer.writerows(erp_rows)

    return crm_path, erp_path


def generate_rate_cards(output_dir: Path) -> Path:
    """Write standardized COGS daily delivery cost rates and target margins per service line."""
    output_dir.mkdir(parents=True, exist_ok=True)
    rate_card_path = output_dir / "service_rate_cards.csv"
    fields = [
        "rate_card_id",
        "service_line",
        "daily_cost_rate_idr",
        "target_gross_margin_pct",
        "min_acceptable_margin_pct",
        "effective_date",
        "currency",
    ]
    with rate_card_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(SERVICE_RATE_CARDS)
    return rate_card_path


def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    raw_dir = project_root / "data" / "raw"
    crm_path, erp_path = generate_datasets(raw_dir)
    rate_card_path = generate_rate_cards(raw_dir)
    print(f"[OK] Generated CRM deals dataset: {crm_path} ({CRM_ROW_COUNT} rows)")
    print(f"[OK] Generated ERP billing/BAST dataset: {erp_path} ({ERP_ROW_COUNT} rows)")
    print(f"[OK] Generated Service Rate Cards dataset: {rate_card_path} ({len(SERVICE_RATE_CARDS)} rows)")


if __name__ == "__main__":
    main()
