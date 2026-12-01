"""
Synthetic B2B IT Enterprise Data Generator.

Generates four realistic enterprise CSV datasets in data/raw/:
  - crm_deals.csv (500 rows)
  - erp_billing_bast.csv (450 rows — Day-1 initial batch)
  - erp_billing_bast_day2.csv (Day-2 incremental batch: BAST transitions,
    man-days increases, and 15 new invoices)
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
DAY2_NEW_INVOICES = 15

SERVICE_LINES = [
    "Custom App Dev",
    "ERP Implementation",
    "Cloud Migration",
    "Managed Services",
]

SERVICE_LINE_CONFIG = {
    "Custom App Dev": {
        "min_md": 60,
        "max_md": 260,
        "rate_idr": (6_500_000, 8_500_000),
        "cash_days": (20, 48),
        "bast_queue_days": (12, 19),
    },
    "ERP Implementation": {
        "min_md": 120,
        "max_md": 420,
        "rate_idr": (7_500_000, 9_500_000),
        "cash_days": (35, 68),
        "bast_queue_days": (16, 27),
    },
    "Cloud Migration": {
        "min_md": 45,
        "max_md": 180,
        "rate_idr": (6_000_000, 8_200_000),
        "cash_days": (18, 42),
        "bast_queue_days": (8, 13),
    },
    "Managed Services": {
        "min_md": 50,
        "max_md": 220,
        "rate_idr": (5_000_000, 7_000_000),
        "cash_days": (14, 34),
        "bast_queue_days": (5, 10),
    },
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

ERP_FIELDS = [
    "invoice_id",
    "deal_id",
    "po_number",
    "bast_status",
    "bast_date",
    "actual_man_days",
    "billed_amount_idr",
    "payment_status",
    "paid_date",
    "status_updated_at",
]


def mess_up_client_name(canonical: str, rng: random.Random) -> str:
    """Apply realistic casing and punctuation inconsistencies to client names."""
    roll = rng.random()
    if roll < 0.55:
        return canonical
    if roll < 0.70:
        return canonical.replace("PT ", "PT. ", 1).upper()
    if roll < 0.82:
        return canonical.replace("PT ", "pt. ", 1).lower()
    if roll < 0.92:
        return canonical.replace("PT ", "PT.  ", 1) + "."
    return canonical.replace("PT ", "Pt ", 1).upper()


def format_mixed_date(dt: date, rng: random.Random) -> str:
    """Format date using mixed YYYY-MM-DD (65%) and DD/MM/YYYY (35%) formats."""
    if rng.random() < 0.35:
        return dt.strftime("%d/%m/%Y")
    return dt.strftime("%Y-%m-%d")


def generate_datasets(output_dir: Path) -> tuple[Path, Path, Path, int]:
    rng = random.Random(SEED)
    Faker("id_ID")
    Faker.seed(SEED)

    today = date.today()
    day1_date = today - timedelta(days=1)
    output_dir.mkdir(parents=True, exist_ok=True)

    # Plan CRM deal composition (500 rows total)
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
    deal_lookup: dict[str, dict[str, object]] = {}
    billed_deals_meta: list[dict[str, object]] = []
    unbilled_closed_won_meta: list[dict[str, object]] = []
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

        meta = {
            "deal_id": deal_id,
            "canonical_client": canonical_client,
            "service_line": service_line,
            "estimated_man_days": estimated_md,
            "deal_value_idr": deal_value_idr,
            "closed_dt": closed_dt,
            "plan": plan,
        }
        deal_lookup[deal_id] = meta

        if plan == "BILLED_CLOSED_WON":
            billed_deals_meta.append(meta)
        elif plan in ("RECENT_CLOSED_WON", "ORPHAN_CLOSED_WON"):
            unbilled_closed_won_meta.append(meta)

    # Inject 2 unparseable closed_date rows on Proposal deals
    bad_crm_dates = ["2025-13-40", "TBD-DATE"]
    for pos, bad_dt in zip(proposal_indices[:2], bad_crm_dates):
        crm_rows[pos]["closed_date"] = bad_dt

    # Assign 34 defective ERP rows preferentially to BILLING_FRICTION_CLIENTS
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
    scope_creep_indices.update(rng.sample(erp_impl_clean, k=min(30, len(erp_impl_clean))))
    scope_creep_indices.update(rng.sample(high_risk_client_clean, k=min(12, len(high_risk_client_clean))))
    remaining_needed = max(0, 52 - len(scope_creep_indices))
    scope_creep_indices.update(rng.sample(other_clean, k=min(remaining_needed, len(other_clean))))

    milestone_candidates = [i for i in clean_indices if i not in scope_creep_indices]
    milestone_indices = set(rng.sample(milestone_candidates, k=25))

    erp_rows: list[dict[str, object]] = []
    clean_rows_for_duplication: list[dict[str, object]] = []
    clean_unique_rows: list[dict[str, object]] = []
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

        if i in scope_creep_indices:
            multiplier = rng.uniform(1.30, 1.75)
        elif service_line == "ERP Implementation":
            multiplier = rng.uniform(1.12, 1.28)
        elif str(meta["canonical_client"]) in HIGH_SCOPE_CREEP_CLIENTS:
            multiplier = rng.uniform(1.18, 1.38)
        else:
            multiplier = rng.uniform(0.92, 1.15)
        actual_md = max(1, int(round(est_md * multiplier)))

        po_num = make_po_number()

        if defect == "PREMATURE_BILLING":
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
                    "status_updated_at": day1_date.strftime("%Y-%m-%d"),
                }
            )
            continue

        if defect == "NEGATIVE_AMOUNT":
            bast_dt = min(day1_date - timedelta(days=4), closed_dt + timedelta(days=rng.randint(15, 45)))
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
                    "status_updated_at": bast_dt.strftime("%Y-%m-%d"),
                }
            )
            continue

        if defect == "NULL_AMOUNT":
            bast_dt = min(day1_date - timedelta(days=4), closed_dt + timedelta(days=rng.randint(15, 45)))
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
                    "status_updated_at": bast_dt.strftime("%Y-%m-%d"),
                }
            )
            continue

        if defect == "UNPARSEABLE_DATE":
            bad_date_str = rng.choice(["2025-13-45", "32/02/2025", "TBD", "99/99/2025", "INVALID_DT"])
            corrupt_paid = rng.random() < 0.4
            bast_dt = min(day1_date - timedelta(days=9), closed_dt + timedelta(days=rng.randint(15, 40)))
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
                    "status_updated_at": day1_date.strftime("%Y-%m-%d"),
                }
            )
            continue

        # Clean billing record(s)
        if i in milestone_indices:
            md_1 = max(1, int(round(actual_md * 0.6)))
            md_2 = max(1, actual_md - md_1)
            amt_1 = int(round((deal_val * 0.6) / 1_000_000) * 1_000_000)
            amt_2 = deal_val - amt_1

            for m_idx, (m_md, m_amt) in enumerate([(md_1, amt_1), (md_2, amt_2)], start=1):
                bast_dt = min(
                    day1_date - timedelta(days=11),
                    closed_dt + timedelta(days=rng.randint(15, 35) + (m_idx - 1) * 25),
                )
                pay_status = "Paid" if m_idx == 1 or rng.random() < 0.72 else rng.choice(["Unpaid", "Overdue"])
                if pay_status == "Paid":
                    cash_lag = rng.randint(cfg["cash_days"][0], cfg["cash_days"][1])
                    paid_dt = min(day1_date, bast_dt + timedelta(days=cash_lag))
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
                    "status_updated_at": bast_dt.strftime("%Y-%m-%d"),
                }
                erp_rows.append(row)
                clean_rows_for_duplication.append(row)
                clean_unique_rows.append(row)
        else:
            status_roll = rng.random()
            if status_roll < 0.80:
                bast_status = "Signed"
                bast_dt = min(day1_date - timedelta(days=9), closed_dt + timedelta(days=rng.randint(15, 50)))
                bast_str = format_mixed_date(bast_dt, rng)
                billed_amt = deal_val
                pay_roll = rng.random()
                if pay_roll < 0.72:
                    payment_status = "Paid"
                    cash_lag = rng.randint(cfg["cash_days"][0], cfg["cash_days"][1])
                    paid_dt = min(day1_date, bast_dt + timedelta(days=cash_lag))
                    paid_str = format_mixed_date(paid_dt, rng)
                elif pay_roll < 0.88:
                    payment_status = "Unpaid"
                    paid_str = ""
                else:
                    payment_status = "Overdue"
                    paid_str = ""
                updated_dt = bast_dt
            elif status_roll < 0.91:
                bast_status = "Revised"
                queue_lag = rng.randint(cfg["bast_queue_days"][0], cfg["bast_queue_days"][1])
                updated_dt = max(closed_dt + timedelta(days=5), today - timedelta(days=queue_lag))
                bast_str = format_mixed_date(updated_dt, rng)
                billed_amt = deal_val
                payment_status = "Unpaid"
                paid_str = ""
            else:
                # Valid Pending BAST with 0 billed amount (not premature)
                bast_status = "Pending"
                queue_lag = rng.randint(cfg["bast_queue_days"][0], cfg["bast_queue_days"][1])
                updated_dt = max(closed_dt + timedelta(days=5), today - timedelta(days=queue_lag))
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
                "status_updated_at": updated_dt.strftime("%Y-%m-%d"),
            }
            erp_rows.append(row)
            clean_rows_for_duplication.append(row)
            clean_unique_rows.append(row)

    # Inject 20 duplicate invoice_id records in Day-1
    duplicates = rng.sample(clean_rows_for_duplication, k=20)
    for dup in duplicates:
        erp_rows.append(dict(dup))

    assert len(erp_rows) == ERP_ROW_COUNT, f"Expected {ERP_ROW_COUNT} ERP rows, got {len(erp_rows)}"
    rng.shuffle(erp_rows)

    # ------------------------------------------------------------------
    # Generate Day-2 Incremental ERP Batch (erp_billing_bast_day2.csv)
    # Using a dedicated child RNG so Day-1 generation stays untouched
    # ------------------------------------------------------------------
    rng_day2 = random.Random(SEED + 202)
    day2_rows: list[dict[str, object]] = []
    updated_invoice_ids: set[str] = set()

    # 1. ~25% of Pending BAST invoices transition to 'Signed' or 'Revised'
    pending_clean = [r for r in clean_unique_rows if r["bast_status"] == "Pending"]
    n_pending_transition = max(4, int(round(len(pending_clean) * 0.25)))
    selected_pending = rng_day2.sample(pending_clean, k=min(n_pending_transition, len(pending_clean)))

    for idx_p, orig in enumerate(selected_pending):
        updated = dict(orig)
        deal_meta = deal_lookup[str(orig["deal_id"])]
        # ~75% of transitioning Pending move to Signed; ~25% move to Revised
        new_status = "Signed" if idx_p % 4 != 3 else "Revised"
        updated["bast_status"] = new_status
        updated["bast_date"] = format_mixed_date(today, rng_day2)
        updated["billed_amount_idr"] = int(deal_meta["deal_value_idr"])
        updated["payment_status"] = "Unpaid"
        updated["paid_date"] = ""
        updated["status_updated_at"] = today.strftime("%Y-%m-%d")
        day2_rows.append(updated)
        updated_invoice_ids.add(str(orig["invoice_id"]))

    # Also transition ~35% of Revised BAST invoices to 'Signed' across all service lines
    # so every service line has observed Pending/Revised -> Signed approval cycles
    revised_clean = [r for r in clean_unique_rows if r["bast_status"] == "Revised"]
    revised_by_sl: dict[str, list[dict[str, object]]] = {sl: [] for sl in SERVICE_LINES}
    for r in revised_clean:
        sl = str(deal_lookup[str(r["deal_id"])]["service_line"])
        revised_by_sl[sl].append(r)

    selected_revised: list[dict[str, object]] = []
    for sl in SERVICE_LINES:
        sl_pool = revised_by_sl[sl]
        if sl_pool:
            k_sl = max(2, int(round(len(sl_pool) * 0.35)))
            selected_revised.extend(rng_day2.sample(sl_pool, k=min(k_sl, len(sl_pool))))

    for orig in selected_revised:
        updated = dict(orig)
        updated["bast_status"] = "Signed"
        updated["bast_date"] = format_mixed_date(today, rng_day2)
        updated["status_updated_at"] = today.strftime("%Y-%m-%d")
        day2_rows.append(updated)
        updated_invoice_ids.add(str(orig["invoice_id"]))

    # 2. ~10% of active projects experience additional actual_man_days increases (+5% to +15%)
    active_candidates = [
        r for r in clean_unique_rows if str(r["invoice_id"]) not in updated_invoice_ids
    ]
    n_md_increases = max(1, int(round(len(clean_unique_rows) * 0.10)))
    selected_md_inc = rng_day2.sample(active_candidates, k=min(n_md_increases, len(active_candidates)))

    for orig in selected_md_inc:
        updated = dict(orig)
        old_md = int(orig["actual_man_days"])
        bump = max(3, int(round(old_md * rng_day2.uniform(0.05, 0.15))))
        updated["actual_man_days"] = old_md + bump
        updated["status_updated_at"] = today.strftime("%Y-%m-%d")
        day2_rows.append(updated)
        updated_invoice_ids.add(str(orig["invoice_id"]))

    # 3. Add 15 new invoices on Day-2 (from recent/orphan Closed Won deals + new milestones)
    recent_unbilled = [m for m in unbilled_closed_won_meta if m["plan"] == "RECENT_CLOSED_WON"]
    orphan_unbilled = [m for m in unbilled_closed_won_meta if m["plan"] == "ORPHAN_CLOSED_WON"]
    new_invoice_deals = (
        recent_unbilled[:5]
        + rng_day2.sample(orphan_unbilled, k=min(5, len(orphan_unbilled)))
        + rng_day2.sample(
            [billed_deals_meta[i] for i in clean_indices if i not in milestone_indices],
            k=5,
        )
    )
    assert len(new_invoice_deals) == DAY2_NEW_INVOICES

    for idx_new, meta in enumerate(new_invoice_deals):
        deal_id = str(meta["deal_id"])
        est_md = int(meta["estimated_man_days"])
        deal_val = int(meta["deal_value_idr"])
        is_milestone = idx_new >= 10
        new_md = max(10, int(round(est_md * (0.25 if is_milestone else rng_day2.uniform(0.95, 1.20)))))

        # Mix of newly Signed (8), Pending (4 with 0 billed), and Revised (3)
        if idx_new < 8:
            b_status = "Signed"
            b_date = format_mixed_date(today, rng_day2)
            b_amt = int(round((deal_val * (0.25 if is_milestone else 1.0)) / 1_000_000) * 1_000_000)
        elif idx_new < 12:
            b_status = "Pending"
            b_date = ""
            b_amt = 0
        else:
            b_status = "Revised"
            b_date = format_mixed_date(today, rng_day2)
            b_amt = int(round((deal_val * (0.25 if is_milestone else 1.0)) / 1_000_000) * 1_000_000)

        day2_rows.append(
            {
                "invoice_id": next_inv_id(),
                "deal_id": deal_id,
                "po_number": f"PO-{today.year}-{rng_day2.randint(10000, 99999)}",
                "bast_status": b_status,
                "bast_date": b_date,
                "actual_man_days": new_md,
                "billed_amount_idr": b_amt,
                "payment_status": "Unpaid",
                "paid_date": "",
                "status_updated_at": today.strftime("%Y-%m-%d"),
            }
        )

    rng_day2.shuffle(day2_rows)

    crm_path = output_dir / "crm_deals.csv"
    erp_path = output_dir / "erp_billing_bast.csv"
    erp_day2_path = output_dir / "erp_billing_bast_day2.csv"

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

    with erp_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=ERP_FIELDS)
        writer.writeheader()
        writer.writerows(erp_rows)

    with erp_day2_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=ERP_FIELDS)
        writer.writeheader()
        writer.writerows(day2_rows)

    return crm_path, erp_path, erp_day2_path, len(day2_rows)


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
    crm_path, erp_path, erp_day2_path, day2_count = generate_datasets(raw_dir)
    rate_card_path = generate_rate_cards(raw_dir)
    print(f"[OK] Generated CRM deals dataset: {crm_path} ({CRM_ROW_COUNT} rows)")
    print(f"[OK] Generated ERP Day-1 billing/BAST dataset: {erp_path} ({ERP_ROW_COUNT} rows)")
    print(f"[OK] Generated ERP Day-2 incremental batch: {erp_day2_path} ({day2_count} rows)")
    print(f"[OK] Generated Service Rate Cards dataset: {rate_card_path} ({len(SERVICE_RATE_CARDS)} rows)")


if __name__ == "__main__":
    main()
