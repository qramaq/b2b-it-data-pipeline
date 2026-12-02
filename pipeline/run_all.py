"""
End-to-End B2B IT Self-Auditing Data Pipeline Orchestrator.

Runs all five stages sequentially using the active Python interpreter (.venv)
and stops immediately if any stage exits with a non-zero status code:
  1. data_generator/generate_b2b_it_data.py
  2. pipeline/run_medallion.py
  3. ai_auditor/audit_agent.py
  4. ai_auditor/alert_dispatcher.py
  5. dashboard/build_static_snapshot.py
"""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path


STAGES = [
    ("Stage 1/5: Synthetic B2B IT Data Generation", "data_generator/generate_b2b_it_data.py"),
    ("Stage 2/5: Medallion ETL & SCD Type 2 Pipeline", "pipeline/run_medallion.py"),
    ("Stage 3/5: Self-Auditing Agent & SQL Verification Guardrail", "ai_auditor/audit_agent.py"),
    ("Stage 4/5: Verification Circuit Breaker & Alert Dispatcher", "ai_auditor/alert_dispatcher.py"),
    ("Stage 5/5: Static Control Tower Snapshot Export", "dashboard/build_static_snapshot.py"),
]


def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    total_start = time.perf_counter()

    print("=" * 72, flush=True)
    print("  Self-Auditing B2B IT Revenue & Operations Pipeline — Full Run", flush=True)
    print("=" * 72, flush=True)

    for stage_label, rel_script in STAGES:
        script_path = project_root / rel_script
        if not script_path.exists():
            print(f"[ERROR] Missing stage script: {script_path}", file=sys.stderr, flush=True)
            sys.exit(1)

        print(f"\n>>> {stage_label} ({rel_script})", flush=True)
        stage_start = time.perf_counter()
        proc = subprocess.run(
            [sys.executable, str(script_path)],
            cwd=str(project_root),
            check=False,
        )
        elapsed = time.perf_counter() - stage_start

        if proc.returncode != 0:
            print(
                f"\n[FAILED] {stage_label} exited with code {proc.returncode} "
                f"after {elapsed:.2f}s. Halting pipeline immediately.",
                file=sys.stderr,
                flush=True,
            )
            sys.exit(proc.returncode)

        print(f"[DONE] {stage_label} succeeded in {elapsed:.2f}s", flush=True)

    total_elapsed = time.perf_counter() - total_start
    print("\n" + "=" * 72, flush=True)
    print(f"  ALL {len(STAGES)} PIPELINE STAGES COMPLETED SUCCESSFULLY ({total_elapsed:.2f}s)", flush=True)
    print("=" * 72, flush=True)


if __name__ == "__main__":
    main()
