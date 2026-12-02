"""
FastAPI REST API & Control Tower Web Server.

Serves:
  - GET /              -> dashboard/site/index.html
  - GET /data.json     -> live JSON queried directly from warehouse/b2b_it.duckdb
                          (matching the exact schema of dashboard/site/data.json)
  - GET /api/v1/health -> warehouse table row counts and latest VERIFICATION_STATUS badge

Run locally:
  uvicorn dashboard.api:app --reload --port 8000
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse

from dashboard.build_static_snapshot import (
    build_dashboard_snapshot,
    fetch_health_payload,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SITE_DIR = PROJECT_ROOT / "dashboard" / "site"
INDEX_HTML = SITE_DIR / "index.html"

app = FastAPI(
    title="B2B IT Revenue & Operations Control Tower API",
    description="Live FastAPI serving layer over the local DuckDB Medallion + SCD2 Lakehouse.",
    version="1.3.0",
)


@app.get("/", include_in_schema=False)
def serve_index() -> FileResponse:
    if not INDEX_HTML.exists():
        raise HTTPException(
            status_code=404,
            detail="dashboard/site/index.html not found.",
        )
    return FileResponse(INDEX_HTML, media_type="text/html")


@app.get("/data.json")
def get_live_dashboard_data() -> JSONResponse:
    """Serve live dashboard JSON directly from warehouse/b2b_it.duckdb."""
    try:
        payload = build_dashboard_snapshot(PROJECT_ROOT)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return JSONResponse(content=payload)


@app.get("/api/v1/health")
def get_warehouse_health() -> dict[str, Any]:
    """Return DuckDB warehouse table row counts and latest VERIFICATION_STATUS badge."""
    try:
        return fetch_health_payload(PROJECT_ROOT)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
