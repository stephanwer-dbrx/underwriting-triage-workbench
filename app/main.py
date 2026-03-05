"""Underwriting Triage Workbench - FastAPI Backend.

Databricks App that serves the triage UI and provides REST APIs
for underwriters to review, triage, and act on submissions.
Uses Databricks SQL Statement Execution API for data access.
"""

import json
import logging
import os
import time
from typing import Optional

from databricks.sdk import WorkspaceClient
from fastapi import FastAPI, HTTPException, Query
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Underwriting Triage Workbench", version="1.0.0")

# --- Configuration ---

WAREHOUSE_ID = os.environ.get("WAREHOUSE_ID", "e54031ab192a5d03")
CATALOG = os.environ.get("CATALOG", "underwriting_triage_catalog")
SCHEMA = os.environ.get("SCHEMA", "underwriting")

# Fully qualified table names
TBL_PROFILES = f"{CATALOG}.{SCHEMA}.gold_submission_profiles"
TBL_STATUS = f"{CATALOG}.{SCHEMA}.triage_queue_status"
TBL_NOTES = f"{CATALOG}.{SCHEMA}.underwriter_notes"

# SDK client (auto-authenticates as SP inside Databricks App)
_ws = None


def get_ws() -> WorkspaceClient:
    global _ws
    if _ws is None:
        _ws = WorkspaceClient()
    return _ws


def execute_sql(statement: str, params: dict = None, timeout_seconds: int = 30):
    """Execute SQL via Statement Execution API and return results."""
    ws = get_ws()
    payload = {
        "warehouse_id": WAREHOUSE_ID,
        "statement": statement,
        "wait_timeout": f"{timeout_seconds}s",
    }
    if params:
        payload["parameters"] = [{"name": k, "value": str(v)} for k, v in params.items()]

    try:
        resp = ws.api_client.do("POST", "/api/2.0/sql/statements", body=payload)
    except Exception as e:
        logger.error(f"SQL execution error: {e}")
        raise HTTPException(status_code=503, detail="Database temporarily unavailable")

    state = resp.get("status", {}).get("state", "FAILED")
    if state != "SUCCEEDED":
        error_msg = resp.get("status", {}).get("error", {}).get("message", "Unknown SQL error")
        logger.error(f"SQL failed: {error_msg}")
        raise HTTPException(status_code=500, detail=f"Query failed: {error_msg}")

    manifest = resp.get("manifest", {})
    columns = [c["name"] for c in manifest.get("schema", {}).get("columns", [])]
    rows = resp.get("result", {}).get("data_array", [])
    return [dict(zip(columns, row)) for row in rows]


# --- Pydantic Models ---

class TriageAction(BaseModel):
    submission_id: str
    action: str  # FAST_TRACK, REFER, DECLINE
    note_text: Optional[str] = None
    underwriter_id: str = "demo-underwriter@carrier.com"


class NoteCreate(BaseModel):
    submission_id: str
    note_text: str
    underwriter_id: str = "demo-underwriter@carrier.com"


# --- API Endpoints ---

@app.get("/api/queue")
def get_queue(
    status: Optional[str] = Query(None),
    risk_tier: Optional[str] = Query(None),
    sort_by: str = Query("risk_score"),
    sort_order: str = Query("desc"),
    limit: int = Query(50),
    offset: int = Query(0)
):
    """Get the triage queue with optional filters."""
    conditions = []
    if status:
        conditions.append(f"s.status = '{status}'")
    if risk_tier:
        conditions.append(f"p.risk_tier = '{risk_tier}'")

    where = "WHERE " + " AND ".join(conditions) if conditions else ""

    allowed_sorts = {"risk_score": "p.property_risk_score", "submission_date": "p.submission_date",
                     "tiv": "p.tiv", "applicant_name": "p.applicant_name", "updated_at": "s.updated_at"}
    sort_col = allowed_sorts.get(sort_by, "p.property_risk_score")
    order = "DESC" if sort_order.lower() == "desc" else "ASC"

    count_rows = execute_sql(f"""
        SELECT COUNT(*) as total
        FROM {TBL_PROFILES} p
        JOIN {TBL_STATUS} s ON p.submission_id = s.submission_id
        {where}
    """)
    total = int(count_rows[0]["total"]) if count_rows else 0

    rows = execute_sql(f"""
        SELECT p.submission_id, p.applicant_name, p.broker_name, p.city, p.state, p.zip_code,
               p.coverage_type, p.tiv, p.deductible,
               ROUND(p.property_risk_score, 3) as risk_score, p.risk_tier,
               p.ai_recommendation, p.risk_logic_summary,
               s.status, s.underwriter_id,
               p.submission_date, p.processed_at, s.updated_at
        FROM {TBL_PROFILES} p
        JOIN {TBL_STATUS} s ON p.submission_id = s.submission_id
        {where}
        ORDER BY {sort_col} {order}
        LIMIT {limit} OFFSET {offset}
    """)

    return {"submissions": rows, "total": total}


@app.get("/api/queue/stats")
def get_queue_stats():
    """Get queue summary statistics."""
    rows = execute_sql(f"""
        SELECT
            COUNT(*) as total,
            SUM(CASE WHEN s.status = 'PENDING' THEN 1 ELSE 0 END) as pending,
            SUM(CASE WHEN s.status = 'FAST_TRACKED' THEN 1 ELSE 0 END) as fast_tracked,
            SUM(CASE WHEN s.status = 'REFERRED' THEN 1 ELSE 0 END) as referred,
            SUM(CASE WHEN s.status = 'DECLINED' THEN 1 ELSE 0 END) as declined,
            SUM(CASE WHEN s.status = 'IN_REVIEW' THEN 1 ELSE 0 END) as in_review,
            SUM(CASE WHEN p.risk_tier = 'High' THEN 1 ELSE 0 END) as high_risk,
            SUM(CASE WHEN p.risk_tier = 'Medium' THEN 1 ELSE 0 END) as medium_risk,
            SUM(CASE WHEN p.risk_tier = 'Low' THEN 1 ELSE 0 END) as low_risk,
            ROUND(AVG(p.property_risk_score), 3) as avg_risk_score,
            SUM(p.tiv) as total_tiv
        FROM {TBL_PROFILES} p
        JOIN {TBL_STATUS} s ON p.submission_id = s.submission_id
    """)
    stats = rows[0] if rows else {}

    pending_rows = execute_sql(f"""
        SELECT p.ai_recommendation, COUNT(*) as count
        FROM {TBL_PROFILES} p
        JOIN {TBL_STATUS} s ON p.submission_id = s.submission_id
        WHERE s.status = 'PENDING'
        GROUP BY p.ai_recommendation
    """)
    stats['pending_by_recommendation'] = {r['ai_recommendation']: r['count'] for r in pending_rows}

    return stats


@app.get("/api/submission/{submission_id}")
def get_submission(submission_id: str):
    """Get full submission details with risk scores and notes."""
    rows = execute_sql(f"""
        SELECT p.*, s.status, s.underwriter_id, s.updated_at as status_updated_at
        FROM {TBL_PROFILES} p
        JOIN {TBL_STATUS} s ON p.submission_id = s.submission_id
        WHERE p.submission_id = '{submission_id}'
    """)
    if not rows:
        raise HTTPException(status_code=404, detail=f"Submission {submission_id} not found")

    submission = rows[0]

    # Build risk scores from profile columns
    risk_scores = {
        "overall_score": submission.get("property_risk_score"),
        "loss_history_score": submission.get("property_risk_score"),
        "geographic_risk_score": submission.get("geo_risk_score"),
        "building_age_score": str(round(int(submission.get("building_age", 0) or 0) / 80.0, 3)),
        "safety_score": str(round(1.0 - min(int(submission.get("safety_item_count", 0) or 0) / 5.0, 1.0), 3)),
        "inspection_score": "0.0",
        "claim_count": submission.get("claim_count"),
        "total_incurred": submission.get("total_incurred"),
        "severe_claim_count": submission.get("severe_claim_count"),
        "max_single_claim": submission.get("max_single_claim"),
    }

    notes = execute_sql(f"""
        SELECT * FROM {TBL_NOTES}
        WHERE submission_id = '{submission_id}'
        ORDER BY created_at DESC
    """)

    return {
        "submission": submission,
        "risk_scores": risk_scores,
        "notes": notes
    }


@app.post("/api/triage")
def triage_submission(action: TriageAction):
    """Process a triage action (Fast-Track, Refer, Decline)."""
    action_map = {
        "FAST_TRACK": "FAST_TRACKED",
        "REFER": "REFERRED",
        "DECLINE": "DECLINED"
    }

    new_status = action_map.get(action.action)
    if not new_status:
        raise HTTPException(status_code=400, detail=f"Invalid action: {action.action}")

    # Get current status
    rows = execute_sql(f"""
        SELECT status FROM {TBL_STATUS}
        WHERE submission_id = '{action.submission_id}'
    """)
    if not rows:
        raise HTTPException(status_code=404, detail="Submission not found")

    previous_status = rows[0]['status']

    # Update status
    execute_sql(f"""
        UPDATE {TBL_STATUS}
        SET status = '{new_status}',
            underwriter_id = '{action.underwriter_id}',
            updated_at = current_timestamp()
        WHERE submission_id = '{action.submission_id}'
    """)

    # Add note
    note_text = action.note_text or f"Submission {action.action.lower().replace('_', '-')}ed by underwriter."
    execute_sql(f"""
        INSERT INTO {TBL_NOTES}
            (submission_id, underwriter_id, note_text, action, previous_status, new_status, created_at)
        VALUES ('{action.submission_id}', '{action.underwriter_id}', '{note_text}',
                '{action.action}', '{previous_status}', '{new_status}', current_timestamp())
    """)

    return {
        "status": "success",
        "submission_id": action.submission_id,
        "previous_status": previous_status,
        "new_status": new_status,
    }


@app.post("/api/note")
def add_note(note: NoteCreate):
    """Add a comment note without changing status."""
    execute_sql(f"""
        INSERT INTO {TBL_NOTES}
            (submission_id, underwriter_id, note_text, action, created_at)
        VALUES ('{note.submission_id}', '{note.underwriter_id}', '{note.note_text}',
                'COMMENT', current_timestamp())
    """)
    return {"status": "success"}


@app.get("/api/notes/{submission_id}")
def get_notes(submission_id: str):
    """Get all notes for a submission."""
    rows = execute_sql(f"""
        SELECT * FROM {TBL_NOTES}
        WHERE submission_id = '{submission_id}'
        ORDER BY created_at DESC
    """)
    return {"notes": rows}


@app.get("/api/health")
def health_check():
    """Health check endpoint."""
    try:
        ws = get_ws()
        identity = ws.current_user.me().user_name
    except Exception as e:
        return {"status": "degraded", "phase": "sdk_init", "error": str(e)}

    try:
        rows = execute_sql("SELECT 1 as ok")
        return {"status": "healthy", "database": "connected", "identity": identity, "warehouse": WAREHOUSE_ID}
    except Exception as e:
        return {"status": "degraded", "phase": "sql_exec", "identity": identity, "error": str(e)}


# --- Serve Frontend ---

app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
def serve_index():
    return FileResponse("static/index.html")
