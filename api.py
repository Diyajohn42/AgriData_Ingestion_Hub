
"""FastAPI endpoints for querying the weather warehouse."""

from datetime import date
from typing import Optional

from fastapi import FastAPI, HTTPException, Query

from config import get_connection


app = FastAPI(
    title="AgriData Ingestion Hub API",
    description="REST API for querying daily weather data.",
    version="1.0.0",
)


@app.get("/")
def home():
    return {
        "message": "AgriData Ingestion Hub API is running",
        "endpoints": [
            "/weather",
            "/weather/{event_date}",
            "/health",
            "/docs",
        ],
    }


@app.get("/health")
def health():
    """Check whether the shared warehouse is accessible."""
    try:
        conn = get_connection()
        conn.execute("SELECT 1")
        conn.close()

        return {"status": "healthy", "warehouse": "connected"}

    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Warehouse unavailable: {exc}",
        )


@app.get("/weather")
def get_weather(
    start_date: Optional[date] = Query(None),
    end_date: Optional[date] = Query(None),
    updated_since: Optional[str] = Query(None),
    source: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """
    Query weather records with optional date filtering,
    source filtering, updated-since filtering and pagination.
    """

    if start_date and end_date and start_date > end_date:
        raise HTTPException(
            status_code=400,
            detail="start_date cannot be after end_date",
        )

    if source and source.upper() not in ("CSV", "API"):
        raise HTTPException(
            status_code=400,
            detail="source must be CSV or API",
        )

    conditions = ["deleted_at IS NULL"]
    params = []

    if start_date:
        conditions.append("event_date >= ?")
        params.append(start_date.isoformat())

    if end_date:
        conditions.append("event_date <= ?")
        params.append(end_date.isoformat())

    if updated_since:
        try:
            # Validate the supplied ISO timestamp.
            from datetime import datetime
            datetime.fromisoformat(
                updated_since.replace("Z", "+00:00")
            )
        except ValueError:
            raise HTTPException(
                status_code=400,
                detail="updated_since must be a valid ISO timestamp",
            )

        conditions.append("updated_at > ?")
        params.append(updated_since)

    if source:
        conditions.append("source = ?")
        params.append(source.upper())

    where_clause = " AND ".join(conditions)

    conn = get_connection()

    try:
        total = conn.execute(
            f"SELECT COUNT(*) FROM weather_daily WHERE {where_clause}",
            params,
        ).fetchone()[0]

        rows = conn.execute(
            f"""
            SELECT
                record_id,
                source,
                event_date,
                meantemp,
                humidity,
                wind_speed,
                meanpressure,
                created_at,
                updated_at
            FROM weather_daily
            WHERE {where_clause}
            ORDER BY event_date
            LIMIT ? OFFSET ?
            """,
            (*params, limit, offset),
        ).fetchall()

        return {
            "total": total,
            "limit": limit,
            "offset": offset,
            "count": len(rows),
            "data": [dict(row) for row in rows],
        }

    finally:
        conn.close()


@app.get("/weather/{event_date}")
def get_weather_by_date(event_date: date):
    """Retrieve one weather record by date."""

    conn = get_connection()

    try:
        row = conn.execute(
            """
            SELECT *
            FROM weather_daily
            WHERE event_date = ?
              AND deleted_at IS NULL
            """,
            (event_date.isoformat(),),
        ).fetchone()

        if row is None:
            raise HTTPException(
                status_code=404,
                detail="Weather record not found",
            )

        return dict(row)

    finally:
        conn.close()
