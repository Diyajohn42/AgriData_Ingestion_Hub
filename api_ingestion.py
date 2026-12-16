
"""Incremental weather ingestion from the Open-Meteo Historical API."""

from datetime import date, datetime, timedelta
from collections import Counter

import requests

from config import get_connection, utc_now
from control_table import (
    COUNTER_COLUMNS,
    finish_run,
    get_watermark,
    init_control_tables,
    log_error,
    recover_abandoned_runs,
    set_watermark,
    start_run,
)
from conflict_resolution import (
    build_row,
    init_weather_tables,
    resolve_dates,
    stage_rows,
)
from json_landing import save_raw_json


SOURCE = "API"
API_URL = "https://archive-api.open-meteo.com/v1/archive"

LATITUDE = 28.6139
LONGITUDE = 77.2090

DAILY_FIELDS = [
    "temperature_2m_mean",
    "relative_humidity_2m_mean",
    "wind_speed_10m_mean",
    "pressure_msl_mean",
]

CHUNK_DAYS = 31
DEFAULT_START_DATE = "2013-01-01"


def fetch_weather(start_date: str, end_date: str) -> dict:
    """Fetch one date range from Open-Meteo."""
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": start_date,
        "end_date": end_date,
        "daily": ",".join(DAILY_FIELDS),
        "timezone": "UTC",
    }

    response = requests.get(API_URL, params=params, timeout=60)
    response.raise_for_status()

    data = response.json()

    if "daily" not in data:
        raise ValueError("API response does not contain daily weather data")

    return data


def generate_chunks(start_date: str, end_date: str):
    """Split a date range into manageable API requests."""
    current = date.fromisoformat(start_date)
    final = date.fromisoformat(end_date)

    while current <= final:
        chunk_end = min(
            current + timedelta(days=CHUNK_DAYS - 1),
            final,
        )

        yield current.isoformat(), chunk_end.isoformat()
        current = chunk_end + timedelta(days=1)


def convert_response(data: dict) -> list:
    """Convert an Open-Meteo response into shared staging rows."""
    daily = data["daily"]

    dates = daily.get("time", [])

    field_mapping = {
        "meantemp": "temperature_2m_mean",
        "humidity": "relative_humidity_2m_mean",
        "wind_speed": "wind_speed_10m_mean",
        "meanpressure": "pressure_msl_mean",
    }

    rows = []

    for index, event_date in enumerate(dates):
        values = {}

        for warehouse_col, api_col in field_mapping.items():
            api_values = daily.get(api_col, [])

            value = (
                api_values[index]
                if index < len(api_values)
                else None
            )

            values[warehouse_col] = value

        rows.append(build_row(event_date, values))

    return rows


def run(
    mode="incremental",
    start_date=DEFAULT_START_DATE,
    end_date=None,
    db_path=None,
):
    """
    Run the API ingestion pipeline.

    FULL:
        Re-fetches the requested date range.

    INCREMENTAL:
        Starts from the day after the saved API watermark.
        If no watermark exists, starts from start_date.
    """
    mode = mode.strip().lower()

    if mode not in ("full", "incremental"):
        raise ValueError("mode must be 'full' or 'incremental'")

    if end_date is None:
        end_date = (date.today() - timedelta(days=1)).isoformat()

    # Validate date inputs.
    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)

    if start > end:
        raise ValueError("start_date cannot be after end_date")

    conn = get_connection(db_path)
    counters = Counter({name: 0 for name in COUNTER_COLUMNS})

    run_id = None
    status = "FAILED"
    now = utc_now()

    try:
        init_control_tables(conn)
        init_weather_tables(conn)

        recover_abandoned_runs(conn, SOURCE, now)

        run_id = start_run(conn, SOURCE, mode.upper(), now)

        watermark = get_watermark(conn, SOURCE)

        effective_start = start

        if mode == "incremental" and watermark:
            watermark_date = date.fromisoformat(watermark[:10])
            effective_start = max(
                start,
                watermark_date + timedelta(days=1),
            )

        if effective_start > end:
            status = "SUCCESS"
        else:
            for chunk_start, chunk_end in generate_chunks(
                effective_start.isoformat(),
                end.isoformat(),
            ):
                counters["files_seen"] += 1

                try:
                    # Fetch and preserve the original response.
                    data = fetch_weather(chunk_start, chunk_end)

                    save_raw_json(data, run_id)

                    rows = convert_response(data)

                    counters["rows_read"] += len(rows)

                    # Every API page is an upsert, not a replacement.
                    conn.execute("BEGIN IMMEDIATE")

                    try:
                        staged = stage_rows(
                            conn,
                            rows,
                            SOURCE,
                            "api",
                            run_id,
                            utc_now(),
                            replace_file=False,
                        )

                        resolved = resolve_dates(
                            conn,
                            staged["affected"],
                            utc_now(),
                        )

                        conn.commit()

                    except Exception:
                        conn.rollback()
                        raise

                    counters["files_processed"] += 1
                    counters["rows_inserted"] += staged["inserted"]
                    counters["rows_updated"] += staged["updated"]
                    counters["rows_unchanged"] += staged["unchanged"]
                    counters["rows_rejected"] += staged["rejected"]

                    counters["wh_inserted"] += resolved["inserted"]
                    counters["wh_updated"] += resolved["updated"]
                    counters["wh_deleted"] += resolved["deleted"]

                    # Advance watermark only after successful staging.
                    set_watermark(conn, SOURCE, chunk_end, utc_now())

                except Exception as exc:
                    counters["files_failed"] += 1

                    log_error(
                        conn,
                        run_id,
                        SOURCE,
                        f"{chunk_start}_to_{chunk_end}",
                        type(exc).__name__,
                        str(exc),
                    )

                    status = "PARTIAL"

            if status != "PARTIAL":
                status = "SUCCESS"

        finish_run(
            conn,
            run_id,
            status,
            counters=counters,
            now=utc_now(),
        )

        return {
            "run_id": run_id,
            "source": SOURCE,
            "mode": mode.upper(),
            "status": status,
            "counters": dict(counters),
            "watermark": get_watermark(conn, SOURCE),
        }

    except Exception as exc:
        if run_id is not None:
            log_error(
                conn,
                run_id,
                SOURCE,
                None,
                type(exc).__name__,
                str(exc),
            )

            finish_run(
                conn,
                run_id,
                "FAILED",
                counters=counters,
                error=str(exc),
                now=utc_now(),
            )

        raise

    finally:
        conn.close()


if __name__ == "__main__":
    result = run(
        mode="incremental",
        start_date="2013-01-01",
        end_date="2016-12-31",
    )

    print("\nAPI INGESTION RESULT")
    print("--------------------")

    for key, value in result.items():
        print(f"{key}: {value}")
