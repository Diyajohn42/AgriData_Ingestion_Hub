"""
db_ingestion.py  (Member 3)

Moves data from the source table (soil_tests) into the shared warehouse
(warehouse_records).

  run_full_load()         -> reads ALL source rows
  run_incremental_load()  -> reads only rows changed since the last successful
                             run (minus a lookback window)

Both are safe to run again and again (idempotent) and use ONE database
transaction per run: if anything fails, everything is rolled back, the run is
marked FAILED and the watermark does not move.

Command line:
    python db_ingestion.py full
    python db_ingestion.py incremental --lookback 10
"""

import argparse
from datetime import datetime, timedelta

from sqlalchemy import text

from database import (
    SOURCE_TABLE, WAREHOUSE_TABLE, finish_run, get_engine, get_watermark,
    init_db, make_record_id, mark_stale_runs, now_str, save_to_warehouse,
    set_watermark, soft_delete_records, start_run,
)

SOURCE_NAME = "database"
DEFAULT_LOOKBACK_MINUTES = 10  # re-check rows changed up to this long before the watermark
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"


def row_to_record(row):
    """Convert one source row into the common warehouse record format."""
    return {
        "record_id": make_record_id(SOURCE_NAME, row["id"]),
        "source": SOURCE_NAME,
        # The dataset has no date column, so event_date = the date the soil
        # test row was created in the source database (not invented).
        "event_date": str(row["created_at"])[:10],
        "N": row["N"],
        "P": row["P"],
        "K": row["K"],
        "temperature": row["temperature"],
        "humidity": row["humidity"],
        "ph": row["ph"],
        "rainfall": row["rainfall"],
        "label": row["label"],
        "deleted_at": row["deleted_at"],
    }


def read_source_rows(conn, since=None):
    """Read source rows. If `since` is given, only rows changed at/after it."""
    if since is None:
        query = text(f"SELECT * FROM {SOURCE_TABLE} ORDER BY id")
        params = {}
    else:
        query = text(
            f"SELECT * FROM {SOURCE_TABLE} "
            "WHERE updated_at >= :since OR deleted_at >= :since ORDER BY id"
        )
        params = {"since": since}
    return [dict(r) for r in conn.execute(query, params).mappings()]


def soft_delete_missing(conn):
    """Full load only: warehouse rows whose source row no longer exists at all
    are soft deleted (never physically removed). Returns how many."""
    source_ids = {
        make_record_id(SOURCE_NAME, r[0])
        for r in conn.execute(text(f"SELECT id FROM {SOURCE_TABLE}"))
    }
    live_ids = [
        r[0]
        for r in conn.execute(
            text(f"SELECT record_id FROM {WAREHOUSE_TABLE} "
                 "WHERE source = :s AND deleted_at IS NULL"),
            {"s": SOURCE_NAME},
        )
    ]
    missing = [rid for rid in live_ids if rid not in source_ids]
    return soft_delete_records(missing, conn=conn) if missing else 0


def _run(run_type, engine, lookback_minutes):
    """Shared logic for full and incremental loads."""
    engine = init_db(engine or get_engine())
    mark_stale_runs(SOURCE_NAME, engine=engine)          # clean up crashed runs
    run_id = start_run(SOURCE_NAME, run_type, engine=engine)  # committed right away
    start_time = now_str()

    try:
        with engine.begin() as conn:  # ONE transaction: all or nothing
            since = None
            if run_type == "incremental":
                watermark = get_watermark(SOURCE_NAME, conn=conn)
                if watermark:  # no watermark yet -> behaves like a full read
                    since_time = datetime.strptime(watermark, TIME_FORMAT)
                    since = (since_time - timedelta(minutes=lookback_minutes)).strftime(TIME_FORMAT)

            rows = read_source_rows(conn, since)
            records = [row_to_record(r) for r in rows]
            counts = save_to_warehouse(records, conn=conn)

            if run_type == "full":
                counts["deleted"] += soft_delete_missing(conn)

            set_watermark(SOURCE_NAME, start_time, conn=conn)
            finish_run(run_id, "SUCCESS", counts, records_read=len(rows),
                       watermark=start_time, conn=conn)
    except Exception as error:  # transaction was rolled back automatically
        with engine.begin() as conn:
            finish_run(run_id, "FAILED", error=str(error), conn=conn)
        return {"run_id": run_id, "status": "FAILED", "error": str(error),
                "records_read": 0, "inserted": 0, "updated": 0, "deleted": 0,
                "unchanged": 0}

    return {"run_id": run_id, "status": "SUCCESS", "error": None,
            "records_read": len(rows), **counts}


def run_full_load(engine=None):
    """Load ALL source rows into the warehouse."""
    return _run("full", engine, 0)


def run_incremental_load(engine=None, lookback_minutes=DEFAULT_LOOKBACK_MINUTES):
    """Load only new / changed / deleted source rows since the last good run."""
    return _run("incremental", engine, lookback_minutes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Database ingestion (Member 3)")
    parser.add_argument("mode", choices=["full", "incremental"])
    parser.add_argument("--lookback", type=int, default=DEFAULT_LOOKBACK_MINUTES,
                        help="lookback window in minutes (incremental only)")
    args = parser.parse_args()

    if args.mode == "full":
        print(run_full_load())
    else:
        print(run_incremental_load(lookback_minutes=args.lookback))
