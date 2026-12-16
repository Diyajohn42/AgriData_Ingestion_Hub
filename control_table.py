"""Control tables: every run, every error, every watermark is recorded here.

Tables
  pipeline_runs      one row per pipeline run (any source)
  pipeline_errors    one row per error (dashboard 'errors and failures')
  file_manifest      CSV file manifest (used by manifest.py)
  source_watermarks  per-source timestamp watermark (Member 2 uses this for the API)
"""
from config import utc_now

DDL = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    source          TEXT NOT NULL,            -- CSV / API / DATABASE
    load_type       TEXT NOT NULL,            -- FULL / INCREMENTAL
    status          TEXT NOT NULL,            -- RUNNING / SUCCESS / PARTIAL / FAILED / ABANDONED
    started_at      TEXT NOT NULL,
    finished_at     TEXT,
    files_seen      INTEGER DEFAULT 0,
    files_processed INTEGER DEFAULT 0,
    files_skipped   INTEGER DEFAULT 0,
    files_failed    INTEGER DEFAULT 0,
    rows_read       INTEGER DEFAULT 0,
    rows_inserted   INTEGER DEFAULT 0,        -- source-level (staging) changes
    rows_updated    INTEGER DEFAULT 0,
    rows_deleted    INTEGER DEFAULT 0,
    rows_unchanged  INTEGER DEFAULT 0,
    rows_rejected   INTEGER DEFAULT 0,        -- physically impossible / unparseable
    rows_duplicates INTEGER DEFAULT 0,        -- duplicate dates inside a file
    wh_inserted     INTEGER DEFAULT 0,        -- warehouse-level changes
    wh_updated      INTEGER DEFAULT 0,
    wh_deleted      INTEGER DEFAULT 0,
    error_message   TEXT
);
CREATE TABLE IF NOT EXISTS pipeline_errors (
    error_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id     INTEGER,
    source     TEXT,
    file_name  TEXT,
    error_type TEXT,
    message    TEXT,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS file_manifest (
    source       TEXT NOT NULL,
    file_name    TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    size_bytes   INTEGER,
    row_count    INTEGER,
    status       TEXT NOT NULL,               -- PROCESSED / SUPERSEDED / FAILED
    first_seen_at TEXT NOT NULL,
    processed_at TEXT,
    run_id       INTEGER,
    error_message TEXT,
    PRIMARY KEY (source, file_name, sha256)
);
CREATE TABLE IF NOT EXISTS source_watermarks (
    source     TEXT PRIMARY KEY,
    watermark  TEXT,
    updated_at TEXT NOT NULL
);
"""

COUNTER_COLUMNS = [
    "files_seen", "files_processed", "files_skipped", "files_failed",
    "rows_read", "rows_inserted", "rows_updated", "rows_deleted", "rows_unchanged",
    "rows_rejected", "rows_duplicates", "wh_inserted", "wh_updated", "wh_deleted",
]


def init_control_tables(conn):
    conn.executescript(DDL)


def start_run(conn, source, load_type, now=None):
    """Insert a RUNNING row (committed immediately so a crash leaves evidence)."""
    cur = conn.execute(
        "INSERT INTO pipeline_runs (source, load_type, status, started_at) VALUES (?,?,?,?)",
        (source, load_type, "RUNNING", now or utc_now()),
    )
    return cur.lastrowid


def finish_run(conn, run_id, status, counters=None, error=None, now=None):
    counters = counters or {}
    sets, vals = ["status=?", "finished_at=?", "error_message=?"], [status, now or utc_now(), error]
    for col in COUNTER_COLUMNS:
        if col in counters:
            sets.append(f"{col}=?")
            vals.append(int(counters[col]))
    vals.append(run_id)
    conn.execute(f"UPDATE pipeline_runs SET {', '.join(sets)} WHERE run_id=?", vals)


def recover_abandoned_runs(conn, source, now=None):
    """Crash recovery step 1: any run still RUNNING from an earlier process died mid-way.

    Their data transactions were rolled back by SQLite, so we only have to mark
    the bookkeeping row. Returns the list of recovered run ids.
    """
    ids = [r["run_id"] for r in conn.execute(
        "SELECT run_id FROM pipeline_runs WHERE source=? AND status='RUNNING'", (source,))]
    for rid in ids:
        conn.execute(
            "UPDATE pipeline_runs SET status='ABANDONED', finished_at=?, "
            "error_message='Run never finished (crash/kill). Uncommitted work rolled back; recovered by next run.' "
            "WHERE run_id=?", (now or utc_now(), rid))
        log_error(conn, rid, source, None, "CRASH_RECOVERED",
                  "Run found in RUNNING state at startup; marked ABANDONED.", now)
    return ids


def log_error(conn, run_id, source, file_name, error_type, message, now=None):
    conn.execute(
        "INSERT INTO pipeline_errors (run_id, source, file_name, error_type, message, created_at) "
        "VALUES (?,?,?,?,?,?)", (run_id, source, file_name, error_type, str(message)[:2000], now or utc_now()))


def get_watermark(conn, source):
    row = conn.execute("SELECT watermark FROM source_watermarks WHERE source=?", (source,)).fetchone()
    return row["watermark"] if row else None


def set_watermark(conn, source, watermark, now=None):
    conn.execute(
        "INSERT INTO source_watermarks (source, watermark, updated_at) VALUES (?,?,?) "
        "ON CONFLICT(source) DO UPDATE SET watermark=excluded.watermark, updated_at=excluded.updated_at",
        (source, watermark, now or utc_now()))
