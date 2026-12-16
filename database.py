"""
database.py  (Member 3)

Everything about the SQLite database `agridata.db`:
  * creating the tables (source table, warehouse table, control tables)
  * loading the Crop Recommendation CSV into the source table
  * small helpers to add / update / soft-delete source rows
  * save_to_warehouse()  <-- the shared function ALL source modules can call
  * control-table helpers (start_run, finish_run, watermarks)

Run `python database.py` to create the database and load the CSV.
"""

import json
import math
import os
import sys
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import URL

# ----------------------------------------------------------------------
# Settings (all paths are relative to this file, so it works on any PC)
# ----------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
DB_PATH = Path(os.environ.get("AGRIDATA_DB", BASE_DIR / "agridata.db"))
DEFAULT_CSV_PATH = BASE_DIR / "data" / "Crop_recommendation.csv"

# The original columns of the Crop Recommendation dataset
CROP_COLUMNS = ["N", "P", "K", "temperature", "humidity", "ph", "rainfall", "label"]

# Warehouse columns that carry data (everything except the common metadata)
WAREHOUSE_DATA_COLUMNS = ["event_date"] + CROP_COLUMNS + ["payload_json"]

SOURCE_TABLE = "soil_tests"
WAREHOUSE_TABLE = "warehouse_records"


# ----------------------------------------------------------------------
# Small helpers
# ----------------------------------------------------------------------
def now_str():
    """Current UTC time as text, e.g. '2026-12-15 10:30:00'."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def make_record_id(source, source_id):
    """Build a warehouse record_id such as 'database-12' or 'csv-row-5'.
    Always prefix with the source name so ids never clash between sources."""
    return f"{source}-{source_id}"


def _clean(value):
    """Turn NaN / numpy values into plain Python values (None for missing)."""
    if value is None:
        return None
    if hasattr(value, "item"):  # numpy scalar -> python
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def _same(a, b):
    """True if two values are equal (None-safe, small float tolerance)."""
    if a is None or b is None:
        return a is None and b is None
    try:
        return abs(float(a) - float(b)) < 1e-9
    except (TypeError, ValueError):
        return str(a) == str(b)


@contextmanager
def _connection(engine=None, conn=None):
    """Use the given connection, or open a new transaction on the engine."""
    if conn is not None:
        yield conn
    else:
        with (engine or get_engine()).begin() as new_conn:
            yield new_conn


# ----------------------------------------------------------------------
# Engine + table creation
# ----------------------------------------------------------------------
def get_engine(db_path=None):
    """Return a SQLAlchemy engine for the SQLite file (default: agridata.db)."""
    url = URL.create("sqlite", database=str(db_path or DB_PATH))
    return create_engine(url)


SCHEMA = [
    # ---- Source table: original dataset columns + metadata ----
    f"""
    CREATE TABLE IF NOT EXISTS {SOURCE_TABLE} (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        N           NUMERIC,
        P           NUMERIC,
        K           NUMERIC,
        temperature NUMERIC,
        humidity    NUMERIC,
        ph          NUMERIC,
        rainfall    NUMERIC,
        label       TEXT,
        created_at  TEXT NOT NULL,
        updated_at  TEXT NOT NULL,
        deleted_at  TEXT
    )
    """,
    f"CREATE INDEX IF NOT EXISTS idx_soil_updated ON {SOURCE_TABLE}(updated_at)",
    # Safety net: if someone edits a source row with plain SQL and forgets
    # updated_at, this trigger sets it so incremental load still sees the change.
    f"""
    CREATE TRIGGER IF NOT EXISTS trg_soil_updated_at
    AFTER UPDATE ON {SOURCE_TABLE}
    FOR EACH ROW WHEN NEW.updated_at = OLD.updated_at
    BEGIN
        UPDATE {SOURCE_TABLE}
        SET updated_at = strftime('%Y-%m-%d %H:%M:%S', 'now')
        WHERE id = NEW.id;
    END
    """,
    # ---- Warehouse table: shared by ALL three sources ----
    f"""
    CREATE TABLE IF NOT EXISTS {WAREHOUSE_TABLE} (
        record_id    TEXT PRIMARY KEY,
        source       TEXT NOT NULL,
        event_date   TEXT,
        N            NUMERIC,
        P            NUMERIC,
        K            NUMERIC,
        temperature  NUMERIC,
        humidity     NUMERIC,
        ph           NUMERIC,
        rainfall     NUMERIC,
        label        TEXT,
        payload_json TEXT,
        created_at   TEXT NOT NULL,
        updated_at   TEXT NOT NULL,
        deleted_at   TEXT
    )
    """,
    f"CREATE INDEX IF NOT EXISTS idx_wh_source ON {WAREHOUSE_TABLE}(source)",
    # ---- Control tables ----
    """
    CREATE TABLE IF NOT EXISTS pipeline_runs (
        run_id           INTEGER PRIMARY KEY AUTOINCREMENT,
        source_name      TEXT NOT NULL,
        run_type         TEXT NOT NULL,
        start_time       TEXT NOT NULL,
        end_time         TEXT,
        status           TEXT NOT NULL,
        records_read     INTEGER DEFAULT 0,
        records_inserted INTEGER DEFAULT 0,
        records_updated  INTEGER DEFAULT 0,
        records_deleted  INTEGER DEFAULT 0,
        error_message    TEXT,
        watermark        TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS watermarks (
        source_name             TEXT PRIMARY KEY,
        last_successful_watermark TEXT,
        updated_at              TEXT
    )
    """,
]


def init_db(engine=None):
    """Create all tables if they do not exist yet. Safe to call many times."""
    engine = engine or get_engine()
    with engine.begin() as conn:
        for statement in SCHEMA:
            conn.exec_driver_sql(statement)
    return engine


# ----------------------------------------------------------------------
# Source table helpers (the "relational database source")
# ----------------------------------------------------------------------
def load_csv_into_source(csv_path=None, engine=None):
    """
    Load the Crop Recommendation CSV into the soil_tests source table.
    - Original columns are kept as they are (the CSV file is never changed).
    - Only loads if the table is empty, so running it twice is safe.
    Returns the number of rows loaded.
    """
    csv_path = Path(csv_path or DEFAULT_CSV_PATH)
    engine = init_db(engine)

    if not csv_path.exists():
        raise FileNotFoundError(
            f"Dataset not found: {csv_path}\n"
            "Place the Crop Recommendation CSV at data/Crop_recommendation.csv "
            "(next to database.py) and run again."
        )

    df = pd.read_csv(csv_path)
    missing = [c for c in CROP_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"CSV is missing expected columns: {missing}")

    df = df[CROP_COLUMNS].astype(object)
    df = df.where(df.notna(), None)

    with engine.begin() as conn:
        existing = conn.execute(text(f"SELECT COUNT(*) FROM {SOURCE_TABLE}")).scalar()
        if existing > 0:
            return 0  # already loaded
        now = now_str()
        rows = [dict(r, created_at=now, updated_at=now) for r in df.to_dict("records")]
        conn.execute(
            text(
                f"INSERT INTO {SOURCE_TABLE} "
                f"({', '.join(CROP_COLUMNS)}, created_at, updated_at) VALUES "
                f"({', '.join(':' + c for c in CROP_COLUMNS)}, :created_at, :updated_at)"
            ),
            rows,
        )
    return len(rows)


def add_soil_record(engine, data):
    """Insert one new row into the source table. Returns the new id."""
    now = now_str()
    values = {c: _clean(data.get(c)) for c in CROP_COLUMNS}
    with engine.begin() as conn:
        result = conn.execute(
            text(
                f"INSERT INTO {SOURCE_TABLE} "
                f"({', '.join(CROP_COLUMNS)}, created_at, updated_at) VALUES "
                f"({', '.join(':' + c for c in CROP_COLUMNS)}, :now, :now)"
            ),
            dict(values, now=now),
        )
        return result.lastrowid


def update_soil_record(engine, record_id, changes):
    """Change some columns of a source row, e.g. {'ph': 6.5}. Sets updated_at."""
    bad = [c for c in changes if c not in CROP_COLUMNS]
    if bad:
        raise ValueError(f"Unknown columns: {bad}")
    set_part = ", ".join(f"{c} = :{c}" for c in changes)
    with engine.begin() as conn:
        result = conn.execute(
            text(f"UPDATE {SOURCE_TABLE} SET {set_part}, updated_at = :now WHERE id = :id"),
            dict(changes, now=now_str(), id=record_id),
        )
        return result.rowcount


def soft_delete_soil_record(engine, record_id):
    """Mark a source row as deleted (sets deleted_at). The row is NOT removed."""
    now = now_str()
    with engine.begin() as conn:
        result = conn.execute(
            text(
                f"UPDATE {SOURCE_TABLE} SET deleted_at = :now, updated_at = :now "
                "WHERE id = :id AND deleted_at IS NULL"
            ),
            {"now": now, "id": record_id},
        )
        return result.rowcount


# ----------------------------------------------------------------------
# SHARED INTERFACE: save normalized records into the warehouse
# ----------------------------------------------------------------------
def _normalize(record):
    """Turn one incoming record (dict) into a clean dict of warehouse columns."""
    if not record.get("record_id") or not record.get("source"):
        raise ValueError("Every record needs 'record_id' and 'source'.")

    lower_names = {c.lower(): c for c in WAREHOUSE_DATA_COLUMNS}
    clean = {c: None for c in WAREHOUSE_DATA_COLUMNS}
    extra = {}

    for key, value in record.items():
        if key in ("record_id", "source", "deleted_at"):
            continue
        if key == "payload":  # dict of any extra fields
            extra.update(value or {})
        elif key.lower() in lower_names:
            clean[lower_names[key.lower()]] = _clean(value)
        else:  # unknown field -> keep it in payload_json instead of losing it
            extra[key] = _clean(value)

    if extra and clean["payload_json"] is None:
        clean["payload_json"] = json.dumps(extra, sort_keys=True, default=str)

    clean["record_id"] = str(record["record_id"])
    clean["source"] = record["source"]
    clean["deleted_at"] = _clean(record.get("deleted_at"))
    return clean


def _insert_row(conn, rec, now):
    """Insert one new warehouse row."""
    cols = ["record_id", "source"] + WAREHOUSE_DATA_COLUMNS
    conn.execute(
        text(
            f"INSERT INTO {WAREHOUSE_TABLE} ({', '.join(cols)}, created_at, updated_at, deleted_at) "
            f"VALUES ({', '.join(':' + c for c in cols)}, :now, :now, :deleted_at)"
        ),
        dict(rec, now=now),
    )


def _update_row(conn, rec, now, deleted_at):
    """Update an existing warehouse row (and set/clear deleted_at)."""
    set_part = ", ".join(f"{c} = :{c}" for c in WAREHOUSE_DATA_COLUMNS)
    conn.execute(
        text(
            f"UPDATE {WAREHOUSE_TABLE} SET {set_part}, updated_at = :now, "
            "deleted_at = :deleted_at WHERE record_id = :record_id"
        ),
        dict(rec, now=now, deleted_at=deleted_at),
    )


def _get_existing(conn, record_ids):
    """Fetch existing warehouse rows for the given ids -> {record_id: row dict}."""
    found = {}
    query = text(f"SELECT * FROM {WAREHOUSE_TABLE} WHERE record_id IN :ids").bindparams(
        bindparam("ids", expanding=True)
    )
    for i in range(0, len(record_ids), 500):
        for row in conn.execute(query, {"ids": record_ids[i : i + 500]}).mappings():
            found[row["record_id"]] = dict(row)
    return found


def save_to_warehouse(records, engine=None, conn=None):
    """
    SHARED FUNCTION - any source module (database / CSV / API) can call this.

    records : list of dicts. Each dict needs:
                 record_id  (text, unique, e.g. 'csv-row-5')  -> use make_record_id()
                 source     (text, e.g. 'csv', 'api', 'database')
              and may have:
                 event_date, N, P, K, temperature, humidity, ph, rainfall, label
                 deleted_at  (set it to soft-delete the record)
                 payload     (dict of any extra fields -> stored as JSON)
              Unknown keys are also stored in payload_json.
    engine  : optional SQLAlchemy engine (default: agridata.db)
    conn    : optional open connection; pass it to take part in YOUR transaction.

    Behaviour (idempotent - same input twice changes nothing the second time):
      new record_id            -> inserted
      changed data             -> updated  (updated_at changes)
      deleted_at newly set     -> soft deleted (row is kept, deleted_at is filled)
      identical record         -> unchanged

    Returns {'inserted': n, 'updated': n, 'deleted': n, 'unchanged': n}
    """
    counts = {"inserted": 0, "updated": 0, "deleted": 0, "unchanged": 0}
    if not records:
        return counts

    # Normalize and remove duplicates inside the batch (last one wins)
    batch = {}
    for record in records:
        rec = _normalize(record)
        batch[rec["record_id"]] = rec

    now = now_str()
    with _connection(engine, conn) as c:
        existing = _get_existing(c, list(batch))
        for record_id, rec in batch.items():
            old = existing.get(record_id)
            new_deleted = rec["deleted_at"] is not None

            if old is None:
                _insert_row(c, rec, now)
                counts["inserted"] += 1
                continue

            old_deleted = old["deleted_at"] is not None
            data_changed = any(not _same(rec[col], old[col]) for col in WAREHOUSE_DATA_COLUMNS)

            if new_deleted and not old_deleted:
                _update_row(c, rec, now, rec["deleted_at"])
                counts["deleted"] += 1
            elif new_deleted and old_deleted:
                counts["unchanged"] += 1  # already deleted
            elif old_deleted:  # came back to life
                _update_row(c, rec, now, None)
                counts["updated"] += 1
            elif data_changed:
                _update_row(c, rec, now, None)
                counts["updated"] += 1
            else:
                counts["unchanged"] += 1
    return counts


def soft_delete_records(record_ids, engine=None, conn=None):
    """Soft delete warehouse rows by record_id (keeps the row). Returns how many."""
    record_ids = list(record_ids)
    now = now_str()
    total = 0
    query = text(
        f"UPDATE {WAREHOUSE_TABLE} SET deleted_at = :now, updated_at = :now "
        "WHERE record_id IN :ids AND deleted_at IS NULL"
    ).bindparams(bindparam("ids", expanding=True))
    with _connection(engine, conn) as c:
        for i in range(0, len(record_ids), 500):
            total += c.execute(query, {"now": now, "ids": record_ids[i : i + 500]}).rowcount
    return total


# ----------------------------------------------------------------------
# Control table helpers (any source module can also use these)
# ----------------------------------------------------------------------
def start_run(source_name, run_type, engine=None, conn=None):
    """Create a pipeline_runs row with status RUNNING. Returns run_id."""
    with _connection(engine, conn) as c:
        result = c.execute(
            text(
                "INSERT INTO pipeline_runs (source_name, run_type, start_time, status) "
                "VALUES (:s, :t, :now, 'RUNNING')"
            ),
            {"s": source_name, "t": run_type, "now": now_str()},
        )
        return result.lastrowid


def finish_run(run_id, status, counts=None, records_read=0, error=None,
               watermark=None, engine=None, conn=None):
    """Close a run: status is 'SUCCESS' or 'FAILED'."""
    counts = counts or {}
    with _connection(engine, conn) as c:
        c.execute(
            text(
                "UPDATE pipeline_runs SET end_time = :now, status = :status, "
                "records_read = :read, records_inserted = :ins, records_updated = :upd, "
                "records_deleted = :dele, error_message = :err, watermark = :wm "
                "WHERE run_id = :id"
            ),
            {
                "now": now_str(), "status": status, "read": records_read,
                "ins": counts.get("inserted", 0), "upd": counts.get("updated", 0),
                "dele": counts.get("deleted", 0), "err": error, "wm": watermark,
                "id": run_id,
            },
        )


def mark_stale_runs(source_name, engine=None, conn=None):
    """Runs still 'RUNNING' from a crashed earlier process are marked FAILED."""
    with _connection(engine, conn) as c:
        return c.execute(
            text(
                "UPDATE pipeline_runs SET status = 'FAILED', end_time = :now, "
                "error_message = 'Run was interrupted before it finished.' "
                "WHERE source_name = :s AND status = 'RUNNING'"
            ),
            {"now": now_str(), "s": source_name},
        ).rowcount


def get_watermark(source_name, engine=None, conn=None):
    """Last successful watermark for a source (None if never loaded)."""
    with _connection(engine, conn) as c:
        return c.execute(
            text("SELECT last_successful_watermark FROM watermarks WHERE source_name = :s"),
            {"s": source_name},
        ).scalar()


def set_watermark(source_name, value, engine=None, conn=None):
    """Save the watermark after a successful run."""
    with _connection(engine, conn) as c:
        c.execute(
            text(
                "INSERT INTO watermarks (source_name, last_successful_watermark, updated_at) "
                "VALUES (:s, :v, :now) "
                "ON CONFLICT(source_name) DO UPDATE SET "
                "last_successful_watermark = :v, updated_at = :now"
            ),
            {"s": source_name, "v": value, "now": now_str()},
        )


# ----------------------------------------------------------------------
if __name__ == "__main__":
    csv_arg = sys.argv[1] if len(sys.argv) > 1 else None
    eng = init_db()
    print(f"Database ready: {DB_PATH}")
    try:
        loaded = load_csv_into_source(csv_arg, eng)
        print(f"Loaded {loaded} rows into '{SOURCE_TABLE}'." if loaded
              else f"'{SOURCE_TABLE}' already has data - nothing loaded.")
    except FileNotFoundError as error:
        print(error)
