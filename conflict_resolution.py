"""Staging + conflict resolution for WEATHER data (CSV from Member 1, API from Member 2).

Two layers, which is what makes "incremental == fresh full load" provable:

  weather_source_rows  every row as each source/file delivered it (is_valid flag, soft delete).
                       PK = (source, source_file, event_date).  CSV rows use the file name as
                       source_file; API rows should use source_file='api'.
  weather_daily        the WAREHOUSE: exactly one row per event_date, chosen from the staging
                       rows by the assignment rule:
                         1. reject physically impossible values (is_valid = 0 -> never eligible)
                         2. prefer the CSV source over the API
                         3. (tie-break, deterministic) latest file name within a source
  A date with no eligible row is soft-deleted (deleted_at set), and revived if data returns.

API OWNER (Member 2): call build_row() -> stage_rows(..., replace_file=False) -> resolve_dates().
"""
from collections import Counter

from validation import WEATHER_COLS, validate_weather

SCHEMA = """
CREATE TABLE IF NOT EXISTS weather_source_rows (
    source            TEXT NOT NULL,
    source_file       TEXT NOT NULL,
    event_date        TEXT NOT NULL,
    meantemp          REAL,
    humidity          REAL,
    wind_speed        REAL,
    meanpressure      REAL,
    is_valid          INTEGER NOT NULL,
    reject_reason     TEXT,
    source_updated_at TEXT,
    run_id            INTEGER,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    deleted_at        TEXT,
    PRIMARY KEY (source, source_file, event_date)
);
CREATE INDEX IF NOT EXISTS idx_wsr_date ON weather_source_rows(event_date);
CREATE TABLE IF NOT EXISTS weather_daily (
    record_id    TEXT PRIMARY KEY,          -- WX-YYYY-MM-DD
    source       TEXT NOT NULL,             -- which source won: CSV / API
    event_date   TEXT NOT NULL UNIQUE,
    meantemp     REAL,
    humidity     REAL,
    wind_speed   REAL,
    meanpressure REAL,
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL,
    deleted_at   TEXT
);
"""

_VALS = ", ".join(WEATHER_COLS)


def init_weather_tables(conn):
    conn.executescript(SCHEMA)


def build_row(event_date: str, values: dict, source_updated_at=None) -> dict:
    """Make a staging row dict and attach the validation verdict."""
    clean = {c: (None if values.get(c) is None else float(values[c])) for c in WEATHER_COLS}
    reason = validate_weather(clean)
    return {"event_date": event_date, **clean, "is_valid": 0 if reason else 1,
            "reject_reason": reason, "source_updated_at": source_updated_at}


def _sig(row):
    return tuple(row[c] for c in WEATHER_COLS) + (int(row["is_valid"]), row["reject_reason"])


def stage_rows(conn, rows, source, source_file, run_id, now, replace_file=True) -> dict:
    """Upsert rows for one (source, source_file). Caller owns the transaction.

    replace_file=True  : the rows are the COMPLETE new content of the file; rows that were in
                         the previous version but are missing now get soft-deleted (CSV re-send).
    replace_file=False : just upsert (API pages).
    """
    existing = {r["event_date"]: r for r in conn.execute(
        "SELECT * FROM weather_source_rows WHERE source=? AND source_file=?", (source, source_file))}
    st, affected = Counter(), set()
    for row in rows:
        d = row["event_date"]
        old = existing.pop(d, None)
        st["rejected"] += 1 - int(row["is_valid"])
        if old is None:
            conn.execute(
                f"INSERT INTO weather_source_rows (source,source_file,event_date,{_VALS},is_valid,reject_reason,"
                "source_updated_at,run_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (source, source_file, d, *[row[c] for c in WEATHER_COLS], row["is_valid"], row["reject_reason"],
                 row.get("source_updated_at"), run_id, now, now))
            st["inserted"] += 1
            affected.add(d)
        elif old["deleted_at"] is None and _sig(old) == _sig(row):
            st["unchanged"] += 1
        else:
            conn.execute(
                f"UPDATE weather_source_rows SET {', '.join(c + '=?' for c in WEATHER_COLS)}, is_valid=?, "
                "reject_reason=?, source_updated_at=?, run_id=?, updated_at=?, deleted_at=NULL "
                "WHERE source=? AND source_file=? AND event_date=?",
                (*[row[c] for c in WEATHER_COLS], row["is_valid"], row["reject_reason"],
                 row.get("source_updated_at"), run_id, now, source, source_file, d))
            st["inserted" if old["deleted_at"] is not None else "updated"] += 1
            affected.add(d)
    if replace_file:
        for d, old in existing.items():
            if old["deleted_at"] is None:
                conn.execute("UPDATE weather_source_rows SET deleted_at=?, updated_at=?, run_id=? "
                             "WHERE source=? AND source_file=? AND event_date=?",
                             (now, now, run_id, source, source_file, d))
                st["deleted"] += 1
                affected.add(d)
    st["affected"] = affected
    return st


def resolve_dates(conn, dates, now) -> Counter:
    """Recompute the warehouse row for each date from the staging rows. Caller owns the transaction."""
    st = Counter()
    for d in sorted(dates):
        win = conn.execute(
            f"SELECT source, source_file, {_VALS} FROM weather_source_rows "
            "WHERE event_date=? AND is_valid=1 AND deleted_at IS NULL "
            "ORDER BY CASE source WHEN 'CSV' THEN 0 ELSE 1 END, source_file DESC LIMIT 1", (d,)).fetchone()
        cur = conn.execute("SELECT * FROM weather_daily WHERE event_date=?", (d,)).fetchone()
        if win is None:
            if cur is not None and cur["deleted_at"] is None:
                conn.execute("UPDATE weather_daily SET deleted_at=?, updated_at=? WHERE event_date=?", (now, now, d))
                st["deleted"] += 1
            continue
        vals = tuple(win[c] for c in WEATHER_COLS)
        if cur is None:
            conn.execute(f"INSERT INTO weather_daily (record_id,source,event_date,{_VALS},created_at,updated_at) "
                         "VALUES (?,?,?,?,?,?,?,?,?)", (f"WX-{d}", win["source"], d, *vals, now, now))
            st["inserted"] += 1
        elif cur["deleted_at"] is None and cur["source"] == win["source"] and \
                tuple(cur[c] for c in WEATHER_COLS) == vals:
            st["unchanged"] += 1
        else:
            conn.execute(f"UPDATE weather_daily SET source=?, {', '.join(c + '=?' for c in WEATHER_COLS)}, "
                         "updated_at=?, deleted_at=NULL WHERE event_date=?", (win["source"], *vals, now, d))
            st["inserted" if cur["deleted_at"] is not None else "updated"] += 1
    return st
