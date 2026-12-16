"""Final proof: active warehouse rows == a FRESH full load with the same conflict rule.

    python verify_full_vs_incremental.py

Builds a brand-new temporary warehouse, runs a full load of every source into it, and compares
its active (non-deleted) weather rows with the real warehouse (values + winning source; the
created_at/updated_at bookkeeping columns are expected to differ and are ignored).

MEMBER 2: expose  api_ingestion.run_full_load(db_path)  and it is picked up automatically.
"""
import argparse
import sys
import tempfile
from pathlib import Path

import csv_ingestion
from config import DB_PATH, LANDING_CSV_DIR, get_connection
from validation import WEATHER_COLS

SNAP_SQL = ("SELECT event_date, source, " + ", ".join(WEATHER_COLS) +
            " FROM weather_daily WHERE deleted_at IS NULL ORDER BY event_date")


def snapshot(db_path):
    conn = get_connection(db_path)
    try:
        return [tuple(r) for r in conn.execute(SNAP_SQL)]
    finally:
        conn.close()


def api_rows_exist(db_path):
    conn = get_connection(db_path)
    try:
        return conn.execute("SELECT 1 FROM weather_source_rows WHERE source='API' LIMIT 1").fetchone() is not None
    except Exception:
        return False
    finally:
        conn.close()


def compare(db_path=None, landing_dir=None, verbose=True):
    """Returns (matches: bool, only_in_incremental, only_in_fresh)."""
    db_path = db_path or DB_PATH
    landing_dir = landing_dir or LANDING_CSV_DIR
    with tempfile.TemporaryDirectory() as tmp:
        fresh_db = str(Path(tmp) / "fresh.db")
        csv_ingestion.run("full", fresh_db, landing_dir, verbose=False)
        try:
            from api_ingestion import run_full_load as api_full_load
            api_full_load(db_path=fresh_db)
        except ImportError:
            if api_rows_exist(db_path):
                raise SystemExit("API rows exist in the warehouse but api_ingestion.run_full_load(db_path) "
                                 "is not available -> cannot build a fair fresh full load.")
        fresh, live = snapshot(fresh_db), snapshot(db_path)
    only_live = sorted(set(live) - set(fresh))
    only_fresh = sorted(set(fresh) - set(live))
    ok = not only_live and not only_fresh and len(live) == len(fresh)
    if verbose:
        print(f"Active rows in warehouse (incremental history): {len(live)}")
        print(f"Active rows in fresh full load:                {len(fresh)}")
        print(f"Only in warehouse: {len(only_live)} | only in fresh full load: {len(only_fresh)}")
        print("RESULT:", "✅ MATCH - warehouse equals a fresh full load" if ok else "❌ MISMATCH")
        for row in only_live[:5]:
            print("  only in warehouse :", row)
        for row in only_fresh[:5]:
            print("  only in fresh load:", row)
    return ok, only_live, only_fresh


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=None)
    ap.add_argument("--landing", default=None)
    a = ap.parse_args()
    sys.exit(0 if compare(a.db, a.landing)[0] else 1)
