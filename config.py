"""Shared configuration + helpers. ALL THREE MEMBERS import from here.

Do not change names/paths without telling the others.
"""
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
CSV_SOURCE_DIR = DATA_DIR / "csv_source"          # the "source system" (files not yet delivered)
TRAIN_CSV = DATA_DIR / "DailyDelhiClimateTrain.csv"  # Kaggle train split
LANDING_CSV_DIR = BASE_DIR / "landing_zone" / "csv"   # delivered CSV files land here
LANDING_JSON_DIR = BASE_DIR / "landing_zone" / "json"  # raw API JSON lands here (Member 2)
DB_PATH = BASE_DIR / "warehouse" / "warehouse.db"      # ONE shared SQLite warehouse


def utc_now() -> str:
    """ISO-8601 UTC timestamp used for every created_at / updated_at / deleted_at."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def get_connection(db_path=None) -> sqlite3.Connection:
    """Autocommit connection (we issue BEGIN/COMMIT/ROLLBACK explicitly)."""
    path = Path(db_path) if db_path else DB_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn
