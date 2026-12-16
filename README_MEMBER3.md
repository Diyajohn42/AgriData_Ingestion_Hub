# Member 3 - Relational Database Source, DB Ingestion, Streamlit Dashboard

Part of **AgriData Ingestion Hub**. This module is independent: it only needs
the files listed below and does not import anything from Member 1 or Member 2.

## Files

| File | Purpose |
|---|---|
| `database.py` | Creates `agridata.db` (SQLite), all tables, loads the CSV into the source table, and provides the **shared** `save_to_warehouse()` + control-table helpers |
| `db_ingestion.py` | Full load and incremental load (source table -> warehouse) |
| `dashboard.py` | Streamlit dashboard |
| `test_db_ingestion.py` | Automated tests (pytest) |
| `requirements.txt` | Dependencies (merge into the team's file if one already exists) |

## Setup (Windows PowerShell or CMD)

```
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

(PowerShell may block activation; if so run
`Set-ExecutionPolicy -Scope Process Bypass` first.)

## Dataset

Place the Kaggle **Crop Recommendation** CSV here (create the `data` folder):

```
data/Crop_recommendation.csv
```

Expected columns: `N, P, K, temperature, humidity, ph, rainfall, label`.
The file is only read, never modified. No data is invented.

## Run

```
python database.py                   # creates agridata.db, loads CSV into soil_tests (safe to repeat)
python db_ingestion.py full          # full load
python db_ingestion.py incremental   # incremental load (add --lookback 30 for a 30 minute window)
streamlit run dashboard.py           # opens http://localhost:8501
```

The dashboard also has buttons for full / incremental load, and a
"Practice tools" panel in the sidebar to update or soft-delete a source row so
you can see the counts change during a demo.

## Tests

```
python -m pytest test_db_ingestion.py -v
```

Tests use a tiny dummy CSV in a temporary folder and a temporary database.
They never touch `agridata.db` or the real dataset.

## Tables

**`soil_tests`** (source): `id, N, P, K, temperature, humidity, ph, rainfall, label, created_at, updated_at, deleted_at`.
A trigger sets `updated_at` automatically if a plain SQL `UPDATE` forgets it.

**`warehouse_records`** (shared by all sources):
`record_id (PK), source, event_date, N, P, K, temperature, humidity, ph, rainfall, label, payload_json, created_at, updated_at, deleted_at`

**`pipeline_runs`**: `run_id, source_name, run_type, start_time, end_time, status (RUNNING/SUCCESS/FAILED), records_read, records_inserted, records_updated, records_deleted, error_message, watermark`

**`watermarks`**: `source_name (PK), last_successful_watermark, updated_at`

## How the loads work

- **Full load**: reads every source row, inserts new ones, updates changed ones,
  soft-deletes rows marked deleted (or no longer present in the source).
- **Incremental load**: reads rows where `updated_at` (or `deleted_at`) is
  >= last watermark minus the lookback window (default 10 minutes). The
  lookback re-reads a few recent rows to catch late writes; it is harmless
  because unchanged rows are detected and skipped. With no watermark yet it
  reads everything.
- **Idempotent**: running either load repeatedly never creates duplicates and
  reports 0 inserted/updated/deleted when nothing changed.
- **Soft deletes**: warehouse rows are never physically deleted; `deleted_at` is filled.
- **Recovery**: each run is ONE transaction. On error everything rolls back, the
  run is marked `FAILED` with the error text, and the watermark does not move.
  A run left `RUNNING` by a crashed process is marked `FAILED` at the next run.

## Integration for Members 1 (CSV) and 2 (API/JSON)

Import and call the shared function - you do not need my ingestion code:

```python
from database import save_to_warehouse, make_record_id, start_run, finish_run

records = [
    {
        "record_id": make_record_id("csv", "batch1-row5"),  # must be unique, prefix with your source
        "source": "csv",                  # "csv" or "api"
        "event_date": "2026-01-15",       # optional
        "N": 90, "P": 42, "K": 43,        # any of the crop columns (optional)
        "temperature": 20.8, "humidity": 82.0, "ph": 6.5, "rainfall": 202.9,
        "label": "rice",
        "file_name": "batch1.csv",        # unknown keys are stored in payload_json
        # "deleted_at": "2026-02-01 10:00:00",   # set this to soft delete
    },
]
counts = save_to_warehouse(records)   # {'inserted':.., 'updated':.., 'deleted':.., 'unchanged':..}
```

- Same `record_id` again: unchanged data is skipped, changed data is updated (idempotent).
- Pass `engine=` for a different database, or `conn=` to use your own transaction.
- Optional run logging in the same control tables:
  `run_id = start_run("csv", "full")` ... `finish_run(run_id, "SUCCESS", counts)`
  (use `"FAILED"` with `error="..."` on errors). Their runs then appear in the dashboard.
- Everything uses the same `agridata.db` (or set the env var `AGRIDATA_DB` to another path).

## Assumptions and limitations

- The dataset has no date column, so for the database source `event_date` is the
  date the row was created in `soil_tests` (not an invented real-world date).
- The dataset has no natural key; `id` is an auto-number, so `record_id` is `database-<id>`.
- Incremental load detects deletes only through `deleted_at` (soft delete). A row
  physically removed from `soil_tests` is caught by the next **full** load.
- Timestamps are UTC text (`YYYY-MM-DD HH:MM:SS`).
- Designed for one ingestion run at a time per source (SQLite, local use).
- The dashboard's "newly inserted / updated / deleted" tiles show the last successful run.
