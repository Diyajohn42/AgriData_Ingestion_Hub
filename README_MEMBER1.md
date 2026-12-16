# Member 1 – CSV ingestion + pipeline control (AgriData Ingestion Hub)

## Files (all in the repo root, plus `tests/`)
| File | What it does |
|---|---|
| `config.py` | Shared paths, `utc_now()`, `get_connection()` – **everyone imports this** |
| `validation.py` | Physically-impossible value limits (reject FIRST) |
| `control_table.py` | `pipeline_runs`, `pipeline_errors`, `file_manifest`, `source_watermarks` + crash recovery |
| `manifest.py` | NEW / MODIFIED / UNCHANGED / RETRY detection (file name + SHA-256) |
| `conflict_resolution.py` | Staging table `weather_source_rows` + warehouse table `weather_daily`; rule: valid first, then CSV wins |
| `csv_ingestion.py` | Full + incremental CSV load, per-file atomic transactions, crash simulator |
| `csv_source_simulator.py` | Plays the "source system": split, deliver Day 1/2, re-send fixed file |
| `verify_full_vs_incremental.py` | Final proof: active rows == fresh full load |
| `tests/test_csv_pipeline.py` | 13 tests covering every scenario in the assignment |

## Setup (once)
```bash
pip install -r requirements.txt
# put the Kaggle file here:  data/DailyDelhiClimateTrain.csv
python csv_source_simulator.py prepare          # no Kaggle file? it auto-generates look-alike data
python -m unittest discover -s tests -v         # should print OK
```

## Live demo sequence (matches the assignment slide)
```bash
python csv_source_simulator.py deliver --day 1
python csv_ingestion.py --mode full                       # 1. Day 1 full load
python csv_ingestion.py --mode incremental                # 2. incremental rerun -> processed=0
python csv_source_simulator.py deliver --day 2
python csv_ingestion.py --mode incremental                # 3. Day 2 new data
python csv_source_simulator.py resend --drop-rows 1       # 4/5/6. correction + deletion + file re-sent
python csv_ingestion.py --mode incremental
python csv_source_simulator.py resend --file weather_2014-05.csv
python csv_ingestion.py --crash-during-file 1 --hard-crash   # 7. crash (process dies)
python csv_ingestion.py                                      #    rerun -> recovers
python verify_full_vs_incremental.py                      # 8. MATCH
```

## Design decisions (use these in the report)
1. **File manifest = (file name, SHA-256).** Same hash → skip; same name, new hash → re-sent/corrected file → reprocess; new name → new file. Content, not timestamps, decides.
2. **Two layers.** `weather_source_rows` keeps what each file/source said; `weather_daily` is the resolved warehouse (one row per date). Because the warehouse is always *recomputed from staging*, incremental and full loads must agree.
3. **Atomic per file.** Rows + warehouse change + manifest entry commit in ONE transaction. A crash rolls back the file; the manifest never says "done" for unloaded data, so the rerun just redoes it. Full load is one transaction.
4. **Crash recovery.** A run row is written as `RUNNING` first. If the next start finds a `RUNNING` row, it is marked `ABANDONED` and logged in `pipeline_errors`.
5. **Idempotency.** Upserts compare values, so reruns change nothing (not even `updated_at`). Duplicate dates inside a file: last line wins (treated as the correction), counted in `rows_duplicates`.
6. **Corrections / deletions.** A re-sent file replaces its own previous rows; dates missing from the new version are **soft-deleted** (`deleted_at`), and revived if they return.
7. **Conflict rule.** Impossible values are rejected first (`is_valid=0`, reason kept), then CSV beats API; ties between files → latest file name (deterministic).
8. **Assumption:** the landing folder is append-only (processed files are not deleted), so a fresh full load sees the same files.

## What YOU still have to do
1. Download **Daily Climate Time Series Data** from Kaggle, copy `DailyDelhiClimateTrain.csv` to `data/`. (I could not download from Kaggle; I tested with generated look-alike data that includes the real file's impossible pressure outliers.) Re-run the tests + demo on the real file and look at the numbers.
2. **Tell Member 2** (API): use `build_row()` → `stage_rows(..., source="API", source_file="api", replace_file=False)` → `resolve_dates()` from `conflict_resolution.py`, `start_run/finish_run/log_error/get_watermark/set_watermark` from `control_table.py`, and expose `api_ingestion.run_full_load(db_path)` so `verify_full_vs_incremental.py` can include the API.
3. **Tell Member 3** (dashboard): read tables `pipeline_runs`, `pipeline_errors`, `file_manifest`, `weather_daily` (`deleted_at IS NULL` = active), `weather_source_rows` (`is_valid=0` = rejected rows + `reject_reason`).
4. Write your part of the report from the design decisions above, in your own words.
5. Know the demo well – you will be asked *why* (e.g. why SHA-256, why soft delete).

## Git
```bash
git checkout -b member1-csv
git add config.py validation.py control_table.py manifest.py conflict_resolution.py csv_ingestion.py \
        csv_source_simulator.py verify_full_vs_incremental.py tests README_MEMBER1.md .gitignore data/.gitkeep \
        landing_zone warehouse
git commit -m "Member 1: CSV ingestion, manifest, control tables, conflict resolution, tests"
git push -u origin member1-csv
```
Then open a Pull Request into `main`. If `requirements.txt` conflicts, keep all lines from both sides.

Known limitation (mention in report): a *corrupt* re-sent file keeps its previous rows in an incremental run (quarantined + logged), whereas a fresh full load would not have that file's rows.
