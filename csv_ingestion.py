"""CSV source ingestion (Member 1).

    python csv_ingestion.py --mode full
    python csv_ingestion.py --mode incremental
    python csv_ingestion.py --mode incremental --crash-during-file 3 --hard-crash   # demo crash

Design in one paragraph
  Landing folder holds delivered files. FULL load rebuilds all CSV staging rows from every file in a
  single atomic transaction. INCREMENTAL load uses the file manifest (name + SHA-256) to process only
  NEW / MODIFIED / previously-FAILED files; each file is its own atomic transaction that stages the
  rows, resolves the affected warehouse dates and marks the manifest -- all or nothing. A crash
  therefore leaves either the old state or the new state, never half a file, and the next run simply
  picks the unfinished file up again because the manifest never recorded it.
"""
import argparse
import os
import sys
from collections import Counter

import pandas as pd

import manifest
from conflict_resolution import init_weather_tables, resolve_dates, stage_rows
from config import LANDING_CSV_DIR, get_connection, utc_now
from control_table import (COUNTER_COLUMNS, finish_run, init_control_tables, log_error,
                           recover_abandoned_runs, start_run)
from validation import WEATHER_COLS, validate_weather

SOURCE = "CSV"
REQUIRED_COLUMNS = ["date"] + WEATHER_COLS


class SimulatedCrash(Exception):
    """Raised by the crash simulator (soft mode). Deliberately NOT cleaned up, like a kill -9."""


class SchemaError(ValueError):
    pass


# ----------------------------------------------------------------------------- reading
def read_csv_file(path):
    """Parse + validate one file. Returns (rows, counts). Raises on unreadable/bad-schema files."""
    df = pd.read_csv(path, dtype=str)
    df.columns = [c.strip().lower() for c in df.columns]
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise SchemaError(f"missing required columns: {missing}")
    counts = {"rows_read": len(df), "bad_dates": 0, "duplicates": 0}

    dt = pd.to_datetime(df["date"].str.strip(), errors="coerce")
    counts["bad_dates"] = int(dt.isna().sum())
    df = df[dt.notna()].copy()
    df["event_date"] = dt[dt.notna()].dt.strftime("%Y-%m-%d")

    counts["duplicates"] = int(df.duplicated("event_date", keep="last").sum())
    df = df.drop_duplicates("event_date", keep="last").sort_values("event_date")  # later line = correction

    for c in WEATHER_COLS:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    rows = []
    for rec in df[["event_date"] + WEATHER_COLS].to_dict("records"):
        vals = {c: (None if pd.isna(rec[c]) else float(rec[c])) for c in WEATHER_COLS}
        reason = validate_weather(vals)
        rows.append({"event_date": rec["event_date"], **vals, "is_valid": 0 if reason else 1,
                     "reject_reason": reason, "source_updated_at": None})
    return rows, counts


# ----------------------------------------------------------------------------- helpers
def _rollback(conn):
    try:
        conn.execute("ROLLBACK")
    except Exception:
        pass


def _make_crash_hook(crash_during_file, hard_crash):
    state = {"n": 0}

    def hook():
        state["n"] += 1
        if crash_during_file and state["n"] == crash_during_file:
            if hard_crash:
                print(f"  💥 HARD CRASH while loading file #{state['n']} (before commit)", flush=True)
                os._exit(1)
            raise SimulatedCrash(f"simulated crash while loading file #{state['n']}")
    return hook


def _add_stage_stats(counters, counts, st):
    counters["rows_read"] += counts["rows_read"]
    counters["rows_duplicates"] += counts["duplicates"]
    counters["rows_rejected"] += st["rejected"] + counts["bad_dates"]
    for k in ("inserted", "updated", "deleted", "unchanged"):
        counters[f"rows_{k}"] += st[k]


def _add_wh_stats(counters, wh):
    for k in ("inserted", "updated", "deleted"):
        counters[f"wh_{k}"] += wh[k]


def _file_failed(conn, run_id, info, exc, counters, now, verbose):
    manifest.mark_failed(conn, SOURCE, info, run_id, exc, now)
    log_error(conn, run_id, SOURCE, info.name, type(exc).__name__, exc, now)
    counters["files_failed"] += 1
    if verbose:
        print(f"  ✗ {info.name}: FAILED ({type(exc).__name__}: {exc})")


# ----------------------------------------------------------------------------- load modes
def _incremental(conn, files, run_id, now, counters, hook, verbose):
    for info in files:
        status = manifest.classify(conn, SOURCE, info)
        if status == "UNCHANGED":
            counters["files_skipped"] += 1
            continue
        try:
            rows, counts = read_csv_file(info.path)
        except Exception as exc:
            _file_failed(conn, run_id, info, exc, counters, now, verbose)
            continue
        conn.execute("BEGIN IMMEDIATE")
        try:
            st = stage_rows(conn, rows, SOURCE, info.name, run_id, now, replace_file=True)
            hook()  # crash simulation point: data written, NOT yet committed
            wh = resolve_dates(conn, st["affected"], now)
            manifest.mark_processed(conn, SOURCE, info, run_id, len(rows), now)
            conn.execute("COMMIT")
        except SimulatedCrash:
            raise  # no clean-up: behave like a killed process
        except Exception as exc:
            _rollback(conn)
            _file_failed(conn, run_id, info, exc, counters, now, verbose)
            continue
        except BaseException:
            _rollback(conn)
            raise
        counters["files_processed"] += 1
        _add_stage_stats(counters, counts, st)
        _add_wh_stats(counters, wh)
        if counts["bad_dates"]:
            log_error(conn, run_id, SOURCE, info.name, "BAD_DATE", f"{counts['bad_dates']} rows with unparseable date", now)
        if verbose:
            print(f"  ✓ {info.name} [{status}] rows={counts['rows_read']} new={st['inserted']} upd={st['updated']} "
                  f"del={st['deleted']} same={st['unchanged']} rejected={st['rejected']} dupes={counts['duplicates']}")


def _full(conn, files, run_id, now, counters, hook, verbose):
    parsed = []
    for info in files:
        try:
            rows, counts = read_csv_file(info.path)
            parsed.append((info, rows, counts))
        except Exception as exc:
            _file_failed(conn, run_id, info, exc, counters, now, verbose)
    conn.execute("BEGIN IMMEDIATE")
    try:
        affected = {r[0] for r in conn.execute(
            "SELECT DISTINCT event_date FROM weather_source_rows WHERE source=?", (SOURCE,))}
        conn.execute("DELETE FROM weather_source_rows WHERE source=?", (SOURCE,))
        manifest.supersede_all(conn, SOURCE)
        done = []
        for info, rows, counts in parsed:
            st = stage_rows(conn, rows, SOURCE, info.name, run_id, now, replace_file=True)
            hook()  # crash simulation point
            affected |= st["affected"]
            manifest.mark_processed(conn, SOURCE, info, run_id, len(rows), now)
            done.append((info, counts, st))
        wh = resolve_dates(conn, affected, now)
        conn.execute("COMMIT")
    except SimulatedCrash:
        raise
    except BaseException:
        _rollback(conn)
        raise
    for info, counts, st in done:
        counters["files_processed"] += 1
        _add_stage_stats(counters, counts, st)
        if verbose:
            print(f"  ✓ {info.name} rows={counts['rows_read']} loaded={st['inserted']} rejected={st['rejected']} "
                  f"dupes={counts['duplicates']}")
    _add_wh_stats(counters, wh)


# ----------------------------------------------------------------------------- public API
def run(mode="incremental", db_path=None, landing_dir=None, crash_during_file=None,
        hard_crash=False, now=None, verbose=True) -> dict:
    """Run one CSV pipeline run. mode: 'full' | 'incremental'. Returns a summary dict."""
    mode = mode.lower()
    if mode not in ("full", "incremental"):
        raise ValueError("mode must be 'full' or 'incremental'")
    landing_dir = landing_dir or LANDING_CSV_DIR
    now = now or utc_now()
    conn = get_connection(db_path)
    try:
        init_control_tables(conn)
        init_weather_tables(conn)
        recovered = recover_abandoned_runs(conn, SOURCE, now)       # crash recovery
        if recovered and verbose:
            print(f"  ↻ recovered crashed run(s): {recovered}")
        run_id = start_run(conn, SOURCE, mode.upper(), now)
        counters = Counter()
        hook = _make_crash_hook(crash_during_file, hard_crash)
        if verbose:
            print(f"CSV {mode.upper()} load, run_id={run_id}")
        try:
            files = manifest.scan_directory(landing_dir)
            counters["files_seen"] = len(files)
            (_full if mode == "full" else _incremental)(conn, files, run_id, now, counters, hook, verbose)
        except SimulatedCrash:
            raise  # run stays RUNNING -> next run marks it ABANDONED
        except Exception as exc:
            log_error(conn, run_id, SOURCE, None, type(exc).__name__, exc, now)
            finish_run(conn, run_id, "FAILED", counters, str(exc), now)
            raise
        if counters["files_failed"] == 0:
            status = "SUCCESS"
        elif counters["files_processed"] + counters["files_skipped"] > 0:
            status = "PARTIAL"
        else:
            status = "FAILED"
        finish_run(conn, run_id, status, counters, None, now)
        summary = {"run_id": run_id, "status": status, "mode": mode, **{k: counters[k] for k in COUNTER_COLUMNS}}
        if verbose:
            print(f"  → {status}: seen={counters['files_seen']} processed={counters['files_processed']} "
                  f"skipped={counters['files_skipped']} failed={counters['files_failed']} | warehouse "
                  f"+{counters['wh_inserted']} ~{counters['wh_updated']} -{counters['wh_deleted']}")
        return summary
    finally:
        conn.close()


def main(argv=None):
    ap = argparse.ArgumentParser(description="CSV ingestion into the AgriData warehouse")
    ap.add_argument("--mode", choices=["full", "incremental"], default="incremental")
    ap.add_argument("--db", default=None, help="SQLite path (default: warehouse/warehouse.db)")
    ap.add_argument("--landing", default=None, help="CSV landing folder (default: landing_zone/csv)")
    ap.add_argument("--crash-during-file", type=int, default=None, help="demo: crash while loading Nth file")
    ap.add_argument("--hard-crash", action="store_true", help="demo: os._exit(1) instead of raising")
    a = ap.parse_args(argv)
    try:
        run(a.mode, a.db, a.landing, a.crash_during_file, a.hard_crash)
    except SimulatedCrash as exc:
        print(f"  💥 {exc}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
