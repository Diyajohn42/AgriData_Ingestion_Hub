"""
Tests for Member 3's module. Run with:  python -m pytest test_db_ingestion.py -v

The test CSV below is a tiny DUMMY file written to a temporary folder just for
testing. It is never put into agridata.db and the real dataset is never touched.
"""

import hashlib

import pandas as pd
import pytest
from sqlalchemy import text

import database
import db_ingestion
from database import (
    add_soil_record, get_engine, get_watermark, init_db, load_csv_into_source,
    make_record_id, save_to_warehouse, soft_delete_soil_record, update_soil_record,
)
from db_ingestion import run_full_load, run_incremental_load

NUM_TEST_ROWS = 10


def make_test_csv(path):
    rows = []
    for i in range(NUM_TEST_ROWS):  # obviously dummy values, for testing only
        rows.append({"N": 10 + i, "P": 20 + i, "K": 30 + i, "temperature": 20.5 + i,
                     "humidity": 60.0 + i, "ph": 6.0 + i / 10, "rainfall": 100.0 + i,
                     "label": "testcrop" if i % 2 == 0 else "othercrop"})
    pd.DataFrame(rows).to_csv(path, index=False)


@pytest.fixture
def env(tmp_path):
    """A fresh empty database + loaded source table for every test."""
    csv_path = tmp_path / "test_crops.csv"
    make_test_csv(csv_path)
    engine = get_engine(tmp_path / "test.db")
    init_db(engine)
    load_csv_into_source(csv_path, engine)
    return {"engine": engine, "csv": csv_path}


def scalar(engine, sql, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar()


def wh_count(engine):
    return scalar(engine, "SELECT COUNT(*) FROM warehouse_records")


def wh_row(engine, record_id):
    with engine.connect() as conn:
        return dict(conn.execute(
            text("SELECT * FROM warehouse_records WHERE record_id = :r"), {"r": record_id}
        ).mappings().one())


# ---------------------------------------------------------------- 1
def test_1_initial_full_load(env):
    result = run_full_load(env["engine"])
    assert result["status"] == "SUCCESS"
    assert result["inserted"] == NUM_TEST_ROWS
    assert wh_count(env["engine"]) == NUM_TEST_ROWS
    row = wh_row(env["engine"], "database-1")
    assert row["source"] == "database"
    assert row["event_date"] is not None
    assert row["created_at"] and row["updated_at"] and row["deleted_at"] is None
    assert row["label"] == "testcrop" and row["N"] == 10  # original columns kept


# ---------------------------------------------------------------- 2
def test_2_full_load_twice_no_duplicates(env):
    run_full_load(env["engine"])
    second = run_full_load(env["engine"])
    assert wh_count(env["engine"]) == NUM_TEST_ROWS
    assert (second["inserted"], second["updated"], second["deleted"]) == (0, 0, 0)
    assert second["unchanged"] == NUM_TEST_ROWS


# ---------------------------------------------------------------- 3
def test_3_new_record_incremental(env):
    run_full_load(env["engine"])
    new_id = add_soil_record(env["engine"], {"N": 1, "P": 2, "K": 3, "temperature": 25.0,
                                             "humidity": 50.0, "ph": 7.0, "rainfall": 90.0,
                                             "label": "newcrop"})
    result = run_incremental_load(env["engine"])
    assert result["inserted"] == 1 and result["updated"] == 0 and result["deleted"] == 0
    assert wh_count(env["engine"]) == NUM_TEST_ROWS + 1
    assert wh_row(env["engine"], make_record_id("database", new_id))["label"] == "newcrop"


# ---------------------------------------------------------------- 4
def test_4_update_existing_record(env):
    run_full_load(env["engine"])
    before = wh_row(env["engine"], "database-3")
    update_soil_record(env["engine"], 3, {"ph": 5.5, "label": "changedcrop"})
    result = run_incremental_load(env["engine"])
    after = wh_row(env["engine"], "database-3")
    assert result["updated"] == 1 and result["inserted"] == 0
    assert after["ph"] == 5.5 and after["label"] == "changedcrop"
    assert after["created_at"] == before["created_at"]  # created_at never changes
    assert wh_count(env["engine"]) == NUM_TEST_ROWS


def test_4b_plain_sql_update_is_still_detected(env):
    """Trigger sets updated_at even if a plain UPDATE forgets it."""
    run_full_load(env["engine"])
    with env["engine"].begin() as conn:
        conn.execute(text("UPDATE soil_tests SET rainfall = 999 WHERE id = 2"))
    assert run_incremental_load(env["engine"])["updated"] == 1
    assert wh_row(env["engine"], "database-2")["rainfall"] == 999


# ---------------------------------------------------------------- 5
def test_5_soft_delete(env):
    run_full_load(env["engine"])
    soft_delete_soil_record(env["engine"], 4)
    result = run_incremental_load(env["engine"])
    assert result["deleted"] == 1 and result["inserted"] == 0 and result["updated"] == 0
    row = wh_row(env["engine"], "database-4")
    assert row["deleted_at"] is not None          # marked deleted...
    assert wh_count(env["engine"]) == NUM_TEST_ROWS  # ...but still physically there


def test_5b_full_load_detects_hard_deleted_source_row(env):
    run_full_load(env["engine"])
    with env["engine"].begin() as conn:
        conn.execute(text("DELETE FROM soil_tests WHERE id = 5"))
    result = run_full_load(env["engine"])
    assert result["deleted"] == 1
    assert wh_row(env["engine"], "database-5")["deleted_at"] is not None
    assert wh_count(env["engine"]) == NUM_TEST_ROWS


# ---------------------------------------------------------------- 6
def test_6_incremental_twice_no_duplicate_changes(env):
    run_full_load(env["engine"])
    add_soil_record(env["engine"], {"N": 1, "label": "newcrop"})
    update_soil_record(env["engine"], 2, {"ph": 5.1})
    soft_delete_soil_record(env["engine"], 6)

    first = run_incremental_load(env["engine"])
    assert (first["inserted"], first["updated"], first["deleted"]) == (1, 1, 1)
    count_after_first = wh_count(env["engine"])

    second = run_incremental_load(env["engine"])  # lookback re-reads the same rows
    assert second["records_read"] >= 3
    assert (second["inserted"], second["updated"], second["deleted"]) == (0, 0, 0)
    assert wh_count(env["engine"]) == count_after_first


def test_6b_zero_lookback_window(env):
    run_full_load(env["engine"])
    update_soil_record(env["engine"], 1, {"ph": 4.4})
    result = run_incremental_load(env["engine"], lookback_minutes=0)
    assert result["updated"] == 1


def test_6c_incremental_without_watermark_acts_like_full(env):
    result = run_incremental_load(env["engine"])
    assert result["inserted"] == NUM_TEST_ROWS


# ---------------------------------------------------------------- 7
def test_7_failure_rolls_back_and_recovers(env, monkeypatch):
    engine = env["engine"]
    real_insert = database._insert_row
    calls = {"n": 0}

    def broken_insert(conn, rec, now):
        calls["n"] += 1
        if calls["n"] == 5:  # fail in the middle of the load
            raise RuntimeError("simulated crash")
        return real_insert(conn, rec, now)

    monkeypatch.setattr(database, "_insert_row", broken_insert)
    failed = run_full_load(engine)

    assert failed["status"] == "FAILED" and "simulated crash" in failed["error"]
    assert wh_count(engine) == 0                      # nothing half-written
    assert get_watermark("database", engine=engine) is None  # watermark did not move
    status, error = (scalar(engine, "SELECT status FROM pipeline_runs WHERE run_id = :r", r=failed["run_id"]),
                     scalar(engine, "SELECT error_message FROM pipeline_runs WHERE run_id = :r", r=failed["run_id"]))
    assert status == "FAILED" and "simulated crash" in error

    monkeypatch.setattr(database, "_insert_row", real_insert)  # "fix" the problem
    good = run_full_load(engine)                      # retry works
    assert good["status"] == "SUCCESS" and good["inserted"] == NUM_TEST_ROWS
    assert wh_count(engine) == NUM_TEST_ROWS


def test_7b_interrupted_run_is_marked_failed_on_next_run(env):
    engine = env["engine"]
    database.start_run("database", "full", engine=engine)  # pretend a process died here
    run_full_load(engine)
    statuses = [r[0] for r in engine.connect().execute(
        text("SELECT status FROM pipeline_runs ORDER BY run_id"))]
    assert statuses == ["FAILED", "SUCCESS"]


# ---------------------------------------------------------------- 8
def test_8_control_tables_record_runs(env):
    engine = env["engine"]
    run_full_load(engine)
    add_soil_record(engine, {"N": 1, "label": "newcrop"})
    update_soil_record(engine, 2, {"ph": 5.1})
    soft_delete_soil_record(engine, 3)
    run_incremental_load(engine)

    with engine.connect() as conn:
        runs = conn.execute(text("SELECT * FROM pipeline_runs ORDER BY run_id")).mappings().all()
    assert len(runs) == 2
    full, inc = runs
    assert full["source_name"] == "database" and full["run_type"] == "full"
    assert full["status"] == "SUCCESS"
    assert full["start_time"] and full["end_time"] and full["error_message"] is None
    assert full["records_inserted"] == NUM_TEST_ROWS
    assert (inc["records_inserted"], inc["records_updated"], inc["records_deleted"]) == (1, 1, 1)
    assert inc["run_type"] == "incremental" and inc["watermark"]
    assert get_watermark("database", engine=engine) == inc["watermark"]


# ------------------------------------------------- shared interface checks
def test_shared_interface_for_other_sources(env):
    engine = env["engine"]
    run_full_load(engine)
    csv_records = [
        {"record_id": make_record_id("csv", 1), "source": "csv", "event_date": "2026-01-01",
         "N": 50, "label": "rice", "file_name": "batch1.csv"},   # extra key -> payload_json
        {"record_id": make_record_id("api", "a1"), "source": "api",
         "payload": {"station": "X1"}},
    ]
    first = save_to_warehouse(csv_records, engine=engine)
    assert first["inserted"] == 2
    assert save_to_warehouse(csv_records, engine=engine)["unchanged"] == 2  # idempotent

    csv_records[0]["N"] = 51
    assert save_to_warehouse(csv_records, engine=engine)["updated"] == 1
    assert "batch1.csv" in wh_row(engine, "csv-1")["payload_json"]

    # database full load must not touch other sources' rows
    result = run_full_load(engine)
    assert result["deleted"] == 0
    assert wh_row(engine, "csv-1")["deleted_at"] is None
    assert wh_count(engine) == NUM_TEST_ROWS + 2

    with pytest.raises(ValueError):
        save_to_warehouse([{"source": "csv"}], engine=engine)  # missing record_id


def test_deleted_record_can_come_back(env):
    engine = env["engine"]
    run_full_load(engine)
    soft_delete_soil_record(engine, 7)
    run_incremental_load(engine)
    with engine.begin() as conn:
        conn.execute(text("UPDATE soil_tests SET deleted_at = NULL WHERE id = 7"))
    assert run_incremental_load(engine)["updated"] == 1
    assert wh_row(engine, "database-7")["deleted_at"] is None


def test_original_csv_is_not_modified(env):
    before = hashlib.md5(env["csv"].read_bytes()).hexdigest()
    run_full_load(env["engine"])
    add_soil_record(env["engine"], {"N": 1})
    run_incremental_load(env["engine"])
    assert hashlib.md5(env["csv"].read_bytes()).hexdigest() == before


def test_loading_csv_twice_does_not_duplicate_source(env):
    assert load_csv_into_source(env["csv"], env["engine"]) == 0
    assert scalar(env["engine"], "SELECT COUNT(*) FROM soil_tests") == NUM_TEST_ROWS
