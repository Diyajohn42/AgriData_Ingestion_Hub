"""
dashboard.py  (Member 3)

Simple Streamlit dashboard for the AgriData warehouse.
Run with:  streamlit run dashboard.py
"""

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import (
    DEFAULT_CSV_PATH, SOURCE_TABLE, get_engine, init_db, load_csv_into_source,
    soft_delete_soil_record, update_soil_record,
)
from db_ingestion import DEFAULT_LOOKBACK_MINUTES, run_full_load, run_incremental_load

st.set_page_config(page_title="AgriData Ingestion Hub", layout="wide")
st.title("AgriData Ingestion Hub - Warehouse Dashboard")

engine = init_db(get_engine())


def query(sql, **params):
    """Run a SELECT and return a pandas DataFrame."""
    with engine.connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)


# ---------------------------------------------------------------- sidebar
st.sidebar.header("Settings")
lookback = st.sidebar.number_input(
    "Incremental lookback window (minutes)", min_value=0, max_value=100000,
    value=DEFAULT_LOOKBACK_MINUTES,
    help="Rows changed up to this many minutes before the last watermark are re-checked.",
)

source_rows = query(f"SELECT COUNT(*) AS n FROM {SOURCE_TABLE}")["n"][0]
if source_rows == 0:
    st.sidebar.warning("Source table is empty.")
    if DEFAULT_CSV_PATH.exists():
        if st.sidebar.button("Load Crop Recommendation CSV into source DB"):
            loaded = load_csv_into_source(DEFAULT_CSV_PATH, engine)
            st.sidebar.success(f"Loaded {loaded} rows.")
            st.rerun()
    else:
        st.sidebar.info("Put the dataset at: data/Crop_recommendation.csv")
else:
    st.sidebar.write(f"Source rows (soil_tests): **{source_rows}**")

with st.sidebar.expander("Practice tools: change the source data"):
    st.caption("Change source rows, then run an incremental load to see the counts change.")
    practice_id = st.number_input("Source row id", min_value=1, value=1, step=1)
    new_rainfall = st.number_input("New rainfall value", value=100.0)
    if st.button("Update rainfall of this row"):
        changed = update_soil_record(engine, int(practice_id), {"rainfall": new_rainfall})
        st.write("Updated." if changed else "No row with that id.")
    if st.button("Soft delete this row"):
        changed = soft_delete_soil_record(engine, int(practice_id))
        st.write("Soft deleted." if changed else "No live row with that id.")

# ---------------------------------------------------------------- buttons
st.subheader("Run ingestion")
col_a, col_b = st.columns(2)
result = None
if col_a.button("Run FULL load", type="primary"):
    with st.spinner("Running full load..."):
        result = run_full_load(engine)
if col_b.button("Run INCREMENTAL load"):
    with st.spinner("Running incremental load..."):
        result = run_incremental_load(engine, lookback_minutes=int(lookback))

if result:
    if result["status"] == "SUCCESS":
        st.success(
            f"Run {result['run_id']} finished. Inserted: {result['inserted']}, "
            f"Updated: {result['updated']}, Deleted: {result['deleted']}, "
            f"Unchanged: {result['unchanged']}"
        )
    else:
        st.error(f"Run {result['run_id']} FAILED and was rolled back: {result['error']}")

# ---------------------------------------------------------------- numbers
st.subheader("Warehouse summary")
totals = query(
    "SELECT COUNT(*) AS total, "
    "COALESCE(SUM(CASE WHEN deleted_at IS NULL THEN 1 ELSE 0 END), 0) AS active "
    "FROM warehouse_records"
)
last_ok = query(
    "SELECT run_id, records_inserted, records_updated, records_deleted "
    "FROM pipeline_runs WHERE status = 'SUCCESS' ORDER BY run_id DESC LIMIT 1"
)

m1, m2 = st.columns(2)
m1.metric("Total records in warehouse", int(totals["total"][0]))
m2.metric("Active (not deleted) records", int(totals["active"][0]))

if last_ok.empty:
    st.info("No successful run yet. Click a load button above.")
else:
    st.caption(f"Changes in the last successful run (run id {int(last_ok['run_id'][0])}):")
    c1, c2, c3 = st.columns(3)
    c1.metric("Newly inserted", int(last_ok["records_inserted"][0]))
    c2.metric("Updated", int(last_ok["records_updated"][0]))
    c3.metric("Deleted (soft)", int(last_ok["records_deleted"][0]))

# ---------------------------------------------------------------- charts
st.subheader("Records per source")
by_source = query(
    "SELECT source, COUNT(*) AS records FROM warehouse_records GROUP BY source ORDER BY source"
)
if by_source.empty:
    st.write("Warehouse is empty.")
else:
    left, right = st.columns([1, 2])
    left.dataframe(by_source, hide_index=True)
    right.bar_chart(by_source.set_index("source"))

# ---------------------------------------------------------------- run history
st.subheader("Ingestion run history")
history = query(
    "SELECT run_id, source_name, run_type, status, start_time, end_time, records_read, "
    "records_inserted, records_updated, records_deleted FROM pipeline_runs "
    "ORDER BY run_id DESC LIMIT 50"
)
if history.empty:
    st.write("No runs yet.")
else:
    st.dataframe(history, hide_index=True)
    chart_data = history.sort_values("run_id").set_index("run_id")[
        ["records_inserted", "records_updated", "records_deleted"]
    ]
    st.caption("Inserted / updated / deleted per run")
    st.bar_chart(chart_data)

# ---------------------------------------------------------------- errors
st.subheader("Errors and failures")
errors = query(
    "SELECT run_id, source_name, run_type, start_time, end_time, error_message "
    "FROM pipeline_runs WHERE status = 'FAILED' ORDER BY run_id DESC LIMIT 20"
)
if errors.empty:
    st.success("No failed runs.")
else:
    st.dataframe(errors, hide_index=True)

# ---------------------------------------------------------------- warehouse table
st.subheader("Warehouse records")
f1, f2, f3 = st.columns(3)
sources = ["All"] + query("SELECT DISTINCT source FROM warehouse_records ORDER BY source")["source"].tolist()
chosen_source = f1.selectbox("Source", sources)
show_deleted = f2.checkbox("Include soft-deleted records", value=True)
limit = f3.number_input("Max rows to show", min_value=10, max_value=10000, value=200, step=50)

sql = "SELECT * FROM warehouse_records WHERE 1 = 1"
params = {"limit": int(limit)}
if chosen_source != "All":
    sql += " AND source = :source"
    params["source"] = chosen_source
if not show_deleted:
    sql += " AND deleted_at IS NULL"
sql += " ORDER BY updated_at DESC, record_id LIMIT :limit"
st.dataframe(query(sql, **params), hide_index=True)
