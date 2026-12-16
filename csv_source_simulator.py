"""Plays the role of the CSV *source system* so you can run the assignment's demo sequence.

    python csv_source_simulator.py prepare              # split Kaggle train CSV into monthly files
    python csv_source_simulator.py prepare --synthetic  # no Kaggle file? generate look-alike data
    python csv_source_simulator.py deliver --day 1      # drop Day-1 files into landing_zone/csv
    python csv_source_simulator.py deliver --day 2      # Day-2 files arrive
    python csv_source_simulator.py resend               # re-send an already delivered file with FIXED rows
    python csv_source_simulator.py resend --drop-rows 2 --add-dupes
"""
import argparse
import shutil
from pathlib import Path

import numpy as np
import pandas as pd

from config import CSV_SOURCE_DIR, LANDING_CSV_DIR, TRAIN_CSV
from validation import LIMITS, WEATHER_COLS


def make_synthetic_train(path, start="2013-01-01", end="2017-01-01", seed=42):
    """Look-alike of DailyDelhiClimateTrain.csv, including the real data's impossible outliers."""
    rng = np.random.default_rng(seed)
    dates = pd.date_range(start, end)
    n, doy = len(dates), dates.dayofyear.values
    df = pd.DataFrame({
        "date": dates.strftime("%Y-%m-%d"),
        "meantemp": 25 + 8 * np.sin((doy - 110) / 365 * 2 * np.pi) + rng.normal(0, 1.5, n),
        "humidity": np.clip(60 + 25 * np.sin((doy - 200) / 365 * 2 * np.pi) + rng.normal(0, 8, n), 5, 100),
        "wind_speed": np.abs(6 + rng.normal(0, 3, n)),
        "meanpressure": 1008 + 6 * np.sin((doy - 20) / 365 * 2 * np.pi) + rng.normal(0, 2, n),
    }).round(4)
    for idx, col, val in [(40, "meanpressure", 7679.3333), (70, "meanpressure", -3.0417), (100, "wind_speed", -5.0)]:
        if idx < n:
            df.loc[idx, col] = val
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)
    return path


def split_into_files(train_csv=TRAIN_CSV, out_dir=CSV_SOURCE_DIR, granularity="month"):
    df = pd.read_csv(train_csv, dtype=str)
    df.columns = [c.strip().lower() for c in df.columns]
    dt = pd.to_datetime(df["date"])
    df["date"] = dt.dt.strftime("%Y-%m-%d")
    key = dt.dt.strftime("%Y-%m" if granularity == "month" else "%Y-%m-%d")
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("weather_*.csv"):
        old.unlink()
    for k, part in df.groupby(key):
        part.to_csv(out_dir / f"weather_{k}.csv", index=False)
    return sorted(out_dir.glob("weather_*.csv"))


def _day_split(source_dir):
    files = sorted(Path(source_dir).glob("*.csv"), key=lambda p: p.name)
    n2 = max(2, round(len(files) * 0.06))
    return files[:-n2], files[-n2:]


def deliver(day, source_dir=CSV_SOURCE_DIR, landing_dir=LANDING_CSV_DIR):
    """Copy files into the landing zone. Day 1 = most files, Day 2 = the newest few."""
    day1, day2 = _day_split(source_dir)
    todo = day1 if day == 1 else day2
    Path(landing_dir).mkdir(parents=True, exist_ok=True)
    for f in todo:
        shutil.copy2(f, Path(landing_dir) / f.name)
    return [f.name for f in todo]


def resend(file_name=None, drop_rows=0, add_dupes=False, landing_dir=LANDING_CSV_DIR):
    """Overwrite a delivered file with a corrected version (same name, new content)."""
    from csv_ingestion import read_csv_file
    landing_dir = Path(landing_dir)
    if file_name is None:  # pick the first delivered file that contains rejected (impossible) rows
        for f in sorted(landing_dir.glob("*.csv")):
            rows, _ = read_csv_file(f)
            if any(not r["is_valid"] for r in rows):
                file_name = f.name
                break
        else:
            file_name = sorted(landing_dir.glob("*.csv"))[0].name
    path = landing_dir / file_name
    df = pd.read_csv(path, dtype=str)
    num = df[WEATHER_COLS].apply(pd.to_numeric, errors="coerce")
    changes = []
    for c in WEATHER_COLS:
        lo, hi = LIMITS[c]
        good = num[c].between(lo, hi)
        med = num[c][good].median()
        for i in df.index[~good]:  # fix impossible / missing values with the file's median
            df.at[i, c] = f"{med:.4f}"
            changes.append(f"{df.at[i, 'date']}: {c} fixed -> {med:.4f}")
    fixed = df[WEATHER_COLS].apply(pd.to_numeric, errors="coerce")
    ok = list(fixed.index)
    if ok:  # plus one ordinary correction
        i = ok[-1]
        df.at[i, "meantemp"] = f"{float(df.at[i, 'meantemp']) + 0.5:.4f}"
        changes.append(f"{df.at[i, 'date']}: meantemp corrected +0.5")
    if drop_rows:
        dropped = df.tail(drop_rows)["date"].tolist()
        df = df.iloc[:-drop_rows]
        changes.append(f"dropped rows {dropped}")
    if add_dupes:
        df = pd.concat([df, df.head(1)], ignore_index=True)
        changes.append("appended a duplicate of the first row")
    df.to_csv(path, index=False)
    return file_name, changes


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--synthetic", action="store_true")
    p.add_argument("--granularity", choices=["month", "day"], default="month")
    d = sub.add_parser("deliver")
    d.add_argument("--day", type=int, choices=[1, 2], required=True)
    r = sub.add_parser("resend")
    r.add_argument("--file")
    r.add_argument("--drop-rows", type=int, default=0)
    r.add_argument("--add-dupes", action="store_true")
    a = ap.parse_args()
    if a.cmd == "prepare":
        if a.synthetic or not TRAIN_CSV.exists():
            if not a.synthetic:
                print(f"{TRAIN_CSV} not found -> generating synthetic data instead")
            make_synthetic_train(TRAIN_CSV)
        files = split_into_files(granularity=a.granularity)
        print(f"Created {len(files)} source files in {CSV_SOURCE_DIR}")
    elif a.cmd == "deliver":
        print(f"Delivered Day {a.day}: {deliver(a.day)}")
    else:
        name, changes = resend(a.file, a.drop_rows, a.add_dupes)
        print(f"Re-sent {name}:")
        for c in changes:
            print("  -", c)


if __name__ == "__main__":
    main()
