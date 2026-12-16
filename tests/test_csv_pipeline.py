"""Member 1 test-suite.  Run from the project root:   python -m unittest discover -s tests -v"""
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import csv_ingestion  # noqa: E402
import csv_source_simulator as sim  # noqa: E402
import verify_full_vs_incremental as verify  # noqa: E402
from conflict_resolution import build_row, init_weather_tables, resolve_dates, stage_rows  # noqa: E402
from config import get_connection  # noqa: E402


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.db = str(self.tmp / "wh.db")
        self.src, self.land = self.tmp / "src", self.tmp / "land"
        train = sim.make_synthetic_train(self.tmp / "train.csv", "2015-01-01", "2016-12-31")
        sim.split_into_files(train, self.src)
        self.n2 = len(sim._day_split(self.src)[1])

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def deliver(self, day):
        return sim.deliver(day, self.src, self.land)

    def run_csv(self, mode="incremental", **kw):
        return csv_ingestion.run(mode, self.db, self.land, verbose=False, **kw)

    def q(self, sql, *args):
        conn = get_connection(self.db)
        try:
            return [tuple(r) for r in conn.execute(sql, args)]
        finally:
            conn.close()

    def active(self):
        return self.q("SELECT event_date, source, meantemp, humidity, wind_speed, meanpressure "
                      "FROM weather_daily WHERE deleted_at IS NULL ORDER BY event_date")

    def assertMatchesFreshFullLoad(self):
        ok, a, b = verify.compare(self.db, self.land, verbose=False)
        self.assertTrue(ok, f"warehouse != fresh full load: {a[:3]} / {b[:3]}")


class TestCsvPipeline(Base):
    def test_01_full_load_rejects_impossible_values(self):
        self.deliver(1)
        r = self.run_csv("full")
        self.assertEqual(r["status"], "SUCCESS")
        self.assertEqual(r["rows_rejected"], 3)               # 2 pressures + 1 negative wind
        dates = {x[0] for x in self.active()}
        self.assertNotIn("2015-02-10", dates)                 # index 40 had pressure 7679
        self.assertEqual(len(dates), r["rows_read"] - 3)

    def test_02_incremental_rerun_changes_nothing(self):
        self.deliver(1)
        self.run_csv("full")
        before = self.q("SELECT * FROM weather_daily ORDER BY event_date")
        r = self.run_csv("incremental")
        self.assertEqual((r["files_processed"], r["wh_inserted"], r["wh_updated"], r["wh_deleted"]), (0, 0, 0, 0))
        self.assertEqual(before, self.q("SELECT * FROM weather_daily ORDER BY event_date"))  # even updated_at
        self.run_csv("full")  # a repeated FULL load is idempotent too
        self.assertEqual(before, self.q("SELECT * FROM weather_daily ORDER BY event_date"))

    def test_03_day2_new_files(self):
        self.deliver(1)
        self.run_csv("full")
        n = len(self.active())
        self.deliver(2)
        r = self.run_csv("incremental")
        self.assertEqual(r["files_processed"], self.n2)
        self.assertGreater(len(self.active()), n)
        self.assertMatchesFreshFullLoad()

    def test_04_file_resent_with_fixed_rows(self):
        self.deliver(1)
        self.run_csv("full")
        name, _ = sim.resend(landing_dir=self.land)
        r = self.run_csv("incremental")
        self.assertEqual(r["files_processed"], 1)
        self.assertGreaterEqual(r["rows_updated"], 2)
        self.assertEqual(self.q("SELECT COUNT(*) FROM weather_source_rows WHERE source_file=? AND is_valid=0", name)[0][0], 0)
        self.assertEqual(self.q("SELECT COUNT(*) FROM (SELECT event_date FROM weather_daily GROUP BY event_date HAVING COUNT(*)>1)")[0][0], 0)
        self.assertEqual(self.q("SELECT COUNT(*) FROM file_manifest WHERE file_name=? AND status='PROCESSED'", name)[0][0], 1)
        self.assertEqual(self.q("SELECT COUNT(*) FROM file_manifest WHERE file_name=? AND status='SUPERSEDED'", name)[0][0], 1)
        self.assertMatchesFreshFullLoad()

    def test_05_resend_with_missing_rows_soft_deletes(self):
        self.deliver(1)
        self.run_csv("full")
        name, _ = sim.resend("weather_2016-03.csv", drop_rows=2, landing_dir=self.land)
        r = self.run_csv("incremental")
        self.assertEqual(r["rows_deleted"], 2)
        self.assertEqual(r["wh_deleted"], 2)
        self.assertEqual(len(self.q("SELECT 1 FROM weather_daily WHERE deleted_at IS NOT NULL")), 2)  # soft, not hard
        self.assertMatchesFreshFullLoad()

    def test_06_duplicate_rows_inside_a_file(self):
        self.deliver(1)
        self.run_csv("full")
        sim.resend("weather_2016-03.csv", add_dupes=True, landing_dir=self.land)
        r = self.run_csv("incremental")
        self.assertEqual(r["rows_duplicates"], 1)
        self.assertMatchesFreshFullLoad()

    def test_07_same_content_under_new_name_is_harmless(self):
        self.deliver(1)
        self.run_csv("full")
        shutil.copy(self.land / "weather_2016-03.csv", self.land / "weather_2016-03_copy.csv")
        self.run_csv("incremental")
        self.assertMatchesFreshFullLoad()

    def test_08_crash_midway_then_rerun(self):
        self.deliver(1)
        self.deliver(2)
        with self.assertRaises(csv_ingestion.SimulatedCrash):
            self.run_csv("incremental", crash_during_file=5)
        self.assertEqual(self.q("SELECT status FROM pipeline_runs")[0][0], "RUNNING")
        self.assertEqual(self.q("SELECT COUNT(*) FROM file_manifest WHERE status='PROCESSED'")[0][0], 4)  # 5th rolled back
        r = self.run_csv("incremental")
        self.assertEqual(r["status"], "SUCCESS")
        self.assertEqual(self.q("SELECT status FROM pipeline_runs ORDER BY run_id")[0][0], "ABANDONED")
        self.assertEqual(r["files_skipped"], 4)
        self.assertMatchesFreshFullLoad()

    def test_09_crash_during_full_load_rolls_back_everything(self):
        self.deliver(1)
        with self.assertRaises(csv_ingestion.SimulatedCrash):
            self.run_csv("full", crash_during_file=3)
        self.assertEqual(self.q("SELECT COUNT(*) FROM weather_daily")[0][0], 0)
        self.run_csv("full")
        self.assertGreater(len(self.active()), 600)

    def test_10_hard_kill_in_subprocess(self):
        self.deliver(1)
        cmd = [sys.executable, str(ROOT / "csv_ingestion.py"), "--mode", "incremental", "--db", self.db,
               "--landing", str(self.land), "--crash-during-file", "4", "--hard-crash"]
        p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(p.returncode, 1)
        r = self.run_csv("incremental")
        self.assertEqual(r["status"], "SUCCESS")
        self.assertMatchesFreshFullLoad()

    def test_11_bad_file_does_not_stop_the_others(self):
        self.deliver(1)
        (self.land / "weather_2099-01.csv").write_text("foo,bar\n1,2\n")
        r = self.run_csv("incremental")
        self.assertEqual((r["status"], r["files_failed"]), ("PARTIAL", 1))
        self.assertGreater(len(self.active()), 600)
        self.assertEqual(self.q("SELECT error_type FROM pipeline_errors")[0][0], "SchemaError")

    def test_12_csv_beats_api_but_only_if_valid(self):
        self.deliver(1)
        self.run_csv("full")
        d = "2016-06-15"
        csv_row = self.q("SELECT meantemp FROM weather_daily WHERE event_date=?", d)[0][0]
        conn = get_connection(self.db)
        init_weather_tables(conn)
        api = lambda t, p=1000.0: build_row(d, dict(meantemp=t, humidity=50, wind_speed=5, meanpressure=p))
        conn.execute("BEGIN")
        st = stage_rows(conn, [api(11.0)], "API", "api", None, "2026-01-01T00:00:00Z", replace_file=False)
        resolve_dates(conn, st["affected"], "2026-01-01T00:00:00Z")
        conn.execute("COMMIT")
        conn.close()
        self.assertEqual(self.q("SELECT source, meantemp FROM weather_daily WHERE event_date=?", d), [("CSV", csv_row)])
        # the date is missing from CSV -> the API value is used
        sim.resend("weather_2016-06.csv", landing_dir=self.land)
        df = Path(self.land / "weather_2016-06.csv")
        lines = [l for l in df.read_text().splitlines() if not l.startswith(d)]
        df.write_text("\n".join(lines) + "\n")
        self.run_csv("incremental")
        self.assertEqual(self.q("SELECT source, meantemp FROM weather_daily WHERE event_date=?", d), [("API", 11.0)])
        # CSV rows that are impossible lose even though CSV is preferred (reject first, then prefer CSV)
        self.assertEqual(self.q("SELECT COUNT(*) FROM weather_daily WHERE event_date='2015-02-10'")[0][0], 0)

    def test_13_full_demo_sequence_ends_equal_to_fresh_full_load(self):
        self.deliver(1); self.run_csv("full")                         # Day 1 full load
        self.run_csv("incremental")                                   # incremental rerun
        self.deliver(2); self.run_csv("incremental")                  # Day 2 new data
        sim.resend("weather_2015-05.csv", drop_rows=1, landing_dir=self.land)  # correction + deletion + re-sent file
        self.run_csv("incremental")
        with self.assertRaises(csv_ingestion.SimulatedCrash):         # crash ...
            sim.resend("weather_2015-07.csv", landing_dir=self.land)
            self.run_csv("incremental", crash_during_file=1)
        self.run_csv("incremental")                                   # ... and rerun
        self.assertMatchesFreshFullLoad()
        self.assertEqual(self.q("SELECT COUNT(*) FROM pipeline_runs WHERE status='RUNNING'")[0][0], 0)


if __name__ == "__main__":
    unittest.main()
