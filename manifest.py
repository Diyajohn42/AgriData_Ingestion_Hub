"""File manifest: decides which landed CSV files are NEW / MODIFIED / UNCHANGED.

Identity of a file version = (file name, SHA-256 of its content).
  * same name + same hash, PROCESSED   -> UNCHANGED  (skip: re-delivery is harmless)
  * same name + different hash         -> MODIFIED   (file re-sent with fixed rows: reprocess)
  * name never seen                    -> NEW
  * same name + same hash, FAILED      -> RETRY      (failed last time, try again)
Marking a file PROCESSED happens in the SAME transaction as its data, so a crash
can never leave a file marked done whose rows were not loaded.
"""
import hashlib
from dataclasses import dataclass
from pathlib import Path

from config import utc_now


@dataclass
class FileInfo:
    name: str
    path: Path
    sha256: str
    size: int


def sha256_of(path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def scan_directory(directory) -> list:
    """All *.csv files in the landing folder, sorted by name (deterministic order)."""
    files = []
    for p in sorted(Path(directory).glob("*.csv"), key=lambda x: x.name):
        files.append(FileInfo(p.name, p, sha256_of(p), p.stat().st_size))
    return files


def classify(conn, source, info: FileInfo) -> str:
    exact = conn.execute(
        "SELECT status FROM file_manifest WHERE source=? AND file_name=? AND sha256=?",
        (source, info.name, info.sha256)).fetchone()
    if exact and exact["status"] == "PROCESSED":
        return "UNCHANGED"
    if exact and exact["status"] == "FAILED":
        return "RETRY"
    seen = conn.execute(
        "SELECT 1 FROM file_manifest WHERE source=? AND file_name=? LIMIT 1", (source, info.name)).fetchone()
    return "MODIFIED" if seen else "NEW"


def mark_processed(conn, source, info: FileInfo, run_id, row_count, now=None):
    now = now or utc_now()
    conn.execute("UPDATE file_manifest SET status='SUPERSEDED' "
                 "WHERE source=? AND file_name=? AND status='PROCESSED'", (source, info.name))
    conn.execute(
        "INSERT INTO file_manifest (source,file_name,sha256,size_bytes,row_count,status,first_seen_at,processed_at,run_id) "
        "VALUES (?,?,?,?,?,'PROCESSED',?,?,?) "
        "ON CONFLICT(source,file_name,sha256) DO UPDATE SET status='PROCESSED', row_count=excluded.row_count, "
        "processed_at=excluded.processed_at, run_id=excluded.run_id, error_message=NULL",
        (source, info.name, info.sha256, info.size, row_count, now, now, run_id))


def mark_failed(conn, source, info: FileInfo, run_id, error, now=None):
    now = now or utc_now()
    conn.execute(
        "INSERT INTO file_manifest (source,file_name,sha256,size_bytes,status,first_seen_at,run_id,error_message) "
        "VALUES (?,?,?,?,'FAILED',?,?,?) "
        "ON CONFLICT(source,file_name,sha256) DO UPDATE SET status='FAILED', run_id=excluded.run_id, "
        "error_message=excluded.error_message",
        (source, info.name, info.sha256, info.size, now, run_id, str(error)[:1000]))


def supersede_all(conn, source):
    """Full load: forget previous processing; files get re-marked PROCESSED as they load."""
    conn.execute("UPDATE file_manifest SET status='SUPERSEDED' WHERE source=? AND status='PROCESSED'", (source,))
