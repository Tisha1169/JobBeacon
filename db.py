"""SQLite state manager for JobBeacon.

All persistent state lives in a single SQLite file.
DB_PATH env var overrides the default location.
In Docker: mount a volume at /data and set DB_PATH=/data/jobbeacon.db
Locally:   defaults to ./jobbeacon.db (same directory as this file)
"""
import json
import os
import sqlite3
from pathlib import Path

DB_PATH = os.environ.get("DB_PATH", str(Path(__file__).parent / "jobbeacon.db"))

_SCHEMA = """
CREATE TABLE IF NOT EXISTS seen_jobs (
    uid                TEXT PRIMARY KEY,
    company            TEXT NOT NULL,
    title              TEXT,
    location           TEXT,
    url                TEXT,
    source             TEXT,
    source_posted_at   TEXT,
    first_seen_at      TEXT NOT NULL,
    alerted_at         TEXT,
    match_score        REAL,
    match_priority     TEXT,
    match_stage        INTEGER,
    match_reason       TEXT,
    profile            TEXT DEFAULT 'tisha'
);

CREATE TABLE IF NOT EXISTS health (
    company                TEXT PRIMARY KEY,
    last_success           TEXT,
    last_error             TEXT,
    consecutive_failures   INTEGER DEFAULT 0,
    last_warning_sent      TEXT
);

CREATE TABLE IF NOT EXISTS run_log (
    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
    run_started_at       TEXT NOT NULL,
    run_duration_secs    REAL,
    trigger              TEXT,
    ai_active            INTEGER,
    enrich_calls_used    INTEGER,
    new_alerts           INTEGER,
    total_tracked        INTEGER,
    per_company          TEXT,
    created_at           TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS ai_failures (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    uid        TEXT,
    company    TEXT,
    title      TEXT,
    failed_at  TEXT
);
"""


def _conn():
    c = sqlite3.connect(DB_PATH, check_same_thread=False)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    return c


def init():
    """Create tables if they don't exist. Call once at startup."""
    with _conn() as c:
        c.executescript(_SCHEMA)


def is_seen(uid: str) -> bool:
    with _conn() as c:
        return c.execute("SELECT 1 FROM seen_jobs WHERE uid=?", (uid,)).fetchone() is not None


def record_job(job: dict, run_iso: str, alerted_at: str | None = None, match: dict | None = None):
    """Insert a job into seen_jobs. Silently ignores duplicates (IGNORE)."""
    m = match or {}
    source_ts = job.get("created_at") or job.get("posted_date") or None
    with _conn() as c:
        c.execute("""
            INSERT OR IGNORE INTO seen_jobs
            (uid, company, title, location, url, source, source_posted_at,
             first_seen_at, alerted_at, match_score, match_priority, match_stage, match_reason)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            job["uid"],
            job.get("company", ""),
            job.get("title", ""),
            job.get("location", ""),
            job.get("application_url", ""),
            job.get("ats", ""),
            source_ts,
            run_iso,
            alerted_at,
            m.get("score"),
            m.get("priority"),
            m.get("stage"),
            (m.get("reason") or "")[:500],
        ))


def get_health(company: str) -> dict:
    with _conn() as c:
        row = c.execute("SELECT * FROM health WHERE company=?", (company,)).fetchone()
        if row:
            return dict(row)
    return {
        "company": company, "last_success": None, "last_error": None,
        "consecutive_failures": 0, "last_warning_sent": None,
    }


def set_health(company: str, data: dict):
    with _conn() as c:
        c.execute("""
            INSERT OR REPLACE INTO health
            (company, last_success, last_error, consecutive_failures, last_warning_sent)
            VALUES (?,?,?,?,?)
        """, (
            company,
            data.get("last_success"),
            data.get("last_error"),
            data.get("consecutive_failures", 0),
            data.get("last_warning_sent"),
        ))


def append_run_log(entry: dict):
    with _conn() as c:
        c.execute("""
            INSERT INTO run_log
            (run_started_at, run_duration_secs, trigger, ai_active,
             enrich_calls_used, new_alerts, total_tracked, per_company)
            VALUES (?,?,?,?,?,?,?,?)
        """, (
            entry["run_started_at"],
            entry.get("run_duration_secs"),
            entry.get("trigger"),
            1 if entry.get("ai_active") else 0,
            entry.get("enrich_calls_used", 0),
            entry.get("new_alerts", 0),
            entry.get("total_tracked", 0),
            json.dumps(entry.get("per_company", {})),
        ))
        # Keep last 500 entries
        c.execute("""
            DELETE FROM run_log WHERE id NOT IN
            (SELECT id FROM run_log ORDER BY id DESC LIMIT 500)
        """)


def append_ai_failure(uid: str, company: str, title: str, failed_at: str):
    with _conn() as c:
        c.execute(
            "INSERT INTO ai_failures (uid, company, title, failed_at) VALUES (?,?,?,?)",
            (uid, company, title, failed_at),
        )
        c.execute("""
            DELETE FROM ai_failures WHERE id NOT IN
            (SELECT id FROM ai_failures ORDER BY id DESC LIMIT 200)
        """)


def total_tracked() -> int:
    with _conn() as c:
        return c.execute("SELECT COUNT(*) FROM seen_jobs").fetchone()[0]
