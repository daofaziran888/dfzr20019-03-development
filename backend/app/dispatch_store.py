"""Shared durable store for the hand-off queue and third-party receipt checks.

The dispatch queue and the receipt-verification work items live in the same
SQLite database.  A receipt confirmation, the claim state of a resend and the
verification ticket handed to the retry queue are therefore changed in one
transaction.

Two job kinds are used:

* ``J5`` – the original report send.  Its result may be unknown when the
  external request was interrupted.  Such a job is verified against the
  original request and is never re-sent by the queue.
* ``J6`` – a resend.  An unclaimed J6 is suppressed as soon as a receipt
  confirmation or receipt-verification ticket arrives, because the retry
  queue owns the follow-up from that point on.
"""

from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time


JOB_COLUMNS = [
    ("kind", "TEXT NOT NULL DEFAULT 'J5'"),
    ("platform", "TEXT NOT NULL DEFAULT ''"),
    ("batch", "TEXT NOT NULL DEFAULT ''"),
    ("case_id", "INTEGER"),
    ("parent_id", "INTEGER"),
    ("outbound", "INTEGER"),
    ("outcome", "TEXT"),
    ("detail", "TEXT"),
    ("needs_investigation", "INTEGER NOT NULL DEFAULT 0"),
    ("suppressed", "INTEGER NOT NULL DEFAULT 0"),
    ("created", "REAL"),
    ("updated", "REAL"),
]


def _job_table_sql() -> str:
    return (
        "CREATE TABLE IF NOT EXISTS deliveries ("
        "id INTEGER PRIMARY KEY, "
        "reference TEXT UNIQUE NOT NULL, "
        "message TEXT NOT NULL, "
        "worker TEXT, "
        "token TEXT, "
        "expires REAL, "
        "done INTEGER NOT NULL DEFAULT 0, "
        + ", ".join(f"{name} {definition}" for (name, definition) in JOB_COLUMNS)
        + ")"
    )


TABLES = [
    """CREATE TABLE IF NOT EXISTS delivery_cases (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        reference TEXT UNIQUE NOT NULL,
        platform TEXT NOT NULL DEFAULT '',
        batch TEXT NOT NULL DEFAULT '',
        message TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT '待发送',
        created REAL NOT NULL,
        deadline REAL,
        closed_at REAL,
        receipt_confirmed INTEGER NOT NULL DEFAULT 0,
        receipt_ok INTEGER,
        no_resend INTEGER NOT NULL DEFAULT 0,
        result TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS third_party_receipts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        case_id INTEGER,
        platform TEXT NOT NULL,
        batch TEXT NOT NULL,
        confirmation_no TEXT NOT NULL,
        content TEXT NOT NULL,
        content_hash TEXT NOT NULL,
        outcome TEXT,
        status TEXT NOT NULL DEFAULT '待核对',
        received REAL NOT NULL,
        created REAL NOT NULL,
        UNIQUE(platform, batch, confirmation_no, content_hash)
    )""",
    """CREATE TABLE IF NOT EXISTS receipt_verifications (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        case_id INTEGER,
        platform TEXT NOT NULL,
        batch TEXT NOT NULL,
        confirmation_no TEXT NOT NULL,
        content TEXT NOT NULL,
        content_hash TEXT NOT NULL,
        decision TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT '已核对',
        conflict TEXT,
        created REAL NOT NULL,
        updated REAL,
        retry_entry_id INTEGER,
        UNIQUE(platform, batch, confirmation_no)
    )""",
    """CREATE TABLE IF NOT EXISTS receipt_checks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        case_id INTEGER,
        platform TEXT NOT NULL DEFAULT '',
        batch TEXT NOT NULL DEFAULT '',
        kind TEXT NOT NULL,
        reason TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT '待领取',
        worker TEXT,
        token TEXT,
        expires REAL,
        original_job_id INTEGER,
        original_worker TEXT,
        original_token TEXT,
        created REAL NOT NULL,
        returned REAL,
        result TEXT,
        outbound INTEGER,
        decision TEXT,
        retry_entry_id INTEGER,
        handed_retry INTEGER NOT NULL DEFAULT 0
    )""",
    """CREATE TABLE IF NOT EXISTS retry_entries (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        case_id INTEGER,
        verification_id INTEGER,
        reference TEXT NOT NULL,
        reason TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT '已接收核对单',
        created REAL NOT NULL,
        UNIQUE(case_id, verification_id)
    )""",
    "CREATE INDEX IF NOT EXISTS ix_receipts_key "
    "ON third_party_receipts(platform, batch, confirmation_no)",
    "CREATE INDEX IF NOT EXISTS ix_verification_key "
    "ON receipt_verifications(platform, batch, confirmation_no)",
    "CREATE INDEX IF NOT EXISTS ix_checks_key "
    "ON receipt_checks(platform, batch, status)",
]


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def _ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute(_job_table_sql())
    existing = _columns(conn, "deliveries")
    for (name, definition) in JOB_COLUMNS:
        if name not in existing:
            conn.execute(f"ALTER TABLE deliveries ADD COLUMN {name} {definition}")
    for statement in TABLES:
        conn.execute(statement)


@contextmanager
def database():
    """Open the shared database and hold one immediate write transaction."""
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            _ensure_schema(conn)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def default_timeout_seconds() -> float:
    """Receipt deadline used when a case does not state its own SLA."""
    try:
        return max(0.0, float(os.environ.get("RECEIPT_TIMEOUT_SECONDS", "300")))
    except ValueError:
        return 300.0


def normalized(value: object) -> str:
    """Comparison key for platform and batch names (case/width insensitive)."""
    return " ".join(str(value or "").split()).casefold()
