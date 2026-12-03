"""SQLite-backed, crash-safe storage for the handoff ledger.

Every writer opens its own connection with WAL journaling and a busy timeout;
short ``BEGIN IMMEDIATE`` transactions are the only concurrency primitive.
Nothing is cached in-process, so a terminal that is killed and replaced can
read the exact state the previous terminal left behind.
"""
from __future__ import annotations

import contextlib
import os
import sqlite3
import threading
from typing import Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS terminals (
    name       TEXT PRIMARY KEY,
    pid        INTEGER NOT NULL,
    started_at TEXT NOT NULL,
    last_seen  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS attempts (
    id          TEXT PRIMARY KEY,
    batch       TEXT NOT NULL,
    command     TEXT NOT NULL,
    host        TEXT NOT NULL,
    cwd         TEXT NOT NULL DEFAULT '',
    notes       TEXT NOT NULL DEFAULT '',
    order_no    INTEGER NOT NULL,
    status      TEXT NOT NULL,
    owner       TEXT,
    claimed_at  TEXT,
    lease_until TEXT,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    revision    INTEGER NOT NULL DEFAULT 0,
    unit_id     TEXT,
    requires_host INTEGER NOT NULL DEFAULT 1,
    lock_seq    INTEGER NOT NULL DEFAULT 0,
    confirm_seq INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS batches (
    name       TEXT PRIMARY KEY,
    mode       TEXT NOT NULL,
    lease_ms   INTEGER NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS units (
    id          TEXT PRIMARY KEY,
    batch       TEXT NOT NULL,
    host        TEXT,
    kind        TEXT NOT NULL,
    owner       TEXT,
    claimed_at  TEXT,
    lease_until TEXT,
    revision    INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS runs (
    attempt_id   TEXT NOT NULL REFERENCES attempts(id),
    attempt_no   INTEGER NOT NULL,
    execution_id TEXT NOT NULL UNIQUE,
    sent_at      TEXT NOT NULL,
    sent_by      TEXT NOT NULL,
    acked        INTEGER NOT NULL DEFAULT 0,
    ack_at       TEXT,
    PRIMARY KEY (attempt_id, attempt_no)
);

CREATE TABLE IF NOT EXISTS receipts (
    attempt_id   TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    seq          INTEGER NOT NULL,
    status       TEXT NOT NULL,
    kind         TEXT NOT NULL DEFAULT 'execution',
    payload      TEXT NOT NULL DEFAULT '',
    arrived_at   TEXT NOT NULL,
    applied      INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (attempt_id, execution_id, seq)
);

CREATE TABLE IF NOT EXISTS preconditions (
    attempt_id TEXT NOT NULL,
    name       TEXT NOT NULL,
    met        INTEGER NOT NULL,
    detail     TEXT NOT NULL DEFAULT '',
    checked_at TEXT NOT NULL,
    PRIMARY KEY (attempt_id, name)
);

CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    attempt_id  TEXT,
    at          TEXT NOT NULL,
    kind        TEXT NOT NULL,
    terminal    TEXT,
    from_status TEXT,
    to_status   TEXT,
    detail      TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS events_attempt ON events(attempt_id, id);
CREATE INDEX IF NOT EXISTS attempts_status ON attempts(status);
CREATE INDEX IF NOT EXISTS attempts_batch ON attempts(batch, order_no);
CREATE INDEX IF NOT EXISTS attempts_unit ON attempts(unit_id);
CREATE INDEX IF NOT EXISTS units_owner ON units(owner);

CREATE TABLE IF NOT EXISTS anomalies (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    at         TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    kind       TEXT NOT NULL,
    detail     TEXT NOT NULL DEFAULT '',
    blocking   INTEGER NOT NULL DEFAULT 0,
    resolved   INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS checks (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    at         TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    terminal   TEXT NOT NULL,
    outcome    TEXT NOT NULL,
    detail     TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS receipt_cursor (
    id       INTEGER PRIMARY KEY CHECK (id = 1),
    delivery INTEGER NOT NULL DEFAULT 0
);
INSERT OR IGNORE INTO receipt_cursor(id, delivery) VALUES(1, 0);
"""


def connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=30, isolation_level=None,
                          check_same_thread=False, detect_types=0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def init_db(path: str) -> None:
    d = os.path.dirname(os.path.abspath(path))
    os.makedirs(d, exist_ok=True)
    conn = connect(path)
    try:
        conn.executescript(SCHEMA)
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES('schema_version', '1')"
        )
    finally:
        conn.close()


@contextlib.contextmanager
def write_txn(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Serialised writer: the first statement in guarded blocks must be a read."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


def parse(stamp: str) -> float:
    """Parse the ledger's UTC ISO-8601 timestamps back to epoch seconds."""
    from datetime import datetime, timezone
    return datetime.fromisoformat(stamp.replace("Z", "+00:00")).astimezone(
        timezone.utc).timestamp()


def now(ts=None) -> str:
    from datetime import datetime, timezone

    dt = ts or datetime.now(timezone.utc)
    if isinstance(dt, (int, float)):
        dt = datetime.fromtimestamp(dt, timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


class _Serialised:
    """One-shot guard for a single shared connection used across threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()

    @contextlib.contextmanager
    def __call__(self, conn):
        with self._lock:
            with write_txn(conn) as c:
                yield c
