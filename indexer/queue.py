"""Store indexing jobs and retries."""
from datetime import datetime, timedelta, timezone


SCHEMA = """
CREATE TABLE IF NOT EXISTS indexing_jobs (
    key TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    queued_at TEXT NOT NULL,
    started_at TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    retry_at TEXT,
    last_error TEXT
);
CREATE INDEX IF NOT EXISTS idx_indexing_jobs_due ON indexing_jobs(state, retry_at, queued_at);
CREATE TABLE IF NOT EXISTS indexing_history (
    id INTEGER PRIMARY KEY,
    key TEXT NOT NULL,
    summary TEXT,
    reason TEXT NOT NULL,
    indexed_at TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    failures INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS indexing_sync (
    project TEXT PRIMARY KEY,
    last_attempt TEXT NOT NULL,
    last_successful_sync TEXT,
    last_error TEXT
);
"""


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def enqueue(conn, keys, reason):
    with conn:
        conn.executemany(
            "INSERT OR IGNORE INTO indexing_jobs(key, reason, queued_at) VALUES (?, ?, ?)",
            [(key, reason, now_iso()) for key in keys],
        )


def claim(conn, keys):
    claimed = []
    now = now_iso()
    with conn:
        for key in keys:
            row = conn.execute("""
                UPDATE indexing_jobs SET state='processing', started_at=?, attempts=attempts+1
                WHERE key=? AND state IN ('pending', 'retry')
                  AND (retry_at IS NULL OR retry_at<=?) RETURNING key
            """, (now, key, now)).fetchone()
            if row:
                claimed.append(key)
    return claimed


def due_keys(conn, limit):
    return [r[0] for r in conn.execute("""
        SELECT key FROM indexing_jobs WHERE state IN ('pending', 'retry')
        AND (retry_at IS NULL OR retry_at<=?) ORDER BY queued_at, key LIMIT ?
    """, (now_iso(), limit))]


def fail(conn, key, error):
    row = conn.execute("SELECT failures FROM indexing_jobs WHERE key=?", (key,)).fetchone()
    if not row:
        return
    delay = min(60 * 2 ** min(row[0], 6), 3600)
    retry_at = (datetime.now(timezone.utc) + timedelta(seconds=delay)).isoformat()
    with conn:
        conn.execute("""
            UPDATE indexing_jobs SET state='retry', failures=failures+1,
                retry_at=?, last_error=? WHERE key=?
        """, (retry_at, error[:300], key))


def complete(conn, key, indexed=None):
    # The indexed flag and history commit together, after Qdrant acknowledges.
    with conn:
        if indexed is not None:
            conn.execute("UPDATE issues SET indexed=? WHERE key=?", (indexed, key))
        if indexed:
            conn.execute("""
                INSERT INTO indexing_history(key, summary, reason, indexed_at, attempts, failures)
                SELECT j.key, i.summary, j.reason, ?, j.attempts, j.failures
                FROM indexing_jobs j LEFT JOIN issues i ON i.key=j.key WHERE j.key=?
            """, (now_iso(), key))
            conn.execute("""DELETE FROM indexing_history WHERE id NOT IN
                (SELECT id FROM indexing_history ORDER BY id DESC LIMIT 200)""")
        conn.execute("DELETE FROM indexing_jobs WHERE key=?", (key,))


def recover(conn):
    # A process lock guarantees that these claims belong to a previous worker.
    for row in conn.execute("SELECT key FROM indexing_jobs WHERE state='processing'").fetchall():
        fail(conn, row[0], "Worker interrupted; retrying unfinished work")


def record_sync(conn, project, error=None):
    now = now_iso()
    with conn:
        conn.execute("""
            INSERT INTO indexing_sync(project, last_attempt, last_successful_sync, last_error)
            VALUES (?, ?, ?, ?) ON CONFLICT(project) DO UPDATE SET
                last_attempt=excluded.last_attempt,
                last_successful_sync=COALESCE(excluded.last_successful_sync, indexing_sync.last_successful_sync),
                last_error=excluded.last_error
        """, (project, now, None if error else now, error))
