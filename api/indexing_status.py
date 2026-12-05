"""Read indexing status."""
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

STALE_AFTER_SECONDS = 90
RECENT_LIMIT = 25


def worker_status(path, now):
    try:
        worker = json.loads(Path(path).read_text())
        if not isinstance(worker, dict):
            raise ValueError("Invalid status")
        timestamp = worker.get("updated_at")
        if not isinstance(timestamp, str):
            raise ValueError("Invalid timestamp")
        updated = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        age = (now - updated).total_seconds()
        phase = worker.get("phase")
        if not isinstance(phase, str):
            raise ValueError("Invalid phase")
        state = ("stale" if age > STALE_AFTER_SECONDS or age < -30 else
                 "idle" if phase == "Idle" else
                 "stopped" if phase == "Stopped" else
                 "error" if phase == "Error" else "processing")
        return dict(worker, state=state)
    except FileNotFoundError:
        return {"state": "unknown", "details": "No worker heartbeat recorded. The indexer may be stopped."}
    except (ValueError, TypeError, KeyError, OSError):
        return {"state": "error", "details": "Worker status could not be read."}


def build_indexing_status(db_path, limit=50):
    now = datetime.now(timezone.utc)
    # Never create or migrate a DB from a status request.
    conn = sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN")
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        tracking = {"indexing_jobs", "indexing_history", "indexing_sync"} <= tables
        states = ("pending", "processing", "retry")
        counts = dict.fromkeys(states, 0)
        work = {state: [] for state in states}
        recent, syncs = [], []
        if tracking:
            counts.update(conn.execute("SELECT state, COUNT(*) FROM indexing_jobs GROUP BY state"))
            for state in states:
                work[state] = [dict(row) for row in conn.execute("""
                    SELECT j.*, i.summary FROM indexing_jobs j LEFT JOIN issues i ON i.key=j.key
                    WHERE j.state=? ORDER BY j.queued_at, j.key LIMIT ?
                """, (state, limit))]
            recent = [dict(row) for row in conn.execute(
                "SELECT * FROM indexing_history ORDER BY id DESC LIMIT ?", (RECENT_LIMIT,))]
            syncs = [dict(row) for row in conn.execute("SELECT * FROM indexing_sync ORDER BY project")]
        legacy_syncs = [dict(r) for r in conn.execute(
            "SELECT project, last_delta_sync FROM crawl_state ORDER BY project")]
        excluded = conn.execute(
            "SELECT COUNT(*) FROM issues WHERE resolution='Invalid' AND http_status=200").fetchone()[0]
        worker = worker_status(Path(db_path).with_name("worker_status.json"), now)
        if worker["state"] == "idle" and counts["retry"]:
            worker["state"] = "error"
        return {
            "generated_at": now.isoformat(), "stale_after_seconds": STALE_AFTER_SECONDS,
            "worker": worker, "tracking_available": tracking,
            "counts": counts if tracking else None, "work": work,
            "recent": recent, "syncs": syncs, "legacy_syncs": legacy_syncs,
            "excluded_invalid": excluded, "limit": limit,
        }
    finally:
        conn.close()
