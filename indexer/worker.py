import asyncio
import json
import logging
import os
import sqlite3
import sys
import tempfile
import fcntl
import threading
from contextlib import closing, contextmanager
from dotenv import load_dotenv

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
load_dotenv()

import aiohttp
from datetime import datetime, timezone

from indexer.db import (
    open_db, get_issue, get_max_key_num, get_recently_missing_keys,
    update_crawl_state, upsert_issue, upsert_missing, set_delta_sync_time, get_delta_sync_time
)
from indexer import queue
from indexer.fetcher import DELTA_SYNC_OVERLAP_HOURS, fetch_issue, fetch_recent_keys_jql
from indexer.parser import build_embed_text, should_embed, parse_description
from indexer.embedder import embed_documents
from api.qdrant_client import init_collection, upsert_issues, delete_issues

logger = logging.getLogger(__name__)

PROJECTS = os.getenv("PROJECTS", "MC,MCPE,MCD2").split(",")
BATCH_SIZE = int(os.getenv("EMBEDDING_BATCH_SIZE", "16"))
IDLE_SLEEP = 300
MAX_CONTIGUOUS_MISSING = 50
MISSING_KEY_TTL_HOURS = 48.0

STATUS_FILE = os.path.join(os.getenv("DATA_DIR", "./data"), "worker_status.json")


_status = {}
_status_lock = threading.Lock()


def set_worker_status(project: str, phase: str, details: str = "") -> None:
    with _status_lock:
        _status.update(project=project, phase=phase, details=details)
        _write_worker_status()


def _write_worker_status():
    """Called under the status lock, including by the independent heartbeat thread."""
    tmp_path = None
    try:
        status = dict(_status, updated_at=queue.now_iso())
        with tempfile.NamedTemporaryFile("w", dir=os.path.dirname(STATUS_FILE) or ".",
                                         delete=False, suffix=".tmp") as f:
            tmp_path = f.name
            json.dump(status, f)
        os.replace(tmp_path, STATUS_FILE)
    except Exception:
        logger.exception("Failed to write worker status")
    finally:
        if tmp_path and os.path.exists(tmp_path):
            os.unlink(tmp_path)


@contextmanager
def worker_lifecycle():
    """One worker per data directory; heartbeats continue during blocking embeddings."""
    os.makedirs(os.path.dirname(STATUS_FILE) or ".", exist_ok=True)
    with open(STATUS_FILE + ".lock", "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("An indexer already owns this data directory")
        set_worker_status("All", "Starting", "Preparing the indexer")
        stop = threading.Event()

        def heartbeat():
            while not stop.wait(15):
                with _status_lock:
                    _write_worker_status()

        thread = threading.Thread(target=heartbeat, daemon=True)
        thread.start()
        try:
            yield
        except BaseException as exc:
            phase = "Stopped" if isinstance(exc, (KeyboardInterrupt, asyncio.CancelledError)) else "Error"
            set_worker_status("All", phase, "Indexer stopped" if phase == "Stopped" else f"Worker failed ({type(exc).__name__}); see worker logs")
            raise
        finally:
            stop.set()
            thread.join()


async def process_batch(keys: list[str], session: aiohttp.ClientSession,
                        conn: sqlite3.Connection, reason: str = "forward-sync") -> tuple[int, int, int]:
    """Persist before fetching; acknowledge each job only after its storage writes."""
    queue.enqueue(conn, keys, reason)
    keys = queue.claim(conn, keys)
    if not keys:
        return 0, 0, 0
    set_worker_status(keys[0].split("-")[0], "Processing",
                      f"Fetching {len(keys)} issues ({keys[0]} to {keys[-1]})")
    results = await asyncio.gather(*(fetch_issue(session, key) for key in keys), return_exceptions=True)
    valid_issues = []
    keys_to_delete = []
    mutations = successes = embedded = 0

    for key, result in zip(keys, results):
        try:
            if isinstance(result, BaseException):
                raise RuntimeError("Fetch failed") from result
            data, status = result
            if status == 404:
                upsert_missing(conn, key, http_status=404)
                keys_to_delete.append(key)
                mutations += 1
                continue
            if status != 200:
                queue.fail(conn, key, f"Fetch failed (HTTP {status})" if status > 0 else "Fetch failed (network error)")
                continue
            if not isinstance(data, dict) or not isinstance(data.get("summary"), str):
                queue.fail(conn, key, "Fetch returned an invalid issue response")
                continue
            data["key"] = key
            data["snippet"] = parse_description(data.get("description", ""))[:300].strip()
            successes += 1
            existing = get_issue(conn, key)
            # An unchanged timestamp alone does not prove a previous write succeeded.
            if (existing and existing["updated_date"] == data.get("updated_date")
                    and existing["http_status"] == 200 and existing["indexed"] and should_embed(data)):
                queue.complete(conn, key)
                continue
            mutations += 1
            upsert_issue(conn, data, indexed=False, http_status=status)
            if should_embed(data):
                valid_issues.append(data)
            else:
                keys_to_delete.append(key)
        except Exception as exc:
            logger.exception("Processing failed for %s", key)
            queue.fail(conn, key, f"Issue processing failed ({type(exc).__name__})")

    if valid_issues:
        set_worker_status(keys[0].split("-")[0], "Processing", f"Embedding and indexing {len(valid_issues)} issues")
        try:
            vectors = embed_documents([build_embed_text(issue) for issue in valid_issues])
            upsert_issues(valid_issues, vectors)
            for issue in valid_issues:
                queue.complete(conn, issue["key"], indexed=True)
            embedded = len(valid_issues)
        except Exception as exc:
            logger.exception("Embedding or Qdrant upsert failed")
            for issue in valid_issues:
                queue.fail(conn, issue["key"], f"Embedding or index write failed ({type(exc).__name__})")

    if keys_to_delete:
        try:
            delete_issues(keys_to_delete)
            for key in keys_to_delete:
                queue.complete(conn, key, indexed=False)
        except Exception as exc:
            logger.exception("Qdrant deletion failed")
            for key in keys_to_delete:
                queue.fail(conn, key, f"Index removal failed ({type(exc).__name__})")
    return mutations, successes, embedded


async def drain_pending(session, conn):
    total = 0
    while keys := queue.due_keys(conn, BATCH_SIZE):
        _, _, embedded = await process_batch(keys, session, conn)
        total += embedded
    return total


async def forward_sync(project: str, session: aiohttp.ClientSession, conn: sqlite3.Connection, target_num: int = 0) -> int:
    """
    Crawl forward from the highest known key until MAX_CONTIGUOUS_MISSING consecutive
    misses, or until target_num is reached (used to bridge gaps found via delta sync).
    Returns the number of issues embedded.
    """
    recently_missing = get_recently_missing_keys(conn, project, max_age_hours=MISSING_KEY_TTL_HOURS)
    current_num = get_max_key_num(conn, project) + 1
    total_embedded = 0
    consecutive_missing = 0

    while consecutive_missing < MAX_CONTIGUOUS_MISSING or current_num <= target_num:
        candidates = [f"{project}-{num}" for num in range(current_num, current_num + BATCH_SIZE)]
        current_num += BATCH_SIZE
        batch_keys = [key for key in candidates if key not in recently_missing]
        if not batch_keys:
            consecutive_missing += BATCH_SIZE
            continue

        logger.info("Forward sync %s: fetching %s to %s", project, batch_keys[0], batch_keys[-1])
        set_worker_status(project, "Forward Sync", f"Fetching {batch_keys[0]} to {batch_keys[-1]}")
        _, batch_successes, batch_embedded = await process_batch(batch_keys, session, conn)
        total_embedded += batch_embedded

        if batch_successes == 0:
            consecutive_missing += len(batch_keys)
        else:
            consecutive_missing = 0
            update_crawl_state(conn, project, current_num - 1)

    logger.info("Forward sync %s: hit %d consecutive missing keys, stopping.", project, consecutive_missing)
    return total_embedded


async def delta_sync(project: str, session: aiohttp.ClientSession, conn: sqlite3.Connection) -> tuple[int, int]:
    """Reindex recently updated issues. Returns (embedded_count, max_id_seen)."""
    last_sync = get_delta_sync_time(conn, project)
    logger.info("Delta sync %s: checking updates from the last %sh...", project, DELTA_SYNC_OVERLAP_HOURS)
    set_worker_status(project, "Delta Sync", f"Fetching updates from the last {DELTA_SYNC_OVERLAP_HOURS:g}h...")
    recent_keys = await fetch_recent_keys_jql(session, project, last_sync or "")
    # Persist the complete discovery before processing the first batch.
    keys_list = sorted(recent_keys)
    queue.enqueue(conn, keys_list, "delta-sync")
    logger.info("Delta sync %s: found %d recent keys", project, len(keys_list))

    max_id = 0
    total_embedded = 0
    for i in range(0, len(keys_list), BATCH_SIZE):
        batch = keys_list[i:i+BATCH_SIZE]
        _, _, batch_embedded = await process_batch(batch, session, conn, reason="delta-sync")
        total_embedded += batch_embedded

        for k in batch:
            try:
                max_id = max(max_id, int(k.split("-")[1]))
            except (IndexError, ValueError):
                continue

    set_delta_sync_time(conn, project)
    return total_embedded, max_id


async def run_worker() -> None:
    with worker_lifecycle(), closing(open_db()) as conn:
        queue.recover(conn)
        init_collection()
        embed_documents(["pre-warm"])
        async with aiohttp.ClientSession() as session:
            while True:
                work_done = await drain_pending(session, conn)
                cycle_errors = []
                for project in PROJECTS:
                    project = project.strip()
                    try:
                        delta_embedded, target_id = await delta_sync(project, session, conn)
                        work_done += delta_embedded
                        work_done += await forward_sync(project, session, conn, target_num=target_id)
                        remaining = conn.execute(
                            "SELECT COUNT(*) FROM indexing_jobs WHERE key LIKE ?", (project + "-%",)
                        ).fetchone()[0]
                        error = f"{remaining} unfinished indexing jobs" if remaining else None
                    except Exception as exc:
                        logger.exception("Sync failed for %s", project)
                        error = f"Sync failed ({type(exc).__name__}); see worker logs"
                    queue.record_sync(conn, project, error)
                    if error:
                        cycle_errors.append(f"{project}: {error}")
                if cycle_errors:
                    set_worker_status("All", "Error", "; ".join(cycle_errors))
                else:
                    set_worker_status("All", "Idle", "Waiting for the next sync")
                # Wake at the next retry deadline, even during the normal idle wait.
                wait = IDLE_SLEEP if work_done == 0 else 5
                retry = conn.execute("SELECT MIN(retry_at) FROM indexing_jobs WHERE state='retry'").fetchone()[0]
                if retry:
                    wait = min(wait, max(1, (datetime.fromisoformat(retry) - datetime.now(timezone.utc)).total_seconds()))
                await asyncio.sleep(wait)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(run_worker())
