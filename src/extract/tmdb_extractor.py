"""Incremental TMDb discovery and concurrent detail enrichment."""

from __future__ import annotations

import argparse
from email.utils import parsedate_to_datetime
import json
import logging
import os
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import requests

from src.utils.config import RAW_DATA_DIR, REQUEST_TIMEOUT, get_tmdb_api_key
from src.utils.extraction_state import (
    add_run_arguments,
    checkpointed_ids,
    partition_dir,
    print_dry_run,
    resolve_source_files,
    update_checkpoint,
    upload_partitioned,
    validate_run_date,
    write_run_metrics,
)

LOGGER = logging.getLogger(__name__)
CHECKPOINT_INTERVAL = 250
MAX_WORKERS = 5
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def _safe_request_error(error: Exception) -> str:
    """Remove API credentials from request exception text before it reaches logs."""
    return re.sub(
        r"(?i)([?&](?:api_key|apikey)=)[^&\s'\"]+",
        r"\1[REDACTED]",
        str(error),
    )


def _retry_after_seconds(value: str | None, attempt: int) -> float:
    """Parse Retry-After seconds/date and cap server-requested waits at 30s."""
    if value:
        try:
            return min(30.0, max(0.0, float(value)))
        except ValueError:
            try:
                retry_at = parsedate_to_datetime(value)
                if retry_at.tzinfo is None:
                    retry_at = retry_at.replace(tzinfo=timezone.utc)
                return min(30.0, max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds()))
            except (TypeError, ValueError, OverflowError):
                pass
    return min(2**attempt, 8)


class _RateLimiter:
    """Thread-safe request-start limiter shared by discovery and detail calls."""

    def __init__(self, interval: float = 0.25) -> None:
        self.interval = max(0.0, interval)
        self._lock = threading.Lock()
        self._next_request = 0.0

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            delay = self._next_request - now
            if delay > 0:
                time.sleep(delay)
            self._next_request = time.monotonic() + self.interval


_thread_local = threading.local()


def _session() -> requests.Session:
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = requests.Session()
        session.headers.update({"accept": "application/json"})
        _thread_local.session = session
    return session


def _get_json(url: str, params: dict, rate_limiter: _RateLimiter) -> dict:
    last_error: Exception | None = None
    for attempt in range(4):
        rate_limiter.wait()
        try:
            response = _session().get(url, params=params, timeout=REQUEST_TIMEOUT)
            if response.status_code in RETRYABLE_STATUS:
                if attempt == 3:
                    response.raise_for_status()
                time.sleep(_retry_after_seconds(response.headers.get("Retry-After"), attempt))
                continue
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                raise ValueError("TMDb returned a non-object JSON response")
            if payload.get("success") is False:
                raise ValueError("TMDb returned an API error response")
            return payload
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt == 3:
                break
            time.sleep(min(2**attempt, 8))
    assert last_error is not None
    raise last_error


def _atomic_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=4)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def _load_payload(path: Path, key: str) -> list[dict]:
    if not path.exists():
        return []
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        rows = payload.get(key, [])
        return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []
    except (OSError, json.JSONDecodeError, AttributeError):
        LOGGER.error("Could not read TMDb resume file %s", path)
        return []


def _optional_upload_to_adls(path: Path, run_date: str) -> None:
    """Upload to ADLS only when azure_storage is available and configured."""
    try:
        from src.utils.azure_storage import upload_file_to_adls
    except ImportError:
        LOGGER.debug("azure_storage unavailable; skipping ADLS upload for %s", path)
        return
    upload_partitioned(upload_file_to_adls, path, run_date, "tmdb")


def _save_batch(
    run_date: str,
    id_path: Path,
    detail_path: Path,
    ids: list[dict],
    movie_by_id: dict[str, dict],
    newly_completed: list[str],
) -> None:
    if ids:
        _atomic_json(id_path, {"file_name": f"TMDB Extract - {run_date}", "total_ids": len(ids), "items": ids})
        _optional_upload_to_adls(id_path, run_date)
    if newly_completed and movie_by_id:
        _atomic_json(detail_path, {
            "file_name": f"TMDB Extract - {run_date}",
            "total_fetched": len(movie_by_id),
            "movies": list(movie_by_id.values()),
        })
        _optional_upload_to_adls(detail_path, run_date)
        # Output is persisted locally and uploaded before its IDs become complete.
        update_checkpoint("tmdb", newly_completed)


def _read_local_candidates() -> set[str]:
    ids: set[str] = set()
    for path in RAW_DATA_DIR.rglob("tmdb_movie_ids_*.json"):
        ids.update(str(row.get("id")) for row in _load_payload(path, "items") if row.get("id"))
    for path in RAW_DATA_DIR.rglob("tmdb_detailed_movies_*.json"):
        ids.update(str(row.get("id")) for row in _load_payload(path, "movies") if row.get("id"))
    return ids


def process_tmdb_movies_pipeline(run_date: str | None = None, dry_run: bool = False) -> dict:
    run_date = validate_run_date(run_date or datetime.now(timezone.utc).date().isoformat())
    started = datetime.now(timezone.utc)
    state_ids = checkpointed_ids("tmdb")
    if dry_run:
        candidates = _read_local_candidates()
        skipped = len(candidates & state_ids)
        print_dry_run("TMDb", len(candidates), skipped)
        return {"source": "tmdb", "candidate_count": len(candidates), "skipped_count": skipped}

    api_key = get_tmdb_api_key()
    max_movies = max(0, int(os.getenv("TMDB_MAX_MOVIES", "2000")))

    # Restore Azure Bronze partitions before scanning, but never overwrite local data.
    resolve_source_files("tmdb", "tmdb_movie_ids_*.json")
    resolve_source_files("tmdb", "tmdb_detailed_movies_*.json")
    outdir = partition_dir(run_date)
    stamp = run_date.replace("-", "_")
    id_path = outdir / f"tmdb_movie_ids_{stamp}.json"
    detail_path = outdir / f"tmdb_detailed_movies_{stamp}.json"

    # Restore this run's checkpoint blobs from Azure if the local partition is absent.
    for path in resolve_source_files("tmdb", f"tmdb_movie_ids_{stamp}.json"):
        if path != id_path and not id_path.exists():
            id_path.parent.mkdir(parents=True, exist_ok=True)
            id_path.write_bytes(path.read_bytes())
    for path in resolve_source_files("tmdb", f"tmdb_detailed_movies_{stamp}.json"):
        if path != detail_path and not detail_path.exists():
            detail_path.parent.mkdir(parents=True, exist_ok=True)
            detail_path.write_bytes(path.read_bytes())

    # De-duplicate saved queue and detail output before scheduling any requests.
    id_by_key: dict[str, dict] = {}
    for row in _load_payload(id_path, "items"):
        if row.get("id") is not None:
            id_by_key[str(row["id"])] = {"id": row["id"]}
    movie_by_id: dict[str, dict] = {}
    raw_detail_rows = _load_payload(detail_path, "movies")
    for movie in raw_detail_rows:
        if movie.get("id") is not None:
            movie_by_id[str(movie["id"])] = movie
    already_output = set(movie_by_id)
    state_ids |= already_output
    if already_output:
        update_checkpoint("tmdb", already_output)

    rate_limiter = _RateLimiter(float(os.getenv("TMDB_MIN_REQUEST_INTERVAL_SECONDS", "0.25")))
    strategies = [("popularity.desc", 0.30), ("vote_count.desc", 0.40), ("revenue.desc", 0.30)]
    quotas = [int(max_movies * share) for _, share in strategies]
    quotas[-1] += max_movies - sum(quotas)
    seen = set(state_ids) | set(id_by_key)
    discover_errors = 0

    for (sort_by, _), quota in zip(strategies, quotas):
        added, page = 0, 1
        while added < quota and len(id_by_key) < max_movies and page <= 500:
            try:
                payload = _get_json(
                    "https://api.themoviedb.org/3/discover/movie",
                    {
                        "api_key": api_key,
                        "language": "en-US",
                        "sort_by": sort_by,
                        "vote_count.gte": 200,
                        "page": page,
                    },
                    rate_limiter,
                )
            except (requests.RequestException, ValueError) as exc:
                discover_errors += 1
                LOGGER.error("TMDb discovery failed for sort=%s page=%s: %s", sort_by, page, _safe_request_error(exc))
                break
            results = payload.get("results", [])
            if not results:
                break
            for row in results:
                movie_id = row.get("id") if isinstance(row, dict) else None
                key = str(movie_id) if movie_id is not None else ""
                if key and key not in seen:
                    seen.add(key)
                    id_by_key[key] = {"id": movie_id}
                    added += 1
                    if added >= quota or len(id_by_key) >= max_movies:
                        break
            _atomic_json(id_path, {"file_name": f"TMDB Extract - {run_date}", "total_ids": len(id_by_key), "items": list(id_by_key.values())})
            page += 1

    ids = list(id_by_key.values())
    if ids:
        _atomic_json(id_path, {"file_name": f"TMDB Extract - {run_date}", "total_ids": len(ids), "items": ids})
        _optional_upload_to_adls(id_path, run_date)

    pending = [row["id"] for row in ids if str(row["id"]) not in state_ids and str(row["id"]) not in already_output]
    fetched = errors = 0
    completed_batch: list[str] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="tmdb-detail") as pool:
        futures = {
            pool.submit(
                _get_json,
                f"https://api.themoviedb.org/3/movie/{movie_id}",
                {"api_key": api_key, "append_to_response": "credits,keywords,release_dates"},
                rate_limiter,
            ): movie_id
            for movie_id in pending
        }
        for future in as_completed(futures):
            movie_id = futures[future]
            try:
                movie = future.result()
                if movie.get("id") is None:
                    movie["id"] = movie_id
                movie_by_id[str(movie_id)] = movie
                completed_batch.append(str(movie_id))
                fetched += 1
            except (requests.RequestException, ValueError) as exc:
                errors += 1
                LOGGER.error("TMDb detail request failed for movie_id=%s: %s", movie_id, _safe_request_error(exc))
            if len(completed_batch) >= CHECKPOINT_INTERVAL:
                _save_batch(run_date, id_path, detail_path, ids, movie_by_id, completed_batch)
                state_ids.update(completed_batch)
                completed_batch = []

    if completed_batch:
        _save_batch(run_date, id_path, detail_path, ids, movie_by_id, completed_batch)
        state_ids.update(completed_batch)
    elif len(raw_detail_rows) != len(movie_by_id) and movie_by_id:
        # Normalize a legacy/current-day file with duplicate IDs even if no new API calls succeed.
        _atomic_json(detail_path, {
            "file_name": f"TMDB Extract - {run_date}",
            "total_fetched": len(movie_by_id),
            "movies": list(movie_by_id.values()),
        })
        _optional_upload_to_adls(detail_path, run_date)

    completed_at = datetime.now(timezone.utc)
    metrics = {
        "started_at_utc": started.isoformat(),
        "completed_at_utc": completed_at.isoformat(),
        "duration_seconds": round((completed_at - started).total_seconds(), 3),
        "discovered_candidates": len(ids),
        "already_completed": len(already_output),
        "fetched": fetched,
        "failed": errors + discover_errors,
    }
    metrics_path = write_run_metrics(run_date, "tmdb", metrics)
    _optional_upload_to_adls(metrics_path, run_date)
    LOGGER.info("TMDb extraction completed: %s", metrics, extra={"event": "tmdb_extraction_completed", "source": "tmdb"})
    return {
        "file_name": detail_path.name if detail_path.exists() else None,
        "total_fetched": len(movie_by_id),
        "movies": list(movie_by_id.values()),
        "metrics": metrics,
    }


def extract_tmdb(run_date: str | None = None, dry_run: bool = False) -> dict:
    return process_tmdb_movies_pipeline(run_date, dry_run)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_run_arguments(parser)
    args = parser.parse_args()
    extract_tmdb(args.run_date, args.dry_run)