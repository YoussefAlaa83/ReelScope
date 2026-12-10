
"""Incremental TMDb discovery and concurrent detail enrichment.

The extractor writes only to the local Bronze partition. Successful detail
records are persisted before their IDs are added to the shared checkpoint, so
an Airflow retry can safely resume without repeating completed requests.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import json
import logging
import math
import os
from pathlib import Path
import re
import threading
import time
import uuid

import requests

from src.utils.config import (
    RAW_DATA_DIR,
    REQUEST_TIMEOUT,
    get_tmdb_api_key,
    get_tmdb_max_movies,
)
from src.utils.extraction_state import (
    add_run_arguments,
    checkpointed_ids,
    partition_dir,
    print_dry_run,
    update_checkpoint,
    validate_run_date,
    write_run_metrics,
)

LOGGER = logging.getLogger(__name__)
CHECKPOINT_INTERVAL = 250
MAX_WORKERS = 5
RETRYABLE_STATUS = {429, 500, 502, 503, 504}
DEFAULT_REQUEST_INTERVAL_SECONDS = 0.25


class TMDbAPIError(RuntimeError):
    """A non-retryable error returned by the TMDb API itself."""


def _safe_request_error(error: Exception) -> str:
    """Remove API credentials from request exception text before logging."""
    return re.sub(
        r"(?i)([?&](?:api_key|apikey)=)[^&\s'\"]+",
        r"\1[REDACTED]",
        str(error),
    )


def _retry_after_seconds(value: str | None, attempt: int) -> float:
    """Parse Retry-After seconds/date; use bounded exponential backoff otherwise."""
    if value:
        try:
            return min(120.0, max(0.0, float(value)))
        except ValueError:
            try:
                retry_at = parsedate_to_datetime(value)
                if retry_at.tzinfo is None:
                    retry_at = retry_at.replace(tzinfo=timezone.utc)
                delay = (retry_at - datetime.now(timezone.utc)).total_seconds()
                return min(120.0, max(0.0, delay))
            except (TypeError, ValueError, OverflowError):
                pass
    return min(2**attempt, 8)


class _RateLimiter:
    """Thread-safe request-start limiter shared by discovery and detail calls."""

    def __init__(self, interval: float = DEFAULT_REQUEST_INTERVAL_SECONDS) -> None:
        if not math.isfinite(interval) or interval < 0:
            raise ValueError(
                "TMDB_MIN_REQUEST_INTERVAL_SECONDS must be a finite, non-negative number"
            )
        self.interval = interval
        self._lock = threading.Lock()
        self._next_request = 0.0

    def wait(self) -> None:
        # Keep the lock while sleeping so concurrent workers cannot start
        # requests closer together than the configured interval.
        with self._lock:
            delay = self._next_request - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            self._next_request = time.monotonic() + self.interval


_thread_local = threading.local()


def _session() -> requests.Session:
    """Return one reusable Requests session per worker thread."""
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = requests.Session()
        session.headers.update({"accept": "application/json"})
        _thread_local.session = session
    return session


def _get_json(url: str, params: dict, rate_limiter: _RateLimiter) -> dict:
    """Request a TMDb JSON object, retrying only transient failures."""
    last_error: Exception | None = None

    for attempt in range(4):
        rate_limiter.wait()
        try:
            response = _session().get(url, params=params, timeout=REQUEST_TIMEOUT)
        except requests.RequestException as exc:
            last_error = exc
            if attempt == 3:
                break
            time.sleep(min(2**attempt, 8))
            continue

        if response.status_code in RETRYABLE_STATUS:
            if attempt == 3:
                response.raise_for_status()

            delay = _retry_after_seconds(
                response.headers.get("Retry-After"),
                attempt,
            )
            LOGGER.warning(
                "Transient TMDb HTTP %s; retrying in %.1fs (attempt %s/4)",
                response.status_code,
                delay,
                attempt + 1,
            )
            time.sleep(delay)
            continue

        # Non-retryable HTTP statuses (for example 401, 403, and 404) fail
        # immediately instead of repeating a request that cannot succeed.
        response.raise_for_status()

        try:
            payload = response.json()
        except ValueError as exc:
            last_error = exc
            if attempt == 3:
                break
            time.sleep(min(2**attempt, 8))
            continue

        if not isinstance(payload, dict):
            raise TMDbAPIError("TMDb returned a non-object JSON response")

        if payload.get("success") is False:
            message = (
                payload.get("status_message")
                or "TMDb returned an API error response"
            )
            raise TMDbAPIError(str(message))

        return payload

    if last_error is None:
        raise RuntimeError("TMDb request failed without a captured exception")

    raise last_error


def _atomic_json(path: Path, payload: dict) -> None:
    """Atomically replace a JSON file so interrupted writes remain recoverable."""
    path.parent.mkdir(parents=True, exist_ok=True)

    temporary = path.with_name(
        f"{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )

    try:
        with temporary.open("w", encoding="utf-8", newline="\n") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=4)
            handle.flush()
            os.fsync(handle.fileno())

        os.replace(temporary, path)

    except Exception:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            LOGGER.warning("Could not remove temporary TMDb file %s", temporary)
        raise


def _load_payload(path: Path, key: str) -> list[dict]:
    """Load a saved queue/output; fail loudly rather than discard resume data."""
    if not path.exists():
        return []

    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            f"Could not safely read TMDb resume file: {path}"
        ) from exc

    if not isinstance(payload, dict):
        raise ValueError(
            f"TMDb resume file must contain a JSON object: {path}"
        )

    rows = payload.get(key, [])

    if not isinstance(rows, list):
        raise ValueError(
            f"TMDb resume field {key!r} must be a list: {path}"
        )

    if any(not isinstance(row, dict) for row in rows):
        raise ValueError(
            f"TMDb resume field {key!r} contains a non-object row: {path}"
        )

    return rows


def _save_batch(
    run_date: str,
    id_path: Path,
    detail_path: Path,
    ids: list[dict],
    movie_by_id: dict[str, dict],
    newly_completed: list[str],
) -> None:
    """Persist a completed batch before advancing its checkpoint."""
    if ids:
        _atomic_json(
            id_path,
            {
                "file_name": f"TMDB Extract - {run_date}",
                "total_ids": len(ids),
                "items": ids,
            },
        )

    if newly_completed:
        _atomic_json(
            detail_path,
            {
                "file_name": f"TMDB Extract - {run_date}",
                "total_fetched": len(movie_by_id),
                "movies": list(movie_by_id.values()),
            },
        )

        # The local Bronze output is durable before IDs become checkpointed.
        update_checkpoint("tmdb", newly_completed)


def _read_local_candidates() -> set[str]:
    """Collect IDs already present in local TMDb Bronze files for dry-run only."""
    ids: set[str] = set()

    if not RAW_DATA_DIR.exists():
        return ids

    for path in RAW_DATA_DIR.rglob("tmdb_movie_ids_*.json"):
        ids.update(
            str(row["id"])
            for row in _load_payload(path, "items")
            if row.get("id") is not None
        )

    for path in RAW_DATA_DIR.rglob("tmdb_detailed_movies_*.json"):
        ids.update(
            str(row["id"])
            for row in _load_payload(path, "movies")
            if row.get("id") is not None
        )

    return ids


def process_tmdb_movies_pipeline(
    run_date: str | None = None,
    dry_run: bool = False,
) -> dict:
    """Discover up to the configured cap and enrich uncompleted movie IDs."""
    run_date = validate_run_date(
        run_date or datetime.now(timezone.utc).date().isoformat()
    )

    started = datetime.now(timezone.utc)
    state_ids = checkpointed_ids("tmdb")

    if dry_run:
        candidates = _read_local_candidates()
        skipped = len(candidates & state_ids)

        print_dry_run("TMDb", len(candidates), skipped)

        return {
            "source": "tmdb",
            "candidate_count": len(candidates),
            "skipped_count": skipped,
        }

    api_key = get_tmdb_api_key()
    max_movies = get_tmdb_max_movies(default=2000)

    outdir = partition_dir(run_date)
    stamp = run_date.replace("-", "_")

    id_path = outdir / f"tmdb_movie_ids_{stamp}.json"
    detail_path = outdir / f"tmdb_detailed_movies_{stamp}.json"

    # Resume only from this run's local Bronze partition.
    id_by_key: dict[str, dict] = {}

    for row in _load_payload(id_path, "items"):
        movie_id = row.get("id")
        if movie_id is not None:
            id_by_key[str(movie_id)] = {"id": movie_id}

    movie_by_id: dict[str, dict] = {}

    raw_detail_rows = _load_payload(detail_path, "movies")

    for movie in raw_detail_rows:
        movie_id = movie.get("id")
        if movie_id is not None:
            movie_by_id[str(movie_id)] = movie

    already_output = set(movie_by_id)

    # Recover the narrow crash window where the output was written but the
    # checkpoint update did not complete.
    if already_output:
        update_checkpoint("tmdb", already_output)
        state_ids.update(already_output)

    try:
        request_interval = float(
            os.getenv(
                "TMDB_MIN_REQUEST_INTERVAL_SECONDS",
                str(DEFAULT_REQUEST_INTERVAL_SECONDS),
            )
        )
    except ValueError as exc:
        raise ValueError(
            "TMDB_MIN_REQUEST_INTERVAL_SECONDS must be a finite, non-negative number"
        ) from exc

    rate_limiter = _RateLimiter(request_interval)

    strategies = [
        ("popularity.desc", 0.30),
        ("vote_count.desc", 0.40),
        ("revenue.desc", 0.30),
    ]

    quotas = [int(max_movies * share) for _, share in strategies]
    quotas[-1] += max_movies - sum(quotas)

    seen = set(state_ids) | set(id_by_key)
    discovery_errors = 0

    for (sort_by, _), quota in zip(strategies, quotas):
        added = 0
        page = 1

        while (
            added < quota
            and len(id_by_key) < max_movies
            and page <= 500
        ):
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

            except (requests.RequestException, ValueError, RuntimeError) as exc:
                discovery_errors += 1

                LOGGER.error(
                    "TMDb discovery failed for sort=%s page=%s: %s",
                    sort_by,
                    page,
                    _safe_request_error(exc),
                )
                break

            results = payload.get("results", [])

            if not isinstance(results, list):
                discovery_errors += 1

                LOGGER.error(
                    "TMDb discovery returned an invalid results field "
                    "for sort=%s page=%s",
                    sort_by,
                    page,
                )
                break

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

            # Persist discovery progress page by page. A task retry resumes
            # this queue and does not repeat discovery results already saved.
            _atomic_json(
                id_path,
                {
                    "file_name": f"TMDB Extract - {run_date}",
                    "total_ids": len(id_by_key),
                    "items": list(id_by_key.values()),
                },
            )

            page += 1

        # Do not issue more discovery requests after a failed strategy.
        # The current queue is already persisted and can be resumed by Airflow.
        if discovery_errors:
            break

    ids = list(id_by_key.values())

    if ids:
        _atomic_json(
            id_path,
            {
                "file_name": f"TMDB Extract - {run_date}",
                "total_ids": len(ids),
                "items": ids,
            },
        )

    pending = [
        row["id"]
        for row in ids
        if str(row["id"]) not in state_ids
        and str(row["id"]) not in already_output
    ]

    fetched = 0
    detail_errors = 0
    completed_batch: list[str] = []

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS,
        thread_name_prefix="tmdb-detail",
    ) as pool:

        futures = {
            pool.submit(
                _get_json,
                f"https://api.themoviedb.org/3/movie/{movie_id}",
                {
                    "api_key": api_key,
                    "append_to_response": "credits,keywords,release_dates",
                },
                rate_limiter,
            ): movie_id
            for movie_id in pending
        }

        for future in as_completed(futures):
            movie_id = futures[future]

            try:
                movie = future.result()

                if not isinstance(movie, dict):
                    raise ValueError(
                        "TMDb movie detail response is not a JSON object"
                    )

                response_id = movie.get("id")

                if (
                    response_id is not None
                    and str(response_id) != str(movie_id)
                ):
                    raise ValueError(
                        f"TMDb returned movie ID {response_id} "
                        f"for requested ID {movie_id}"
                    )

                movie["id"] = (
                    response_id if response_id is not None else movie_id
                )

                movie_by_id[str(movie_id)] = movie
                completed_batch.append(str(movie_id))
                fetched += 1

            except (
                requests.RequestException,
                ValueError,
                RuntimeError,
            ) as exc:
                detail_errors += 1

                LOGGER.error(
                    "TMDb detail request failed for movie_id=%s: %s",
                    movie_id,
                    _safe_request_error(exc),
                )

            if len(completed_batch) >= CHECKPOINT_INTERVAL:
                _save_batch(
                    run_date,
                    id_path,
                    detail_path,
                    ids,
                    movie_by_id,
                    completed_batch,
                )

                state_ids.update(completed_batch)
                completed_batch = []

    if completed_batch:
        _save_batch(
            run_date,
            id_path,
            detail_path,
            ids,
            movie_by_id,
            completed_batch,
        )

        state_ids.update(completed_batch)

    elif len(raw_detail_rows) != len(movie_by_id) and movie_by_id:
        # Normalize a legacy/current-day file with duplicate IDs even if this
        # attempt did not need to issue any detail requests.
        _atomic_json(
            detail_path,
            {
                "file_name": f"TMDB Extract - {run_date}",
                "total_fetched": len(movie_by_id),
                "movies": list(movie_by_id.values()),
            },
        )

    completed_at = datetime.now(timezone.utc)

    metrics = {
        "started_at_utc": started.isoformat(),
        "completed_at_utc": completed_at.isoformat(),
        "duration_seconds": round(
            (completed_at - started).total_seconds(),
            3,
        ),
        "discovered_candidates": len(ids),
        "already_completed": len(already_output),
        "fetched": fetched,
        "detail_failures": detail_errors,
        "discovery_failures": discovery_errors,
        "failed": detail_errors + discovery_errors,
    }

    metrics_path = write_run_metrics(run_date, "tmdb", metrics)

    LOGGER.info(
        "TMDb extraction completed: %s",
        metrics,
        extra={
            "event": "tmdb_extraction_completed",
            "source": "tmdb",
        },
    )

    # A partial extraction must fail the Airflow task. Completed records and
    # checkpoints are already durable, so Airflow's retry resumes safely.
    if detail_errors or discovery_errors:
        raise RuntimeError(
            "TMDb extraction was partial: "
            f"{detail_errors} detail failure(s), "
            f"{discovery_errors} discovery failure(s). "
            "Successful records were saved; retry the same run date to resume."
        )

    return {
        "file_name": detail_path.name if detail_path.exists() else None,
        "total_fetched": len(movie_by_id),
        "movies": list(movie_by_id.values()),
        "metrics": metrics,
    }


def extract_tmdb(
    run_date: str | None = None,
    dry_run: bool = False,
) -> dict:
    return process_tmdb_movies_pipeline(run_date, dry_run)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_run_arguments(parser)
    args = parser.parse_args()

    extract_tmdb(args.run_date, args.dry_run)
