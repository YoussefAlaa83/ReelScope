
"""Incremental, quota-aware OMDb enrichment for TMDb movie records."""

from __future__ import annotations

import argparse
import hashlib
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
from typing import Any

import requests

from src.utils.config import OMDB_API_KEYS, RAW_DATA_DIR, REQUEST_TIMEOUT
from src.utils.extraction_state import (
    add_run_arguments,
    checkpointed_ids,
    partition_dir,
    print_dry_run,
    reserve_daily_quota,
    update_checkpoint,
    validate_run_date,
    write_run_metrics,
)

LOGGER = logging.getLogger(__name__)

OMDB_URL = "https://www.omdbapi.com/"
CHECKPOINT_INTERVAL = 250
DAILY_LIMIT_PER_KEY = 1000
REQUEST_DELAY_SECONDS = 0.2
MAX_WORKERS = 2
MAX_TRANSIENT_FAILURES = 3


def _safe_request_error(error: Exception) -> str:
    """Redact API credentials from request exception messages."""
    return re.sub(
        r"(?i)([?&](?:api_key|apikey)=)[^&\s'\"]+",
        r"\1[REDACTED]",
        str(error),
    )


def _retry_after_seconds(value: str | None, attempt: int) -> float:
    """Parse Retry-After seconds or use a bounded exponential backoff."""
    if value:
        try:
            return min(30.0, max(0.0, float(value)))
        except (TypeError, ValueError):
            pass

    return min(2 ** max(0, attempt), 8)


class _KeyPool:
    """
    Thread-safe round-robin API key allocator.

    Daily quota is reserved in small blocks. Temporarily rate-limited
    keys enter cooldown instead of being treated as permanently exhausted.
    """

    def __init__(self, keys: list[str]) -> None:
        self._condition = threading.Condition()
        self._keys = list(dict.fromkeys(
            key.strip() for key in keys
            if isinstance(key, str) and key.strip()
        ))

        self._active = set(range(len(self._keys)))
        self._requests = [0] * len(self._keys)
        self._remaining_reserved = [0] * len(self._keys)

        self._cooldown_until: dict[int, float] = {}
        self._exhausted_reason: dict[int, str] = {}
        self._next = 0

    @property
    def worker_count(self) -> int:
        with self._condition:
            return min(MAX_WORKERS, len(self._active))

    def acquire(self) -> tuple[int, str]:
        """Acquire a key, waiting for cooldowns when necessary."""
        with self._condition:
            while True:
                if not self._active:
                    raise RuntimeError(
                        "All configured OMDb API keys are exhausted."
                    )

                now = time.monotonic()
                earliest_cooldown: float | None = None

                for offset in range(len(self._keys)):
                    index = (self._next + offset) % len(self._keys)

                    if index not in self._active:
                        continue

                    cooldown = self._cooldown_until.get(index, 0.0)

                    if cooldown > now:
                        if (
                            earliest_cooldown is None
                            or cooldown < earliest_cooldown
                        ):
                            earliest_cooldown = cooldown
                        continue

                    if self._remaining_reserved[index] <= 0:
                        fingerprint = hashlib.sha256(
                            self._keys[index].encode("utf-8")
                        ).hexdigest()

                        self._remaining_reserved[index] = reserve_daily_quota(
                            fingerprint,
                            DAILY_LIMIT_PER_KEY,
                            block_size=25,
                        )

                    if self._remaining_reserved[index] <= 0:
                        self._active.remove(index)
                        self._exhausted_reason[index] = (
                            "daily_request_budget"
                        )
                        continue

                    self._remaining_reserved[index] -= 1
                    self._requests[index] += 1
                    self._next = (index + 1) % len(self._keys)

                    return index, self._keys[index]

                if not self._active:
                    raise RuntimeError(
                        "All configured OMDb API keys have exhausted "
                        "their daily request budgets."
                    )

                if earliest_cooldown is not None:
                    wait_seconds = max(
                        0.1,
                        earliest_cooldown - time.monotonic(),
                    )
                    self._condition.wait(timeout=wait_seconds)
                else:
                    # Another thread may be reserving quota or changing
                    # key availability. Re-check the pool safely.
                    self._condition.wait(timeout=0.25)

    def throttle(self, index: int, delay_seconds: float) -> None:
        """Temporarily pause a key without permanently disabling it."""
        with self._condition:
            delay = max(0.5, min(30.0, delay_seconds))

            self._cooldown_until[index] = max(
                self._cooldown_until.get(index, 0.0),
                time.monotonic() + delay,
            )

            self._condition.notify_all()

    def exhaust(self, index: int, reason: str) -> None:
        """Permanently disable a key for the current run."""
        with self._condition:
            self._active.discard(index)
            self._exhausted_reason[index] = reason
            self._condition.notify_all()

    def metrics(self) -> dict[str, Any]:
        with self._condition:
            result = {
                f"key_{i + 1}_requests": count
                for i, count in enumerate(self._requests)
            }

            result["keys_exhausted"] = len(self._exhausted_reason)
            result["keys_active"] = len(self._active)

            return result


class _RequestLimiter:
    """Serialize request starts to maintain a global minimum interval."""

    def __init__(
        self,
        interval: float = REQUEST_DELAY_SECONDS,
    ) -> None:
        self.interval = max(0.0, interval)
        self.lock = threading.Lock()
        self.next_at = 0.0

    def wait(self) -> None:
        with self.lock:
            delay = self.next_at - time.monotonic()

            if delay > 0:
                time.sleep(delay)

            self.next_at = time.monotonic() + self.interval


_thread_local = threading.local()


def _session() -> requests.Session:
    """Return one reusable HTTP session per worker thread."""
    session = getattr(_thread_local, "session", None)

    if session is None:
        session = requests.Session()
        _thread_local.session = session

    return session


def _atomic_json(path: Path, payload: Any) -> None:
    """Write JSON atomically without exposing a partially written file."""
    path.parent.mkdir(parents=True, exist_ok=True)

    temporary = path.with_name(
        f"{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )

    try:
        with temporary.open(
            "w",
            encoding="utf-8",
            newline="\n",
        ) as handle:
            json.dump(
                payload,
                handle,
                ensure_ascii=False,
                indent=4,
            )
            handle.flush()
            os.fsync(handle.fileno())

        os.replace(temporary, path)

    finally:
        if temporary.exists():
            temporary.unlink(missing_ok=True)


def _record_id(record: dict) -> str | None:
    value = record.get("imdbID") or record.get("imdb_id")

    if isinstance(value, str) and value.strip():
        return value.strip()

    return None


def _load_records(path: Path) -> list[dict]:
    """Load previously saved OMDb records for the current partition."""
    if not path.exists():
        return []

    try:
        payload = json.loads(path.read_text(encoding="utf-8"))

    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            f"Could not read OMDb resume file: {path}"
        ) from exc

    if not isinstance(payload, dict):
        raise ValueError(
            f"Invalid OMDb output structure in {path}"
        )

    rows = payload.get("movies", [])

    if not isinstance(rows, list):
        raise ValueError(
            f"OMDb movies field must be a list in {path}"
        )

    return [
        row for row in rows
        if isinstance(row, dict)
    ]


def _tmdb_records() -> tuple[list[dict], list[Path]]:
    """
    Read local TMDb detail partitions.

    No Azure restore or remote storage is used.
    """
    files = sorted(
        path
        for path in RAW_DATA_DIR.rglob(
            "tmdb_detailed_movies_*.json"
        )
        if path.is_file()
    )

    latest: dict[str, dict] = {}

    for path in files:
        try:
            payload = json.loads(
                path.read_text(encoding="utf-8")
            )

        except (OSError, json.JSONDecodeError):
            LOGGER.exception(
                "Could not read TMDb input %s",
                path,
            )
            continue

        if not isinstance(payload, dict):
            LOGGER.warning(
                "Skipping TMDb input with invalid structure: %s",
                path,
            )
            continue

        rows = payload.get("movies", [])

        if not isinstance(rows, list):
            LOGGER.warning(
                "Skipping TMDb input with invalid movies field: %s",
                path,
            )
            continue

        for row in rows:
            if not isinstance(row, dict):
                continue

            imdb_id = row.get("imdb_id")

            if (
                isinstance(imdb_id, str)
                and imdb_id.strip().startswith("tt")
            ):
                latest[imdb_id.strip()] = row

    return list(latest.values()), files


def _fetch_record(
    imdb_id: str,
    keys: _KeyPool,
    limiter: _RequestLimiter,
) -> tuple[str, dict | None]:
    """Fetch one OMDb record with bounded retries and key rotation."""
    transient_failures = 0

    while True:
        key_index, key = keys.acquire()

        limiter.wait()

        try:
            response = _session().get(
                OMDB_URL,
                params={
                    "i": imdb_id,
                    "apikey": key,
                },
                timeout=REQUEST_TIMEOUT,
            )

        except requests.RequestException as exc:
            transient_failures += 1

            if transient_failures >= MAX_TRANSIENT_FAILURES:
                LOGGER.error(
                    "OMDb transient request failure for imdb_id=%s: %s",
                    imdb_id,
                    _safe_request_error(exc),
                )
                raise

            delay = min(
                2 ** (transient_failures - 1),
                4,
            )
            time.sleep(delay)
            continue

        if response.status_code == 401:
            keys.exhaust(key_index, "http_401")

            LOGGER.warning(
                "OMDb rejected an API key with HTTP 401; rotating key."
            )
            continue

        if response.status_code == 429:
            transient_failures += 1

            delay = _retry_after_seconds(
                response.headers.get("Retry-After"),
                transient_failures,
            )

            keys.throttle(key_index, delay)

            LOGGER.warning(
                "OMDb rate limit reached for a key; cooldown %.1fs.",
                delay,
            )

            if transient_failures >= MAX_TRANSIENT_FAILURES:
                raise requests.HTTPError(
                    f"OMDb HTTP 429 for imdb_id={imdb_id}",
                    response=response,
                )

            continue

        if response.status_code in (500, 502, 503, 504):
            transient_failures += 1

            if transient_failures >= MAX_TRANSIENT_FAILURES:
                response.raise_for_status()

            time.sleep(
                min(2 ** (transient_failures - 1), 4)
            )
            continue

        response.raise_for_status()

        try:
            record = response.json()

        except ValueError as exc:
            raise ValueError(
                f"OMDb returned invalid JSON for {imdb_id}"
            ) from exc

        if not isinstance(record, dict):
            raise ValueError(
                f"OMDb returned an unexpected response for {imdb_id}"
            )

        if record.get("Response") == "False":
            error = str(record.get("Error", "")).strip()
            normalized_error = error.casefold()

            if (
                "request limit reached" in normalized_error
                or "invalid api key" in normalized_error
            ):
                keys.exhaust(
                    key_index,
                    "api_request_limit"
                    if "request limit reached" in normalized_error
                    else "invalid_api_key",
                )

                LOGGER.warning(
                    "OMDb API key cannot be used; rotating to another key."
                )
                continue

            if normalized_error == "movie not found!":
                return "not_found", None

            raise ValueError(
                f"OMDb rejected imdb_id={imdb_id}: {error}"
            )

        return "ok", record


def _save_outputs(
    output_path: Path,
    skipped_path: Path,
    run_date: str,
    records: dict[str, dict],
    not_found: set[str],
) -> None:
    """Persist successful records and confirmed missing IDs separately."""
    if records:
        _atomic_json(
            output_path,
            {
                "file_name": f"OMDb Extract - {run_date}",
                "total_fetched": len(records),
                "movies": list(records.values()),
            },
        )

    if not_found:
        _atomic_json(
            skipped_path,
            {
                "not_found_ids": sorted(not_found),
            },
        )


def _load_not_found(path: Path) -> set[str]:
    if not path.exists():
        return set()

    try:
        payload = json.loads(
            path.read_text(encoding="utf-8")
        )

        if not isinstance(payload, dict):
            raise ValueError("Expected a JSON object.")

        values = payload.get("not_found_ids", [])

        if not isinstance(values, list):
            raise ValueError("not_found_ids must be a list.")

        return {
            str(value).strip()
            for value in values
            if str(value).strip()
        }

    except (OSError, json.JSONDecodeError, ValueError) as exc:
        raise RuntimeError(
            f"Could not read OMDb not-found file: {path}"
        ) from exc


def process_omdb_movies_pipeline(
    run_date: str | None = None,
    dry_run: bool = False,
) -> dict:
    run_date = validate_run_date(
        run_date or datetime.now(timezone.utc).date().isoformat()
    )

    started = datetime.now(timezone.utc)

    state_ids = checkpointed_ids("omdb")

    tmdb_rows, tmdb_files = _tmdb_records()

    if not tmdb_files:
        raise FileNotFoundError(
            "No TMDb detail partitions found under the local raw data directory."
        )

    candidate_by_id = {
        row["imdb_id"].strip(): row
        for row in tmdb_rows
        if (
            isinstance(row.get("imdb_id"), str)
            and row["imdb_id"].strip().startswith("tt")
        )
    }

    outdir = partition_dir(run_date, create=False)

    output_path = outdir / f"omdb_movies_{run_date}.json"
    skipped_path = outdir / f"omdb_skipped_ids_{run_date}.json"

    records: dict[str, dict] = {}

    for row in _load_records(output_path):
        imdb_id = _record_id(row)

        if imdb_id:
            records[imdb_id] = row

    not_found = _load_not_found(skipped_path)

    completed_output_ids = set(records) | not_found

    # Repair checkpoint state from durable output files.
    state_ids |= completed_output_ids

    candidates = set(candidate_by_id)

    skipped_count = len(candidates & state_ids)

    if dry_run:
        print_dry_run(
            "OMDb",
            len(candidates),
            skipped_count,
        )

        return {
            "source": "omdb",
            "candidate_count": len(candidates),
            "skipped_count": skipped_count,
        }

    if completed_output_ids:
        update_checkpoint(
            "omdb",
            completed_output_ids,
        )

    pending = [
        imdb_id
        for imdb_id in candidate_by_id
        if imdb_id not in state_ids
    ]

    keys = _KeyPool(list(OMDB_API_KEYS))

    if pending and keys.worker_count == 0:
        raise ValueError(
            "OMDB_API_KEYS (or OMDB_API_KEY) must configure "
            "at least one API key."
        )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    limiter = _RequestLimiter()

    batch_ids: list[str] = []
    failed_ids: list[str] = []

    fetched = 0

    def flush_checkpoint() -> None:
        """Save output files before marking IDs as completed."""
        if not batch_ids:
            return

        _save_outputs(
            output_path,
            skipped_path,
            run_date,
            records,
            not_found,
        )

        update_checkpoint(
            "omdb",
            batch_ids,
        )

        batch_ids.clear()

    if pending:
        with ThreadPoolExecutor(
            max_workers=min(MAX_WORKERS, keys.worker_count),
            thread_name_prefix="omdb",
        ) as pool:

            futures = {
                pool.submit(
                    _fetch_record,
                    imdb_id,
                    keys,
                    limiter,
                ): imdb_id
                for imdb_id in pending
            }

            for future in as_completed(futures):
                imdb_id = futures[future]

                try:
                    result, record = future.result()

                    if result == "not_found":
                        not_found.add(imdb_id)
                        batch_ids.append(imdb_id)

                    elif record is not None:
                        records[imdb_id] = record
                        batch_ids.append(imdb_id)
                        fetched += 1

                except (
                    requests.RequestException,
                    ValueError,
                    RuntimeError,
                ) as exc:
                    failed_ids.append(imdb_id)

                    LOGGER.error(
                        "OMDb extraction failed for imdb_id=%s: %s",
                        imdb_id,
                        _safe_request_error(exc),
                    )

                if len(batch_ids) >= CHECKPOINT_INTERVAL:
                    flush_checkpoint()

    # Persist the final successful batch before reporting failures.
    flush_checkpoint()

    completed_at = datetime.now(timezone.utc)

    metrics = {
        "started_at_utc": started.isoformat(),
        "completed_at_utc": completed_at.isoformat(),
        "duration_seconds": round(
            (completed_at - started).total_seconds(),
            3,
        ),
        "candidates": len(candidates),
        "already_completed": skipped_count,
        "pending": len(pending),
        "fetched": fetched,
        "not_found": len(not_found),
        "failed": len(failed_ids),
        "failed_ids_sample": failed_ids[:20],
        **keys.metrics(),
    }

    metrics_path = write_run_metrics(
        run_date,
        "omdb",
        metrics,
    )

    LOGGER.info(
        "OMDb extraction completed: %s",
        metrics,
        extra={
            "event": "omdb_extraction_completed",
            "source": "omdb",
        },
    )

    if failed_ids:
        raise RuntimeError(
            f"OMDb extraction incomplete: {len(failed_ids)} "
            f"movie(s) failed. Successful records were saved; "
            f"failed IDs remain eligible for the next run. "
            f"Metrics: {metrics_path}"
        )

    return {
        "file_name": output_path.name if records else None,
        "total_fetched": len(records),
        "movies": list(records.values()),
        "metrics": metrics,
    }


def extract_omdb(
    run_date: str | None = None,
    dry_run: bool = False,
) -> dict:
    return process_omdb_movies_pipeline(
        run_date,
        dry_run,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    add_run_arguments(parser)

    args = parser.parse_args()

    extract_omdb(
        args.run_date,
        args.dry_run,
    )
