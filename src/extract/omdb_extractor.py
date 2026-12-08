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
    resolve_source_files,
    update_checkpoint,
    upload_partitioned,
    validate_run_date,
    write_run_metrics,
)

LOGGER = logging.getLogger(__name__)
OMDB_URL = "https://www.omdbapi.com/"
CHECKPOINT_INTERVAL = 250
DAILY_LIMIT_PER_KEY = 1000
REQUEST_DELAY_SECONDS = 0.2


def _safe_request_error(error: Exception) -> str:
    """Remove API credentials from request exception text before it reaches logs."""
    return re.sub(
        r"(?i)([?&](?:api_key|apikey)=)[^&\s'\"]+",
        r"\1[REDACTED]",
        str(error),
    )


def _retry_after_seconds(value: str | None, attempt: int) -> float:
    """Parse Retry-After seconds or cap retry backoff to a safe bound."""
    if value:
        try:
            return min(30.0, max(0.0, float(value)))
        except ValueError:
            pass
    return min(2 ** max(0, attempt), 8)


def _optional_upload_to_adls(path: Path, run_date: str) -> None:
    """Upload to ADLS only when azure_storage is available and configured."""
    try:
        from src.utils.azure_storage import upload_file_to_adls
    except ImportError:
        LOGGER.debug("azure_storage unavailable; skipping ADLS upload for %s", path)
        return
    upload_partitioned(upload_file_to_adls, path, run_date, "omdb")


class _KeyPool:
    """Thread-safe round-robin key allocator with per-run quota accounting."""

    def __init__(self, keys: list[str]) -> None:
        self._lock = threading.Lock()
        self._keys = list(dict.fromkeys(key.strip() for key in keys if key.strip()))
        self._active = set(range(len(self._keys)))
        self._requests = [0] * len(self._keys)
        self._remaining_reserved = [0] * len(self._keys)
        self._cooldown_until: dict[int, float] = {}
        self._next = 0
        self._exhausted_reason: dict[int, str] = {}

    @property
    def worker_count(self) -> int:
        return min(2, len(self._active))

    def acquire(self) -> tuple[int, str]:
        with self._lock:
            now = time.monotonic()
            for offset in range(len(self._keys)):
                index = (self._next + offset) % len(self._keys)
                if index not in self._active:
                    continue
                if self._cooldown_until.get(index, 0.0) > now:
                    continue
                if self._remaining_reserved[index] <= 0:
                    fingerprint = hashlib.sha256(self._keys[index].encode("utf-8")).hexdigest()
                    self._remaining_reserved[index] = reserve_daily_quota(
                        fingerprint, DAILY_LIMIT_PER_KEY, block_size=25
                    )
                if self._remaining_reserved[index] <= 0:
                    self._active.remove(index)
                    self._exhausted_reason[index] = "daily_request_budget"
                    continue
                self._remaining_reserved[index] -= 1
                self._requests[index] += 1
                self._next = (index + 1) % len(self._keys)
                return index, self._keys[index]
        raise RuntimeError("All configured OMDb API keys are exhausted or cooling down for this run")

    def throttle(self, index: int, delay_seconds: float) -> None:
        with self._lock:
            self._cooldown_until[index] = max(
                self._cooldown_until.get(index, 0.0),
                time.monotonic() + max(0.5, min(30.0, delay_seconds)),
            )

    def exhaust(self, index: int, reason: str) -> None:
        with self._lock:
            self._active.discard(index)
            self._exhausted_reason[index] = reason

    def metrics(self) -> dict[str, Any]:
        with self._lock:
            return {
                f"key_{i + 1}_requests": count
                for i, count in enumerate(self._requests)
            } | {
                "keys_exhausted": len(self._exhausted_reason),
                "keys_active": len(self._active),
            }


class _RequestLimiter:
    def __init__(self, interval: float = REQUEST_DELAY_SECONDS) -> None:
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
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = requests.Session()
        _thread_local.session = session
    return session


def _atomic_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=4)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def _record_id(record: dict) -> str | None:
    value = record.get("imdbID") or record.get("imdb_id")
    return value.strip() if isinstance(value, str) and value.strip() else None


def _load_records(path: Path) -> list[dict]:
    if not path.exists():
        return []
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        rows = payload.get("movies", [])
        return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []
    except (OSError, json.JSONDecodeError, AttributeError):
        LOGGER.exception("Could not read OMDb resume file %s", path)
        return []


def _tmdb_records(*, restore_azure: bool = True) -> tuple[list[dict], list[Path]]:
    files = (
        resolve_source_files("tmdb", "tmdb_detailed_movies_*.json")
        if restore_azure
        else sorted(RAW_DATA_DIR.rglob("tmdb_detailed_movies_*.json"))
    )
    latest: dict[str, dict] = {}
    for path in files:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            rows = payload.get("movies", [])
        except (OSError, json.JSONDecodeError, AttributeError):
            LOGGER.exception("Could not read TMDb input %s", path)
            continue
        if not isinstance(rows, list):
            continue
        for row in rows:
            imdb_id = row.get("imdb_id") if isinstance(row, dict) else None
            if isinstance(imdb_id, str) and imdb_id.strip().startswith("tt"):
                latest[imdb_id.strip()] = row
    return list(latest.values()), files


def _fetch_record(imdb_id: str, keys: _KeyPool, limiter: _RequestLimiter) -> tuple[str, dict | None]:
    transient_failures = 0
    while True:
        key_index, key = keys.acquire()
        limiter.wait()
        try:
            response = _session().get(OMDB_URL, params={"i": imdb_id, "apikey": key}, timeout=REQUEST_TIMEOUT)
        except requests.RequestException as exc:
            transient_failures += 1
            if transient_failures >= 3:
                LOGGER.error("OMDb transient request error for imdb_id=%s: %s", imdb_id, _safe_request_error(exc))
                raise
            time.sleep(min(2 ** (transient_failures - 1), 4))
            continue
        if response.status_code == 401:
            keys.exhaust(key_index, "http_401")
            LOGGER.warning("OMDb key rejected by HTTP 401; rotating")
            continue
        if response.status_code == 429:
            delay = _retry_after_seconds(response.headers.get("Retry-After"), transient_failures)
            keys.throttle(key_index, delay)
            transient_failures += 1
            if transient_failures >= 3:
                LOGGER.warning("OMDb rate limited (HTTP 429) for imdb_id=%s after retries", imdb_id)
                raise requests.HTTPError(f"OMDb HTTP 429 for {imdb_id}", response=response)
            LOGGER.warning("OMDb HTTP 429; cooling down key for %.1fs", delay)
            time.sleep(delay)
            continue
        if response.status_code in (500, 502, 503, 504):
            transient_failures += 1
            if transient_failures >= 3:
                response.raise_for_status()
            time.sleep(min(2 ** (transient_failures - 1), 4))
            continue
        response.raise_for_status()
        try:
            record = response.json()
        except ValueError:
            raise ValueError(f"OMDb returned invalid JSON for {imdb_id}")
        if record.get("Response") == "False":
            error = str(record.get("Error", ""))
            if "request limit reached" in error.casefold():
                keys.exhaust(key_index, "daily_request_limit")
                LOGGER.warning("OMDb key reached its request limit; rotating")
                continue
            if error.strip().casefold() == "movie not found!":
                return "not_found", None
            raise ValueError(f"OMDb rejected imdb_id={imdb_id}: {error}")
        return "ok", record


def _save_outputs(
    output_path: Path,
    skipped_path: Path,
    run_date: str,
    records: dict[str, dict],
    not_found: set[str],
) -> None:
    if records:
        _atomic_json(output_path, {
            "file_name": f"OMDb Extract - {run_date}",
            "total_fetched": len(records),
            "movies": list(records.values()),
        })
    if not_found:
        _atomic_json(skipped_path, {"not_found_ids": sorted(not_found)})


def process_omdb_movies_pipeline(run_date: str | None = None, dry_run: bool = False) -> dict:
    run_date = validate_run_date(run_date or datetime.now(timezone.utc).date().isoformat())
    started = datetime.now(timezone.utc)
    state_ids = checkpointed_ids("omdb")
    tmdb_rows, tmdb_files = _tmdb_records(restore_azure=not dry_run)
    if not tmdb_files:
        raise FileNotFoundError("No TMDb detail partitions found locally or in Azure Bronze")
    candidate_by_id = {
        row["imdb_id"].strip(): row for row in tmdb_rows
        if isinstance(row.get("imdb_id"), str) and row["imdb_id"].strip().startswith("tt")
    }
    outdir = partition_dir(run_date, create=False)
    output_path = outdir / f"omdb_movies_{run_date}.json"
    skipped_path = outdir / f"omdb_skipped_ids_{run_date}.json"
    records: dict[str, dict] = {}
    for row in _load_records(output_path):
        imdb_id = _record_id(row)
        if imdb_id:
            records[imdb_id] = row
    not_found: set[str] = set()
    if skipped_path.exists():
        try:
            not_found = {
                str(value)
                for value in json.loads(skipped_path.read_text(encoding="utf-8")).get("not_found_ids", [])
                if value
            }
        except (OSError, json.JSONDecodeError, AttributeError):
            LOGGER.exception("Could not read OMDb not-found file %s", skipped_path)
    completed_output_ids = set(records) | not_found
    state_ids |= completed_output_ids
    candidates = set(candidate_by_id)
    skipped_count = len(candidates & state_ids)
    if dry_run:
        print_dry_run("OMDb", len(candidates), skipped_count)
        return {"source": "omdb", "candidate_count": len(candidates), "skipped_count": skipped_count}

    if completed_output_ids:
        update_checkpoint("omdb", completed_output_ids)
    pending = [imdb_id for imdb_id in candidate_by_id if imdb_id not in state_ids]
    keys = _KeyPool(list(OMDB_API_KEYS))
    if pending and keys.worker_count == 0:
        raise ValueError("OMDB_API_KEYS (or OMDB_API_KEY) must configure at least one API key")
    if not pending and not records and not not_found:
        metrics = {"fetched": 0, "already_completed": skipped_count, "failed": 0, "candidates": len(candidates)}
        metrics_path = write_run_metrics(run_date, "omdb", metrics)
        _optional_upload_to_adls(metrics_path, run_date)
        return {"file_name": None, "total_fetched": 0, "movies": [], "metrics": metrics}

    output_path.parent.mkdir(parents=True, exist_ok=True)
    limiter = _RequestLimiter()
    pending_ids: list[str] = []
    failed = fetched = 0
    with ThreadPoolExecutor(max_workers=max(1, min(2, keys.worker_count)), thread_name_prefix="omdb") as pool:
        futures = {pool.submit(_fetch_record, imdb_id, keys, limiter): imdb_id for imdb_id in pending}
        for future in as_completed(futures):
            imdb_id = futures[future]
            try:
                result, record = future.result()
                if result == "not_found":
                    not_found.add(imdb_id)
                    pending_ids.append(imdb_id)
                elif record is not None:
                    records[imdb_id] = record
                    pending_ids.append(imdb_id)
                    fetched += 1
            except RuntimeError as exc:
                failed += 1
                LOGGER.error("OMDb request deferred because all keys are exhausted: %s", exc)
            except (requests.RequestException, ValueError) as exc:
                failed += 1
                LOGGER.error("OMDb extraction failed for imdb_id=%s: %s", imdb_id, _safe_request_error(exc))

            completed_successes = sum(1 for item in pending_ids if item in records or item in not_found)
            if completed_successes >= CHECKPOINT_INTERVAL:
                batch_ids = [item for item in pending_ids if item in records or item in not_found]
                _save_outputs(output_path, skipped_path, run_date, records, not_found)
                if records:
                    _optional_upload_to_adls(output_path, run_date)
                if not_found:
                    _optional_upload_to_adls(skipped_path, run_date)
                update_checkpoint("omdb", batch_ids)
                pending_ids = [item for item in pending_ids if item not in set(batch_ids)]

    if pending_ids:
        _save_outputs(output_path, skipped_path, run_date, records, not_found)
        if records:
            _optional_upload_to_adls(output_path, run_date)
        if not_found:
            _optional_upload_to_adls(skipped_path, run_date)
        update_checkpoint("omdb", pending_ids)
    elif records and (not output_path.exists() or len(_load_records(output_path)) != len(records)):
        _save_outputs(output_path, skipped_path, run_date, records, not_found)
        _optional_upload_to_adls(output_path, run_date)

    completed_at = datetime.now(timezone.utc)
    metrics = {
        "started_at_utc": started.isoformat(),
        "completed_at_utc": completed_at.isoformat(),
        "duration_seconds": round((completed_at - started).total_seconds(), 3),
        "candidates": len(candidates),
        "already_completed": skipped_count,
        "fetched": fetched,
        "not_found": len(not_found),
        "failed": failed,
        **keys.metrics(),
    }
    metrics_path = write_run_metrics(run_date, "omdb", metrics)
    _optional_upload_to_adls(metrics_path, run_date)
    LOGGER.info("OMDb extraction completed: %s", metrics, extra={"event": "omdb_extraction_completed", "source": "omdb"})
    return {
        "file_name": output_path.name if records else None,
        "total_fetched": len(records),
        "movies": list(records.values()),
        "metrics": metrics,
    }


def extract_omdb(run_date: str | None = None, dry_run: bool = False) -> dict:
    return process_omdb_movies_pipeline(run_date, dry_run)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_run_arguments(parser)
    args = parser.parse_args()
    extract_omdb(args.run_date, args.dry_run)