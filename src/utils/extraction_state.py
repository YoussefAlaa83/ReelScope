"""Atomic shared extraction state, date partitions, Azure restore, and metrics."""

from __future__ import annotations

import argparse
import fnmatch
import hashlib
import json
import os
import re
import tempfile
import time
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

from src.utils.config import CHECKPOINT_DIR, EXTRACTION_STATE_PATH, OMDB_DAILY_USAGE_PATH, RAW_DATA_DIR

_RUN_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def add_run_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--run-date",
        default=datetime.now(timezone.utc).date().isoformat(),
        help="Output partition date (YYYY-MM-DD)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Count candidates without API calls or writes")


def validate_run_date(value: str) -> str:
    if not _RUN_DATE.fullmatch(value):
        raise ValueError(f"Invalid run date {value!r}; expected YYYY-MM-DD")
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise ValueError(f"Invalid run date {value!r}; expected YYYY-MM-DD") from exc


def _default_state() -> dict[str, Any]:
    return {"version": 1, "sources": {"tmdb": [], "omdb": [], "bom": []}}


def load_state() -> dict[str, Any]:
    """Read state without changing it; unknown top-level data is preserved."""
    if not EXTRACTION_STATE_PATH.exists():
        return _default_state()
    try:
        raw_text = EXTRACTION_STATE_PATH.read_text(encoding="utf-8")
        if not raw_text.strip():
            raise RuntimeError(f"Extraction state file is empty: {EXTRACTION_STATE_PATH}")
        state = json.loads(raw_text)
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Invalid extraction state file: {EXTRACTION_STATE_PATH}") from exc
    if not isinstance(state, dict) or not isinstance(state.get("sources"), dict):
        raise ValueError(f"Extraction state must contain a sources object: {EXTRACTION_STATE_PATH}")
    return state


def checkpointed_ids(source: str) -> set[str]:
    state = load_state()
    values = state.get("sources", {}).get(source, [])
    if not isinstance(values, list):
        raise ValueError(f"Checkpoint source {source!r} must be a list")
    return {str(value).strip() for value in values if str(value).strip()}


def _atomic_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def _lock_path(path: Path) -> Path:
    """Use a stable system-temp lock so state data directories remain untouched."""
    identity = hashlib.sha256(str(path.resolve()).encode("utf-8")).hexdigest()
    return Path(tempfile.gettempdir()) / f"reelscope-state-{identity}.lock"


@contextmanager
def _advisory_lock(path: Path):
    """Acquire a cross-process advisory lock on POSIX and Windows."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as handle:
        if os.name == "nt":
            import msvcrt

            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            while True:
                try:
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    time.sleep(0.05)
            try:
                yield
            finally:
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def ensure_state_initialized() -> dict[str, Any]:
    """Safely initialize extraction_state.json if missing without overwriting existing state."""
    with _advisory_lock(_lock_path(EXTRACTION_STATE_PATH)):
        if not EXTRACTION_STATE_PATH.exists():
            state = _default_state()
            _atomic_json(EXTRACTION_STATE_PATH, state)
            return state
        return load_state()


def update_checkpoint(source: str, ids: Iterable[str | int]) -> None:
    """Atomically union completed IDs, never removing existing source entries."""
    if source not in {"tmdb", "omdb", "bom"}:
        raise ValueError(f"Unknown extraction source {source!r}")
    with _advisory_lock(_lock_path(EXTRACTION_STATE_PATH)):
        state = load_state()
        sources = state.setdefault("sources", {})
        existing = sources.get(source, [])
        if not isinstance(existing, list):
            raise ValueError(f"Checkpoint source {source!r} must be a list")
        merged = list(existing)
        seen = {str(value).strip() for value in existing if str(value).strip()}
        for value in ids:
            normalized = str(value).strip()
            if normalized and normalized not in seen:
                merged.append(normalized)
                seen.add(normalized)
        sources[source] = merged
        state.setdefault("version", 1)
        _atomic_json(EXTRACTION_STATE_PATH, state)


def reserve_daily_quota(key_fingerprint: str, limit: int = 1000, block_size: int = 25) -> int:
    """Atomically reserve a small daily request block so restarts cannot exceed quota."""
    with _advisory_lock(_lock_path(OMDB_DAILY_USAGE_PATH)):
        today = datetime.now(timezone.utc).date().isoformat()
        if OMDB_DAILY_USAGE_PATH.exists():
            try:
                state = json.loads(OMDB_DAILY_USAGE_PATH.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise RuntimeError(f"Invalid OMDb daily quota state: {OMDB_DAILY_USAGE_PATH}") from exc
            if not isinstance(state, dict):
                raise ValueError("OMDb daily quota state must be a JSON object")
        else:
            state = {}
        if state.get("utc_date") != today:
            state = {"utc_date": today, "reserved": {}}
        reserved_by_key = state.setdefault("reserved", {})
        reserved = int(reserved_by_key.get(key_fingerprint, 0))
        block = max(0, min(block_size, limit - reserved))
        if block:
            reserved_by_key[key_fingerprint] = reserved + block
            CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)
            _atomic_json(OMDB_DAILY_USAGE_PATH, state)
        return block


def partition_dir(run_date: str, *, create: bool = True) -> Path:
    path = RAW_DATA_DIR / validate_run_date(run_date)
    if create:
        path.mkdir(parents=True, exist_ok=True)
    return path


def resolve_source_files(source: str, pattern: str, *, restore_azure: bool = True) -> list[Path]:
    """Return all local matching partitions, restoring missing Bronze blobs when Azure is configured.

    New blobs use ``YYYY-MM-DD/raw/<source>/...``; legacy blobs under
    ``raw/<source>/...`` are restored to the raw root. Existing local files
    are never overwritten.
    """
    local = {path.resolve() for path in RAW_DATA_DIR.rglob(pattern) if path.is_file()}
    if restore_azure:
        try:
            from src.utils.azure_storage import download_blob_to_local, list_blobs
        except ImportError:
            list_blobs = None
            download_blob_to_local = None

        if list_blobs is not None and download_blob_to_local is not None:
            for blob in list_blobs(""):
                basename = blob.name.rsplit("/", 1)[-1]
                if not fnmatch.fnmatch(basename, pattern):
                    continue
                segments = blob.name.split("/")
                if f"raw/{source}" not in "/".join(segments):
                    continue
                if len(segments) >= 4 and _RUN_DATE.fullmatch(segments[0]) and segments[1:3] == ["raw", source]:
                    target = RAW_DATA_DIR / segments[0] / basename
                else:
                    target = RAW_DATA_DIR / basename
                target_resolved = target.resolve()
                if target_resolved in local or target.exists():
                    continue
                if download_blob_to_local(blob.name, target):
                    local.add(target_resolved)
    return sorted((Path(path) for path in local), key=lambda path: (str(path.parent), path.name))


def upload_partitioned(upload: Callable, path: Path, run_date: str, source: str) -> bool:
    return bool(upload(path, f"{validate_run_date(run_date)}/raw/{source}/{path.name}"))


def write_run_metrics(run_date: str, source: str, metrics: dict[str, Any]) -> Path:
    """Merge one source's metrics into the date's run_metrics.json atomically."""
    path = partition_dir(run_date) / "run_metrics.json"
    with _advisory_lock(_lock_path(path)):
        current: dict[str, Any] = {}
        if path.exists():
            try:
                current = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                current = {}
        current.setdefault("run_date", validate_run_date(run_date))
        current.setdefault("sources", {})
        current["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
        current["sources"][source] = metrics
        _atomic_json(path, current)
    return path


def print_dry_run(source: str, candidates: int, skipped: int) -> None:
    print(f"{source} dry-run: candidates={candidates}, checkpointed/skipped={skipped}, new={max(candidates - skipped, 0)}")