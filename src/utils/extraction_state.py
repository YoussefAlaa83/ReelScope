
"""Atomic shared extraction state, date partitions, and run metrics."""

from __future__ import annotations

import argparse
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

from src.utils.config import (
    CHECKPOINT_DIR,
    EXTRACTION_STATE_PATH,
    OMDB_DAILY_USAGE_PATH,
    RAW_DATA_DIR,
)

_RUN_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_VALID_SOURCES = {"tmdb", "omdb", "bom"}


# ---------------------------------------------------------------------------
# CLI arguments and date validation
# ---------------------------------------------------------------------------

def add_run_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--run-date",
        default=datetime.now(timezone.utc).date().isoformat(),
        help="Output partition date (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Count candidates without API calls or writes",
    )


def validate_run_date(value: str) -> str:
    """Validate and normalize a YYYY-MM-DD run date."""
    if not isinstance(value, str) or not _RUN_DATE.fullmatch(value):
        raise ValueError(
            f"Invalid run date {value!r}; expected YYYY-MM-DD"
        )

    try:
        return date.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise ValueError(
            f"Invalid run date {value!r}; expected YYYY-MM-DD"
        ) from exc


# ---------------------------------------------------------------------------
# Extraction checkpoint state
# ---------------------------------------------------------------------------

def _default_state() -> dict[str, Any]:
    return {
        "version": 1,
        "sources": {
            "tmdb": [],
            "omdb": [],
            "bom": [],
        },
    }


def load_state() -> dict[str, Any]:
    """Read extraction state without modifying it."""
    if not EXTRACTION_STATE_PATH.exists():
        return _default_state()

    try:
        raw_text = EXTRACTION_STATE_PATH.read_text(encoding="utf-8")

        if not raw_text.strip():
            raise RuntimeError(
                f"Extraction state file is empty: {EXTRACTION_STATE_PATH}"
            )

        state = json.loads(raw_text)

    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            f"Invalid extraction state file: {EXTRACTION_STATE_PATH}"
        ) from exc

    if not isinstance(state, dict):
        raise ValueError(
            f"Extraction state must be a JSON object: {EXTRACTION_STATE_PATH}"
        )

    if not isinstance(state.get("sources"), dict):
        raise ValueError(
            f"Extraction state must contain a sources object: "
            f"{EXTRACTION_STATE_PATH}"
        )

    return state


def checkpointed_ids(source: str) -> set[str]:
    """Return completed IDs for one extraction source."""
    state = load_state()
    values = state.get("sources", {}).get(source, [])

    if not isinstance(values, list):
        raise ValueError(
            f"Checkpoint source {source!r} must be a list"
        )

    return {
        str(value).strip()
        for value in values
        if str(value).strip()
    }


# ---------------------------------------------------------------------------
# Atomic file writes and cross-process locking
# ---------------------------------------------------------------------------

def _atomic_json(path: Path, payload: Any) -> None:
    """Write JSON atomically so interrupted writes cannot corrupt the target."""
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
                indent=2,
            )
            handle.flush()
            os.fsync(handle.fileno())

        os.replace(temporary, path)

    except Exception:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _lock_path(path: Path) -> Path:
    """Return a stable system-temp lock path for the target file."""
    identity = hashlib.sha256(
        str(path.resolve()).encode("utf-8")
    ).hexdigest()

    return (
        Path(tempfile.gettempdir())
        / f"reelscope-state-{identity}.lock"
    )


@contextmanager
def _advisory_lock(path: Path):
    """Acquire a cross-process advisory lock on Windows or POSIX."""
    lock_file = _lock_path(path)
    lock_file.parent.mkdir(parents=True, exist_ok=True)

    with lock_file.open("a+b") as handle:
        if os.name == "nt":
            import msvcrt

            handle.seek(0, os.SEEK_END)

            if handle.tell() == 0:
                handle.write(b"0")
                handle.flush()

            handle.seek(0)

            while True:
                try:
                    msvcrt.locking(
                        handle.fileno(),
                        msvcrt.LK_NBLCK,
                        1,
                    )
                    break
                except OSError:
                    time.sleep(0.05)

            try:
                yield
            finally:
                handle.seek(0)
                msvcrt.locking(
                    handle.fileno(),
                    msvcrt.LK_UNLCK,
                    1,
                )

        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)

            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def ensure_state_initialized() -> dict[str, Any]:
    """Initialize extraction state if missing without overwriting existing data."""
    with _advisory_lock(EXTRACTION_STATE_PATH):
        if not EXTRACTION_STATE_PATH.exists():
            state = _default_state()
            _atomic_json(EXTRACTION_STATE_PATH, state)
            return state

        return load_state()


def update_checkpoint(
    source: str,
    ids: Iterable[str | int],
) -> None:
    """Atomically add completed IDs without removing existing entries."""
    if source not in _VALID_SOURCES:
        raise ValueError(
            f"Unknown extraction source {source!r}"
        )

    with _advisory_lock(EXTRACTION_STATE_PATH):
        state = load_state()
        sources = state.setdefault("sources", {})

        if not isinstance(sources, dict):
            raise ValueError(
                "Extraction state sources must be a JSON object"
            )

        existing = sources.get(source, [])

        if not isinstance(existing, list):
            raise ValueError(
                f"Checkpoint source {source!r} must be a list"
            )

        merged = list(existing)
        seen = {
            str(value).strip()
            for value in existing
            if str(value).strip()
        }

        for value in ids:
            normalized = str(value).strip()

            if normalized and normalized not in seen:
                merged.append(normalized)
                seen.add(normalized)

        sources[source] = merged
        state.setdefault("version", 1)

        _atomic_json(EXTRACTION_STATE_PATH, state)


# ---------------------------------------------------------------------------
# OMDb daily quota reservation
# ---------------------------------------------------------------------------

def reserve_daily_quota(
    key_fingerprint: str,
    limit: int = 1000,
    block_size: int = 25,
) -> int:
    """Atomically reserve a daily request block for one OMDb API key."""
    if not key_fingerprint or not key_fingerprint.strip():
        raise ValueError("OMDb key fingerprint cannot be empty")

    if limit < 0:
        raise ValueError("OMDb daily quota limit cannot be negative")

    if block_size <= 0:
        raise ValueError("OMDb quota block size must be positive")

    with _advisory_lock(OMDB_DAILY_USAGE_PATH):
        today = datetime.now(timezone.utc).date().isoformat()

        if OMDB_DAILY_USAGE_PATH.exists():
            try:
                raw = OMDB_DAILY_USAGE_PATH.read_text(
                    encoding="utf-8"
                )

                if not raw.strip():
                    raise ValueError("Quota state file is empty")

                state = json.loads(raw)

            except (OSError, json.JSONDecodeError, ValueError) as exc:
                raise RuntimeError(
                    f"Invalid OMDb daily quota state: "
                    f"{OMDB_DAILY_USAGE_PATH}"
                ) from exc

            if not isinstance(state, dict):
                raise ValueError(
                    "OMDb daily quota state must be a JSON object"
                )

        else:
            state = {}

        if state.get("utc_date") != today:
            state = {
                "utc_date": today,
                "reserved": {},
            }

        reserved_by_key = state.setdefault("reserved", {})

        if not isinstance(reserved_by_key, dict):
            raise ValueError(
                "OMDb quota reserved field must be a JSON object"
            )

        reserved = reserved_by_key.get(key_fingerprint, 0)

        if (
            isinstance(reserved, bool)
            or not isinstance(reserved, int)
            or reserved < 0
        ):
            raise ValueError(
                "OMDb reserved quota must be a non-negative integer"
            )

        block = min(block_size, max(0, limit - reserved))

        if block > 0:
            reserved_by_key[key_fingerprint] = reserved + block

            CHECKPOINT_DIR.mkdir(
                parents=True,
                exist_ok=True,
            )

            _atomic_json(OMDB_DAILY_USAGE_PATH, state)

        return block


# ---------------------------------------------------------------------------
# Local date-partitioned storage
# ---------------------------------------------------------------------------

def partition_dir(
    run_date: str,
    *,
    create: bool = True,
) -> Path:
    """Return the local raw-data directory for a validated run date."""
    path = RAW_DATA_DIR / validate_run_date(run_date)

    if create:
        path.mkdir(parents=True, exist_ok=True)

    return path


def resolve_source_files(
    source: str,
    pattern: str,
    *,
    restore_azure: bool = False,
) -> list[Path]:
    """Return all local files matching a pattern under data/raw."""
    # Retained for compatibility with existing extractor call signatures.
    _ = source
    _ = restore_azure

    if not RAW_DATA_DIR.exists():
        return []

    local = {
        path.resolve(): path
        for path in RAW_DATA_DIR.rglob(pattern)
        if path.is_file()
    }

    return sorted(
        local.values(),
        key=lambda path: (str(path.parent), path.name),
    )


def upload_partitioned(
    upload: Callable | None,
    path: Path,
    run_date: str,
    source: str,
) -> bool:
    """Local-only compatibility hook; no remote upload is performed."""
    _ = upload
    _ = path
    _ = source

    validate_run_date(run_date)

    return True


# ---------------------------------------------------------------------------
# Run metrics
# ---------------------------------------------------------------------------

def write_run_metrics(
    run_date: str,
    source: str,
    metrics: dict[str, Any],
) -> Path:
    """Merge one source's metrics into its date partition atomically."""
    normalized_date = validate_run_date(run_date)

    if not source or not source.strip():
        raise ValueError("Metrics source cannot be empty")

    if not isinstance(metrics, dict):
        raise TypeError("Run metrics must be a dictionary")

    path = partition_dir(normalized_date) / "run_metrics.json"

    with _advisory_lock(path):
        current: dict[str, Any] = {}

        if path.exists():
            try:
                raw = path.read_text(encoding="utf-8")

                if not raw.strip():
                    raise ValueError("Metrics file is empty")

                parsed = json.loads(raw)

            except (OSError, json.JSONDecodeError, ValueError) as exc:
                raise RuntimeError(
                    f"Invalid run metrics file: {path}"
                ) from exc

            if not isinstance(parsed, dict):
                raise ValueError(
                    f"Run metrics must contain a JSON object: {path}"
                )

            current = parsed

        current["run_date"] = normalized_date

        sources = current.get("sources", {})

        if not isinstance(sources, dict):
            raise ValueError(
                f"Run metrics sources must be a JSON object: {path}"
            )

        sources[source] = metrics
        current["sources"] = sources
        current["updated_at_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

        _atomic_json(path, current)

    return path


# ---------------------------------------------------------------------------
# Dry-run reporting
# ---------------------------------------------------------------------------

def print_dry_run(
    source: str,
    candidates: int,
    skipped: int,
) -> None:
    """Print candidate, skipped, and new-record counts."""
    print(
        f"{source} dry-run: candidates={candidates}, "
        f"checkpointed/skipped={skipped}, "
        f"new={max(candidates - skipped, 0)}"
    )
