
"""Pipeline preflight checks and local directory initialization."""

from __future__ import annotations

from pathlib import Path

from src.utils.config import CHECKPOINT_DIR, RAW_DATA_DIR
from src.utils.extraction_state import (
    checkpointed_ids,
    ensure_state_initialized,
)


ROOT = Path(__file__).resolve().parents[2]
PROCESSED_DIR = ROOT / "data" / "processed"

_VALID_SOURCES = ("tmdb", "omdb", "bom")


def ensure_pipeline_paths() -> dict[str, Path]:
    """Ensure local pipeline directories and extraction state are valid.

    Directory creation is safe to repeat. Extraction state initialization
    and validation are delegated to extraction_state.py so that its
    cross-process locking and atomic-write behavior are preserved.
    """
    paths = {
        "raw": RAW_DATA_DIR,
        "processed": PROCESSED_DIR,
        "checkpoints": CHECKPOINT_DIR,
    }

    for path in paths.values():
        path.mkdir(parents=True, exist_ok=True)

    # Initialize only if missing; never overwrite an existing checkpoint.
    ensure_state_initialized()

    # Validate the checkpoint lists for every supported extraction source.
    for source in _VALID_SOURCES:
        checkpointed_ids(source)

    return paths
