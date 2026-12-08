from __future__ import annotations

import json
from pathlib import Path

from src.utils.config import CHECKPOINT_DIR, EXTRACTION_STATE_PATH, RAW_DATA_DIR

ROOT = Path(__file__).resolve().parents[2]
PROCESSED_DIR = ROOT / "data" / "processed"


def _default_state() -> dict:
    return {"version": 1, "sources": {"tmdb": [], "omdb": [], "bom": []}}


def ensure_pipeline_paths() -> dict[str, Path]:
    """Ensure local raw, processed, and checkpoint paths and valid state exist."""
    paths = {
        "raw": RAW_DATA_DIR,
        "processed": PROCESSED_DIR,
        "checkpoints": CHECKPOINT_DIR,
    }
    for path in paths.values():
        path.mkdir(parents=True, exist_ok=True)

    ckpt_file = EXTRACTION_STATE_PATH
    if not ckpt_file.exists():
        tmp_file = ckpt_file.with_name(f"{ckpt_file.name}.tmp")
        tmp_file.write_text(
            json.dumps(_default_state(), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp_file.replace(ckpt_file)
    else:
        raw_text = ckpt_file.read_text(encoding="utf-8").strip()
        if not raw_text:
            raise RuntimeError(f"Checkpoint file is empty: {ckpt_file}")
        try:
            parsed = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Invalid JSON in checkpoint file: {ckpt_file}") from exc
        if not isinstance(parsed, dict) or not isinstance(parsed.get("sources"), dict):
            raise ValueError(f"Invalid checkpoint structure in: {ckpt_file}")

    return paths