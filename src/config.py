"""Compatibility re-exports for the canonical configuration module.

The project implementation lives in :mod:`src.utils.config`; this module
provides the shorter :mod:`src.config` import path.
"""

from src.utils.config import (
    AZURE_CONTAINER_BRONZE,
    AZURE_CONTAINER_GOLD,
    AZURE_CONTAINER_SILVER,
    AZURE_STORAGE_CONNECTION_STRING,
    CHECKPOINT_DIR,
    DATA_DIR,
    ENV_FILE,
    EXTRACTION_STATE_PATH,
    OMDB_DAILY_USAGE_PATH,
    OMDB_API_KEYS,
    PROJECT_ROOT,
    RAW_DATA_DIR,
    REQUEST_TIMEOUT,
    TMDB_ACCESS_TOKEN,
    TMDB_API_KEY,
    TMDB_MAX_MOVIES,
    JsonFormatter,
    Settings,
    configure_logging,
    get_omdb_api_keys,
    get_tmdb_api_key,
    load_settings,
)

__all__ = [
    "AZURE_CONTAINER_BRONZE",
    "AZURE_CONTAINER_GOLD",
    "AZURE_CONTAINER_SILVER",
    "AZURE_STORAGE_CONNECTION_STRING",
    "CHECKPOINT_DIR",
    "DATA_DIR",
    "ENV_FILE",
    "EXTRACTION_STATE_PATH",
    "JsonFormatter",
    "OMDB_API_KEYS",
    "OMDB_DAILY_USAGE_PATH",
    "PROJECT_ROOT",
    "RAW_DATA_DIR",
    "REQUEST_TIMEOUT",
    "Settings",
    "TMDB_ACCESS_TOKEN",
    "TMDB_API_KEY",
    "TMDB_MAX_MOVIES",
    "configure_logging",
    "get_omdb_api_keys",
    "get_tmdb_api_key",
    "load_settings",
]
