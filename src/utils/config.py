"""Central configuration, environment loading, and logging for ReelScope.

Secrets are read from the project ``.env`` file (or the process environment).
Call :func:`load_settings` at application startup to validate required values.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_ROOT / ".env"
load_dotenv(ENV_FILE, override=False)

# Extractor settings are parsed once here so every entry point uses the same values.
TMDB_API_KEY = os.getenv("TMDB_API_KEY", "").strip()
TMDB_ACCESS_TOKEN = os.getenv("TMDB_ACCESS_TOKEN", "").strip()
TMDB_MAX_MOVIES = int(os.getenv("TMDB_MAX_MOVIES", "2000"))
OMDB_API_KEYS = [
    key.strip()
    for key in (os.getenv("OMDB_API_KEYS") or os.getenv("OMDB_API_KEY", "")).split(",")
    if key.strip()
]
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "15"))
AZURE_STORAGE_CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "").strip()
AZURE_CONTAINER_BRONZE = os.getenv("AZURE_CONTAINER_BRONZE", "bronze").strip() or "bronze"
AZURE_CONTAINER_SILVER = os.getenv("AZURE_CONTAINER_SILVER", "silver").strip() or "silver"
AZURE_CONTAINER_GOLD = os.getenv("AZURE_CONTAINER_GOLD", "gold").strip() or "gold"

DATA_DIR = PROJECT_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
CHECKPOINT_DIR = DATA_DIR / "checkpoints"
EXTRACTION_STATE_PATH = CHECKPOINT_DIR / "extraction_state.json"
OMDB_DAILY_USAGE_PATH = CHECKPOINT_DIR / "omdb_daily_usage.json"
RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)


class JsonFormatter(logging.Formatter):
    """Format log records as one JSON object per line for Airflow/container logs."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": self.formatTime(record, datefmt="%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        for key in ("event", "task_id", "source"):
            value = getattr(record, key, None)
            if value is not None:
                payload[key] = value
        return json.dumps(payload, ensure_ascii=False)


def configure_logging(level: str | None = None) -> None:
    """Configure root logging with JSON output; safe to call more than once."""
    configured_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    numeric_level = getattr(logging, configured_level, None)
    if not isinstance(numeric_level, int):
        raise ValueError(f"Invalid LOG_LEVEL {configured_level!r}; use DEBUG, INFO, WARNING, ERROR, or CRITICAL")
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(handler)
    root_logger.setLevel(numeric_level)


@dataclass(frozen=True)
class Settings:
    """Validated runtime settings for extractors and the SQL Server loader."""

    tmdb_api_key: str
    omdb_api_keys: tuple[str, ...]
    db_server: str
    db_name: str
    db_driver: str
    db_user: str | None
    db_password: str | None
    db_trusted_connection: bool
    project_root: Path = PROJECT_ROOT
    data_dir: Path = DATA_DIR
    raw_data_dir: Path = RAW_DATA_DIR


def _required(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def get_tmdb_api_key() -> str:
    """Return the validated TMDb API key without requiring unrelated DWH settings."""
    value = TMDB_API_KEY
    if not value:
        raise ValueError("Missing required environment variable: TMDB_API_KEY")
    if value.lower().startswith(("your_", "replace_with_")):
        raise ValueError("TMDB_API_KEY still contains an example placeholder")
    return value


def _boolean(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean (true/false, 1/0, yes/no, on/off)")


def _boolean_value(name: str, value: str) -> bool:
    """Parse a boolean setting value supplied by a preferred or legacy name."""
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean (true/false, 1/0, yes/no, on/off)")


def _setting_with_fallback(primary: str, legacy: str, default: str) -> str:
    """Read a nonempty current setting, fall back to its legacy name, then default."""
    for name in (primary, legacy):
        value = os.getenv(name, "").strip()
        if value:
            return value
    return default


def load_settings() -> Settings:
    """Load and validate API and SQL Server settings from environment variables.

    SQL authentication is selected when both SQLSERVER_USER and
    SQLSERVER_PASSWORD (or legacy DB_USER and DB_PASSWORD) are
    supplied. SQLSERVER_* settings take precedence over legacy DB_* names;
    Windows Trusted Connection defaults on without a complete credential pair.
    """
    tmdb_api_key = _required("TMDB_API_KEY")
    if tmdb_api_key.lower().startswith(("your_", "replace_with_")):
        raise ValueError("TMDB_API_KEY still contains an example placeholder")

    omdb_api_keys = tuple(OMDB_API_KEYS)
    if not omdb_api_keys:
        raise ValueError("OMDB_API_KEYS (or OMDB_API_KEY) must contain at least one comma-separated API key")
    if any(key.lower().startswith(("your_", "replace_with_")) for key in omdb_api_keys):
        raise ValueError("OMDB_API_KEYS contains an example placeholder")

    db_user = (
        os.getenv("SQLSERVER_USER", "").strip()
        or os.getenv("DB_USER", "").strip()
        or None
    )
    db_password = (
        os.getenv("SQLSERVER_PASSWORD")
        or os.getenv("DB_PASSWORD")
        or None
    )
    trusted_setting = _setting_with_fallback(
        "SQLSERVER_TRUSTED_CONNECTION",
        "DB_TRUSTED_CONNECTION",
        "true" if not (db_user and db_password) else "false",
    )
    trusted_name = (
        "SQLSERVER_TRUSTED_CONNECTION"
        if os.getenv("SQLSERVER_TRUSTED_CONNECTION", "").strip()
        else "DB_TRUSTED_CONNECTION"
    )
    trusted = _boolean_value(trusted_name, trusted_setting)
    if bool(db_user) != bool(db_password):
        raise ValueError(
            "Set both SQLSERVER_USER/SQLSERVER_PASSWORD "
            "(or DB_USER/DB_PASSWORD), or neither"
        )
    if trusted and db_user:
        raise ValueError(
            "Choose Trusted Connection or SQLSERVER_USER/SQLSERVER_PASSWORD, not both"
        )
    if not trusted and not db_user:
        raise ValueError(
            "SQL authentication requires SQLSERVER_USER and SQLSERVER_PASSWORD "
            "(or legacy DB_USER and DB_PASSWORD)"
        )

    return Settings(
        tmdb_api_key=tmdb_api_key,
        omdb_api_keys=omdb_api_keys,
        db_server=_setting_with_fallback("SQLSERVER_HOST", "DB_SERVER", "Youssef\\SQLEXPRESS"),
        db_name=_setting_with_fallback("SQLSERVER_DATABASE", "DB_NAME", "ReelScope_DW"),
        db_driver=_setting_with_fallback("SQLSERVER_ODBC_DRIVER", "DB_DRIVER", "auto"),
        db_user=db_user,
        db_password=db_password,
        db_trusted_connection=trusted,
    )

def get_omdb_api_keys() -> list[str]:
    """Load and validate comma-separated OMDb API keys from environment."""
    keys = list(OMDB_API_KEYS)
    if not keys:
        raise ValueError("OMDB_API_KEYS (or OMDB_API_KEY) is missing in .env")
    return keys

configure_logging()
