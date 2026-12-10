
"""Central configuration, environment loading, and logging for ReelScope.

Secrets are read from the project .env file or the process environment.
Call load_settings() at application startup to validate required values.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv


# ---------------------------------------------------------------------------
# Project paths and environment loading
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_ROOT / ".env"

# Existing process environment variables take precedence over .env.
load_dotenv(ENV_FILE, override=False)

DATA_DIR = PROJECT_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
CHECKPOINT_DIR = DATA_DIR / "checkpoints"

EXTRACTION_STATE_PATH = CHECKPOINT_DIR / "extraction_state.json"
OMDB_DAILY_USAGE_PATH = CHECKPOINT_DIR / "omdb_daily_usage.json"


def ensure_runtime_dirs() -> None:
    """Create raw-data and checkpoint directories when needed."""
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)


# ---------------------------------------------------------------------------
# Environment parsing and validation
# ---------------------------------------------------------------------------

def _split_csv_env(name: str) -> list[str]:
    """Read a comma-separated environment variable."""
    raw = os.getenv(name, "")
    return [part.strip() for part in raw.split(",") if part.strip()]


def _get_env_value(primary: str, legacy: str = "") -> str:
    """Read a primary environment variable with an optional legacy fallback."""
    value = os.getenv(primary, "").strip()

    if value:
        return value

    if legacy:
        return os.getenv(legacy, "").strip()

    return ""


def get_tmdb_api_key() -> str:
    """Return the validated TMDb API key."""
    value = os.getenv("TMDB_API_KEY", "").strip()

    if not value:
        raise ValueError(
            "Missing required environment variable: TMDB_API_KEY"
        )

    if value.lower().startswith(("your_", "replace_with_")):
        raise ValueError(
            "TMDB_API_KEY still contains an example placeholder"
        )

    return value


def get_tmdb_max_movies(default: int = 2000) -> int:
    """Return the maximum number of TMDb candidate movies."""
    raw = os.getenv("TMDB_MAX_MOVIES", str(default)).strip()

    try:
        limit = int(raw)
    except ValueError as exc:
        raise ValueError(
            "TMDB_MAX_MOVIES must be a non-negative integer"
        ) from exc

    if limit < 0:
        raise ValueError(
            "TMDB_MAX_MOVIES must be a non-negative integer"
        )

    return limit


def get_request_timeout(default: int = 15) -> int:
    """Return the HTTP request timeout in seconds."""
    raw = os.getenv("REQUEST_TIMEOUT", str(default)).strip()

    try:
        timeout = int(raw)
    except ValueError as exc:
        raise ValueError(
            "REQUEST_TIMEOUT must be a positive integer"
        ) from exc

    if timeout <= 0:
        raise ValueError(
            "REQUEST_TIMEOUT must be a positive integer"
        )

    return timeout


def get_omdb_api_keys() -> list[str]:
    """Load and validate OMDb keys, supporting the legacy singular variable."""
    keys = (
        _split_csv_env("OMDB_API_KEYS")
        or _split_csv_env("OMDB_API_KEY")
    )

    if not keys:
        raise ValueError(
            "OMDB_API_KEYS (or legacy OMDB_API_KEY) is missing in .env"
        )

    if any(
        key.lower().startswith(("your_", "replace_with_"))
        for key in keys
    ):
        raise ValueError(
            "OMDB_API_KEYS contains an example placeholder"
        )

    return keys


# ---------------------------------------------------------------------------
# Public configuration constants
# ---------------------------------------------------------------------------

TMDB_API_KEY = os.getenv("TMDB_API_KEY", "").strip()
TMDB_ACCESS_TOKEN = os.getenv("TMDB_ACCESS_TOKEN", "").strip()

TMDB_MAX_MOVIES = get_tmdb_max_movies()
REQUEST_TIMEOUT = get_request_timeout()

OMDB_API_KEYS = (
    _split_csv_env("OMDB_API_KEYS")
    or _split_csv_env("OMDB_API_KEY")
)


# Legacy compatibility exports.
# The current ReelScope pipeline uses local storage and does not use Azure.
AZURE_STORAGE_CONNECTION_STRING = ""
AZURE_CONTAINER_BRONZE = ""
AZURE_CONTAINER_SILVER = ""
AZURE_CONTAINER_GOLD = ""


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

class JsonFormatter(logging.Formatter):
    """Format log records as one JSON object per line."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": self.formatTime(
                record,
                datefmt="%Y-%m-%dT%H:%M:%S%z",
            ),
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


def configure_logging(
    level: str | None = None,
    *,
    force: bool = False,
) -> None:
    """Configure root logging with JSON output."""
    root_logger = logging.getLogger()

    if root_logger.handlers and not force:
        return

    configured_level = (
        level or os.getenv("LOG_LEVEL", "INFO")
    ).strip().upper()

    numeric_level = getattr(logging, configured_level, None)

    if not isinstance(numeric_level, int):
        raise ValueError(
            f"Invalid LOG_LEVEL {configured_level!r}; "
            "use DEBUG, INFO, WARNING, ERROR, or CRITICAL"
        )

    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())

    if force:
        root_logger.handlers.clear()

    root_logger.addHandler(handler)
    root_logger.setLevel(numeric_level)


# ---------------------------------------------------------------------------
# Validated application settings
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Settings:
    """Validated runtime settings for extractors and SQL Server loader."""

    tmdb_api_key: str
    omdb_api_keys: tuple[str, ...]

    db_server: str
    db_port: int | None
    db_name: str
    db_driver: str

    db_user: str | None
    db_password: str | None
    db_trusted_connection: bool

    project_root: Path = PROJECT_ROOT
    data_dir: Path = DATA_DIR
    raw_data_dir: Path = RAW_DATA_DIR


def _boolean_value(name: str, value: str) -> bool:
    """Parse a boolean environment setting."""
    normalized = value.strip().lower()

    if normalized in {"1", "true", "yes", "on"}:
        return True

    if normalized in {"0", "false", "no", "off"}:
        return False

    raise ValueError(
        f"{name} must be a boolean "
        "(true/false, 1/0, yes/no, on/off)"
    )


def _setting_with_fallback(
    primary: str,
    legacy: str,
    default: str,
) -> str:
    """Read a setting with support for its legacy environment name."""
    return _get_env_value(primary, legacy) or default


def load_settings() -> Settings:
    """Load and validate API and SQL Server runtime settings.

    SQLSERVER_* variables take precedence over legacy DB_* variables.

    SQL authentication is selected when both username and password
    are supplied. Otherwise, Trusted Connection defaults to enabled.
    """

    tmdb_api_key = get_tmdb_api_key()
    omdb_api_keys = tuple(get_omdb_api_keys())

    db_user = (
        os.getenv("SQLSERVER_USER", "").strip()
        or os.getenv("DB_USER", "").strip()
        or None
    )

    # Do not strip passwords: whitespace can be part of a valid password.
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

    if os.getenv("SQLSERVER_TRUSTED_CONNECTION", "").strip():
        trusted_name = "SQLSERVER_TRUSTED_CONNECTION"
    elif os.getenv("DB_TRUSTED_CONNECTION", "").strip():
        trusted_name = "DB_TRUSTED_CONNECTION"
    else:
        trusted_name = "SQLSERVER_TRUSTED_CONNECTION"

    trusted = _boolean_value(trusted_name, trusted_setting)

    if bool(db_user) != bool(db_password):
        raise ValueError(
            "Set both SQLSERVER_USER/SQLSERVER_PASSWORD "
            "(or DB_USER and DB_PASSWORD), or neither"
        )

    if trusted and db_user:
        raise ValueError(
            "Choose Trusted Connection or SQLSERVER_USER/"
            "SQLSERVER_PASSWORD, not both"
        )

    if not trusted and not db_user:
        raise ValueError(
            "SQL authentication requires SQLSERVER_USER and "
            "SQLSERVER_PASSWORD (or legacy DB_USER and DB_PASSWORD)"
        )

    db_server = _setting_with_fallback(
        "SQLSERVER_HOST",
        "DB_SERVER",
        r"Youssef\SQLEXPRESS",
    )

    raw_db_port = os.getenv("SQLSERVER_PORT", "").strip()
    db_port = None

    if raw_db_port:
        try:
            db_port = int(raw_db_port)
        except ValueError as exc:
            raise ValueError(
                "SQLSERVER_PORT must be an integer from 1 to 65535"
            ) from exc

        if not 1 <= db_port <= 65535:
            raise ValueError(
                "SQLSERVER_PORT must be an integer from 1 to 65535"
            )

        if "\\" in db_server or "," in db_server:
            raise ValueError(
                "Set SQLSERVER_PORT with a host name only; "
                "do not combine it with a SQL Server instance "
                "name or existing port"
            )

    return Settings(
        tmdb_api_key=tmdb_api_key,
        omdb_api_keys=omdb_api_keys,
        db_server=db_server,
        db_port=db_port,
        db_name=_setting_with_fallback(
            "SQLSERVER_DATABASE",
            "DB_NAME",
            "ReelScope_DW",
        ),
        db_driver=_setting_with_fallback(
            "SQLSERVER_ODBC_DRIVER",
            "DB_DRIVER",
            "auto",
        ),
        db_user=db_user,
        db_password=db_password,
        db_trusted_connection=trusted,
    )


# Configure application logging once when this module is imported.
configure_logging()
