
"""Stage local Silver Parquet tables and incrementally merge them into SQL Server.

Run with ``python src/load/load_to_sqlserver.py`` after preparing the local
Silver Parquet files. The loader validates all Silver inputs before connecting
to SQL Server, stages each table in dependency order, performs keyed upserts,
and writes per-table audit records.

Importing this module does not connect to SQL Server.
"""

from __future__ import annotations

import os
import re
import sys
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]
PARQUET_DIR = PROJECT_ROOT / "data" / "processed"
SCHEMA_PATH = PROJECT_ROOT / "sql" / "create_dwh_schema.sql"

load_dotenv(PROJECT_ROOT / ".env", override=False)


# Column order is the local Silver Parquet contract and matches the DDL.
TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    "dim_date": (
        "date_key", "full_date", "year", "quarter", "month",
        "month_name", "decade",
    ),
    "dim_distributor": (
        "distributor_key", "distributor_name",
    ),
    "dim_genre": (
        "genre_id", "genre_name",
    ),
    "dim_production_company": (
        "company_id", "company_name", "origin_country",
    ),
    "dim_person": (
        "person_id", "person_name", "gender",
        "known_for_department", "popularity",
    ),
    "fact_movies": (
        "imdb_id", "tmdb_id", "release_date_key", "distributor_key",
        "title", "original_language", "mpaa_rating", "awards_summary",
        "poster_url", "budget", "domestic_revenue",
        "international_revenue", "worldwide_revenue", "opening_weekend",
        "oscar_wins", "total_wins", "nominations_count", "has_oscar_win",
        "budget_tier", "domestic_share_pct", "international_share_pct",
        "consensus_rating", "etl_loaded_at", "profit", "roi_percentage",
        "runtime_minutes", "tmdb_rating", "tmdb_votes", "imdb_rating",
        "imdb_votes", "metascore", "rotten_tomatoes_score", "popularity",
    ),
    "bridge_movie_genre": (
        "imdb_id", "genre_id",
    ),
    "bridge_movie_company": (
        "imdb_id", "company_id",
    ),
    "bridge_movie_cast_crew": (
        "imdb_id", "person_id", "role",
        "character_name", "billing_order",
    ),
}


TABLE_KEYS: dict[str, tuple[str, ...]] = {
    "dim_date": ("date_key",),
    "dim_distributor": ("distributor_key",),
    "dim_genre": ("genre_id",),
    "dim_production_company": ("company_id",),
    "dim_person": ("person_id",),
    "fact_movies": ("imdb_id",),
    "bridge_movie_genre": ("imdb_id", "genre_id"),
    "bridge_movie_company": ("imdb_id", "company_id"),
    "bridge_movie_cast_crew": ("imdb_id", "person_id", "role"),
}


LOAD_ORDER = (
    "dim_date",
    "dim_distributor",
    "dim_genre",
    "dim_production_company",
    "dim_person",
    "fact_movies",
    "bridge_movie_genre",
    "bridge_movie_company",
    "bridge_movie_cast_crew",
)


# ---------------------------------------------------------------------------
# SQL Server connection configuration
# ---------------------------------------------------------------------------

def _detect_driver() -> str:
    """Prefer ODBC Driver 18, then 17."""
    import pyodbc

    available = set(pyodbc.drivers())

    for candidate in (
        "ODBC Driver 18 for SQL Server",
        "ODBC Driver 17 for SQL Server",
    ):
        if candidate in available:
            return candidate

    raise RuntimeError(
        "Neither ODBC Driver 18 nor ODBC Driver 17 for SQL Server "
        "is installed. "
        f"Detected drivers: {sorted(available)}"
    )


def _connection_settings() -> tuple[
    str, str, str, bool, str | None, str | None
]:
    host = (
        os.getenv("SQLSERVER_HOST", "").strip()
        or os.getenv("DB_SERVER", "").strip()
        or "Youssef\\SQLEXPRESS"
    )

    database = (
        os.getenv("SQLSERVER_DATABASE", "").strip()
        or os.getenv("DB_NAME", "").strip()
        or "ReelScope_DW"
    )

    driver_setting = (
        os.getenv("SQLSERVER_ODBC_DRIVER", "").strip()
        or os.getenv("DB_DRIVER", "").strip()
        or "auto"
    )

    if not host or not database:
        raise ValueError(
            "SQLSERVER_HOST and SQLSERVER_DATABASE must be set"
        )

    if database != "ReelScope_DW":
        raise ValueError(
            "SQLSERVER_DATABASE must be 'ReelScope_DW' to match "
            "sql/create_dwh_schema.sql"
        )

    port = os.getenv("SQLSERVER_PORT", "").strip()

    if port:
        try:
            port_number = int(port)
        except ValueError as exc:
            raise ValueError(
                "SQLSERVER_PORT must be an integer from 1 to 65535"
            ) from exc

        if not 1 <= port_number <= 65535:
            raise ValueError(
                "SQLSERVER_PORT must be an integer from 1 to 65535"
            )

        if "\\" in host or "," in host:
            raise ValueError(
                "Set SQLSERVER_PORT with a host name only; do not combine "
                "it with a SQL Server instance name or existing port"
            )

        host = f"{host},{port_number}"

    driver = (
        _detect_driver()
        if driver_setting.casefold() in {"", "auto"}
        else driver_setting
    )

    user = (
        os.getenv("SQLSERVER_USER", "").strip()
        or os.getenv("DB_USER", "").strip()
        or None
    )

    password = (
        os.getenv("SQLSERVER_PASSWORD")
        or os.getenv("DB_PASSWORD")
        or None
    )

    if bool(user) != bool(password):
        raise ValueError(
            "Set both SQLSERVER_USER/SQLSERVER_PASSWORD or neither"
        )

    trusted_setting = (
        os.getenv("SQLSERVER_TRUSTED_CONNECTION", "").strip()
        or os.getenv("DB_TRUSTED_CONNECTION", "").strip()
        or ("false" if user and password else "true")
    )

    trusted = trusted_setting.casefold()

    if trusted not in {
        "true", "false", "1", "0", "yes", "no", "on", "off"
    }:
        raise ValueError(
            "SQLSERVER_TRUSTED_CONNECTION must be a boolean"
        )

    trusted_connection = trusted in {"true", "1", "yes", "on"}

    if trusted_connection and user:
        raise ValueError(
            "Choose Trusted Connection or SQL Server username/password, "
            "not both"
        )

    if not trusted_connection and not user:
        raise ValueError(
            "SQL authentication requires SQLSERVER_USER and "
            "SQLSERVER_PASSWORD (or legacy DB_USER and DB_PASSWORD)"
        )

    return (
        host,
        database,
        driver,
        trusted_connection,
        user,
        password,
    )


def _odbc_brace(value: str) -> str:
    """Brace an ODBC value so semicolons and closing braces remain literal."""
    return "{" + value.replace("}", "}}") + "}"


def _connection_string(
    host: str,
    database: str,
    driver: str,
    trusted_connection: bool,
    user: str | None,
    password: str | None,
) -> str:
    parts = [
        f"DRIVER={{{driver}}}",
        f"SERVER={_odbc_brace(host)}",
        f"DATABASE={_odbc_brace(database)}",
        "Encrypt=yes",
        "TrustServerCertificate=yes",
    ]

    if trusted_connection:
        parts.append("Trusted_Connection=yes")
    else:
        parts.extend(
            (
                f"UID={_odbc_brace(user or '')}",
                f"PWD={_odbc_brace(password or '')}",
            )
        )

    return ";".join(parts) + ";"


def _redact_connection_error(error: Exception) -> str:
    """Scrub ODBC credentials from driver diagnostics before displaying them."""
    message = str(error)

    message = re.sub(
        r"(?i)(\b(?:PWD|PASSWORD|UID|USER\s+ID)\s*=\s*)"
        r"(?:\{(?:[^}]|}})*\}|[^;\s]+)",
        r"\1[REDACTED]",
        message,
    )

    return re.sub(
        r"(?i)(login failed for user\s+)[^;\r\n]+",
        r"\1[REDACTED]",
        message,
    )


# ---------------------------------------------------------------------------
# SQL DDL initialization
# ---------------------------------------------------------------------------

def _split_sql_batches(script: str) -> list[str]:
    """Split SQL Server script batches on standalone GO lines."""
    return [
        batch.strip()
        for batch in re.split(
            r"(?im)^\s*GO\s*(?:--.*)?$",
            script,
        )
        if batch.strip()
    ]


def ensure_database_and_schema(
    host: str,
    database: str,
    driver: str,
    trusted_connection: bool,
    user: str | None,
    password: str | None,
) -> None:
    """Create database and idempotent schema objects from the checked-in DDL."""
    import pyodbc

    if not SCHEMA_PATH.is_file():
        raise FileNotFoundError(
            f"Warehouse DDL is missing: {SCHEMA_PATH}"
        )

    script = SCHEMA_PATH.read_text(encoding="utf-8-sig")

    master_connection = _connection_string(
        host,
        "master",
        driver,
        trusted_connection,
        user,
        password,
    )

    with pyodbc.connect(
        master_connection,
        autocommit=True,
    ) as connection:
        cursor = connection.cursor()

        for batch in _split_sql_batches(script):
            cursor.execute(batch)


# ---------------------------------------------------------------------------
# Silver input validation
# ---------------------------------------------------------------------------

def _validate_silver_inputs() -> dict[str, int]:
    """Validate all required Parquet files before connecting to SQL Server.

    This checks file existence, readability, and exact column order without
    loading all Parquet rows into memory.
    """
    row_counts: dict[str, int] = {}

    for table_name in LOAD_ORDER:
        path = PARQUET_DIR / f"{table_name}.parquet"

        if not path.is_file():
            raise FileNotFoundError(
                f"Local Silver Parquet file not found: {path}"
            )

        try:
            parquet_file = pq.ParquetFile(path)
            columns = list(parquet_file.schema_arrow.names)
            row_count = parquet_file.metadata.num_rows

        except Exception as exc:
            raise RuntimeError(
                f"Unable to read Silver Parquet metadata for "
                f"{table_name}: {path}"
            ) from exc

        expected = list(TABLE_COLUMNS[table_name])

        if columns != expected:
            raise ValueError(
                f"Unexpected Parquet schema for {table_name}: "
                f"expected {expected}, got {columns}"
            )

        row_counts[table_name] = row_count

    return row_counts


# ---------------------------------------------------------------------------
# Arrow / Python value normalization
# ---------------------------------------------------------------------------

def _to_db_value(value):
    """Normalize Arrow/Python values into SQL Server-friendly staging values."""
    if value is None:
        return None

    if isinstance(value, str) and not value.strip():
        return None

    if isinstance(value, float) and (
        value != value
        or value in (float("inf"), float("-inf"))
    ):
        return None

    if isinstance(value, Decimal) and not value.is_finite():
        return None

    item = getattr(value, "item", None)

    if callable(item):
        try:
            value = item()
        except (ValueError, TypeError):
            pass

    # pandas.NaT and equivalent timestamp sentinels are self-unequal.
    try:
        if value != value:
            return None
    except (TypeError, ValueError):
        pass

    if isinstance(value, bool):
        return "1" if value else "0"

    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)

        return value.strftime("%Y-%m-%d %H:%M:%S.%f")

    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")

    if isinstance(value, float):
        return format(Decimal(str(value)), "f")

    if isinstance(value, Decimal):
        return format(value, "f")

    return value


# ---------------------------------------------------------------------------
# Parquet loading
# ---------------------------------------------------------------------------

def _load_parquet(
    table_name: str,
) -> tuple[list[str], list[tuple], int]:
    if table_name not in TABLE_COLUMNS:
        raise ValueError(f"Unknown Silver table: {table_name}")

    path = PARQUET_DIR / f"{table_name}.parquet"

    if not path.is_file():
        raise FileNotFoundError(
            f"Local Silver Parquet file not found: {path}"
        )

    try:
        arrow_table = pq.read_table(path).combine_chunks()
    except Exception as exc:
        raise RuntimeError(
            f"Unable to read Silver Parquet table {table_name}: {path}"
        ) from exc

    columns = list(arrow_table.column_names)
    expected = list(TABLE_COLUMNS[table_name])

    if columns != expected:
        raise ValueError(
            f"Unexpected Parquet schema for {table_name}: "
            f"expected {expected}, got {columns}"
        )

    rows = [
        tuple(
            _to_db_value(record[column])
            for column in columns
        )
        for record in arrow_table.to_pylist()
    ]

    return columns, rows, len(rows)


# ---------------------------------------------------------------------------
# Gold target schema inspection
# ---------------------------------------------------------------------------

def _gold_target_types(
    table_name: str,
    columns: list[str],
) -> dict[str, str]:
    """Read the typed Gold column contract from the checked-in DDL."""
    script = SCHEMA_PATH.read_text(encoding="utf-8-sig")

    table_match = re.search(
        rf"CREATE\s+TABLE\s+dbo\.{re.escape(table_name)}\s*"
        rf"\((.*?)\);",
        script,
        re.IGNORECASE | re.DOTALL,
    )

    if not table_match:
        raise ValueError(
            f"Gold table definition not found for dbo.{table_name}"
        )

    type_pattern = (
        r"(DATETIME2\s*\(\s*\d+\s*\)|"
        r"DECIMAL\s*\(\s*\d+\s*,\s*\d+\s*\)|"
        r"NVARCHAR\s*\(\s*\d+\s*\)|"
        r"BIGINT|FLOAT|BIT|DATE)"
        r"(?=\s|,)"
    )

    body = table_match.group(1)
    target_types: dict[str, str] = {}

    for column in columns:
        column_pattern = (
            rf"(?:\[{re.escape(column)}\]|"
            rf"(?<![A-Za-z0-9_]){re.escape(column)}"
            rf"(?![A-Za-z0-9_]))"
            rf"\s+{type_pattern}"
        )

        match = re.search(
            column_pattern,
            body,
            re.IGNORECASE,
        )

        if not match:
            raise ValueError(
                f"Gold target type not found for "
                f"dbo.{table_name}.{column} in {SCHEMA_PATH}"
            )

        target_types[column] = re.sub(
            r"\s+",
            "",
            match.group(1),
        ).upper()

    return target_types


# ---------------------------------------------------------------------------
# Incremental MERGE generation
# ---------------------------------------------------------------------------

def _merge_sql(
    table_name: str,
    columns: list[str],
) -> str:
    keys = TABLE_KEYS[table_name]
    nonkeys = [
        column
        for column in columns
        if column not in keys
    ]

    target_types = _gold_target_types(
        table_name,
        columns,
    )

    def cast_source(column: str) -> str:
        return (
            f"TRY_CAST(source.[{column}] "
            f"AS {target_types[column]})"
        )

    join_predicate = " AND ".join(
        f"target.[{key}] = {cast_source(key)}"
        for key in keys
    )

    matched_clause = ""

    if nonkeys:
        difference = " OR ".join(
            f"EXISTS (SELECT {cast_source(column)} "
            f"EXCEPT SELECT target.[{column}])"
            for column in nonkeys
        )

        update_set = ",\n        ".join(
            [
                f"target.[{column}] = {cast_source(column)}"
                for column in nonkeys
            ]
            + [
                "target.[dw_updated_at] = SYSUTCDATETIME()"
            ]
        )

        matched_clause = (
            f"WHEN MATCHED AND ({difference}) THEN\n"
            f"    UPDATE SET {update_set}\n"
        )

    insert_columns = ", ".join(
        f"[{column}]"
        for column in columns
    )

    insert_values = ", ".join(
        cast_source(column)
        for column in columns
    )

    target = f"dbo.[{table_name}]"
    staging = f"stg.[{table_name}]"

    return f"""
DECLARE @merge_actions TABLE ([action] NVARCHAR(10) NOT NULL);

MERGE {target} WITH (HOLDLOCK) AS target
USING {staging} AS source
ON {join_predicate}
{matched_clause}WHEN NOT MATCHED BY TARGET THEN
    INSERT (
        {insert_columns},
        [dw_created_at],
        [dw_updated_at]
    )
    VALUES (
        {insert_values},
        SYSUTCDATETIME(),
        SYSUTCDATETIME()
    )
OUTPUT $action INTO @merge_actions ([action]);

SELECT
    COALESCE(
        SUM(CASE WHEN [action] = N'INSERT' THEN 1 ELSE 0 END),
        0
    ) AS rows_inserted,
    COALESCE(
        SUM(CASE WHEN [action] = N'UPDATE' THEN 1 ELSE 0 END),
        0
    ) AS rows_updated
FROM @merge_actions;
"""


# ---------------------------------------------------------------------------
# Staging validation
# ---------------------------------------------------------------------------

def _validate_staging_rows(
    cursor,
    table_name: str,
) -> None:
    """Reject invalid casts, oversized strings, null keys, and duplicate keys."""
    columns = list(TABLE_COLUMNS[table_name])
    target_types = _gold_target_types(table_name, columns)
    key_columns = TABLE_KEYS[table_name]

    key_sql = " + N'|' + ".join(
        f"COALESCE(CONVERT(NVARCHAR(4000), source.[{key}]), N'<NULL>')"
        for key in key_columns
    )

    staging = f"stg.[{table_name}]"

    validations: list[tuple[str, str]] = []

    for key in key_columns:
        validations.append(
            (
                f"{key}: NULL key",
                f"source.[{key}] IS NULL",
            )
        )

    for column in columns:
        target_type = target_types[column]

        nvarchar = re.fullmatch(
            r"NVARCHAR\((\d+)\)",
            target_type,
            re.IGNORECASE,
        )

        if nvarchar:
            max_length = int(nvarchar.group(1))

            invalid = (
                f"source.[{column}] IS NOT NULL AND "
                f"DATALENGTH(source.[{column}]) > {max_length * 2}"
            )

            description = (
                f"{column}: exceeds NVARCHAR({max_length})"
            )

        else:
            invalid = (
                f"source.[{column}] IS NOT NULL AND "
                f"TRY_CAST(source.[{column}] AS {target_type}) IS NULL"
            )

            description = (
                f"{column}: cannot cast to {target_type}"
            )

        validations.append((description, invalid))

    where_clause = " OR ".join(
        condition
        for _, condition in validations
    )

    case_clause = " ".join(
        f"WHEN {condition} THEN N'{description}'"
        for description, condition in validations
    )

    cursor.execute(
        f"SELECT TOP (1) {key_sql}, "
        f"CASE {case_clause} END "
        f"FROM {staging} AS source "
        f"WHERE {where_clause}"
    )

    row = cursor.fetchone()

    if row:
        raise ValueError(
            f"Pre-merge validation failed for {table_name}: "
            f"{row[1]} (key={row[0]})"
        )

    # A MERGE source must not contain multiple rows for the same key.
    group_keys = ", ".join(
        f"[{key}]"
        for key in key_columns
    )

    cursor.execute(
        f"SELECT TOP (1) {key_sql}, COUNT_BIG(*) "
        f"FROM {staging} AS source "
        f"GROUP BY {group_keys} "
        f"HAVING COUNT_BIG(*) > 1"
    )

    duplicate = cursor.fetchone()

    if duplicate:
        raise ValueError(
            f"Duplicate source key detected in {table_name}: "
            f"key={duplicate[0]}, occurrences={duplicate[1]}"
        )


def _read_merge_counts(cursor) -> tuple[int, int]:
    while cursor.description is None:
        if not cursor.nextset():
            raise RuntimeError(
                "SQL MERGE did not return insert/update counts"
            )

    row = cursor.fetchone()

    if row is None:
        raise RuntimeError(
            "SQL MERGE returned an empty insert/update count result"
        )

    return int(row[0]), int(row[1])


# ---------------------------------------------------------------------------
# ETL audit
# ---------------------------------------------------------------------------

def _audit(
    cursor,
    run_id: str,
    table_name: str,
    rows_staged: int,
    rows_inserted: int,
    rows_updated: int,
    status: str,
) -> None:
    cursor.execute(
        "INSERT dbo.etl_load_audit "
        "(run_id, run_timestamp, table_name, rows_staged, "
        "rows_inserted, rows_updated, status) "
        "VALUES (CONVERT(uniqueidentifier, ?), SYSUTCDATETIME(), "
        "?, ?, ?, ?, ?)",
        run_id,
        table_name,
        rows_staged,
        rows_inserted,
        rows_updated,
        status,
    )


# ---------------------------------------------------------------------------
# Per-table staging and merge
# ---------------------------------------------------------------------------

def _process_table(
    connection,
    run_id: str,
    table_name: str,
) -> dict[str, int | str]:
    rows_staged = 0

    try:
        columns, rows, rows_staged = _load_parquet(table_name)

        cursor = connection.cursor()

        placeholders = ", ".join(
            "?"
            for _ in columns
        )

        col_sql = ", ".join(
            f"[{column}]"
            for column in columns
        )

        stage = f"stg.[{table_name}]"

        cursor.execute(
            f"TRUNCATE TABLE {stage}"
        )

        if rows:
            cursor.fast_executemany = True

            cursor.executemany(
                f"INSERT INTO {stage} ({col_sql}) "
                f"VALUES ({placeholders})",
                rows,
            )

        _validate_staging_rows(
            cursor,
            table_name,
        )

        cursor.execute(
            _merge_sql(table_name, columns)
        )

        rows_inserted, rows_updated = _read_merge_counts(
            cursor
        )

        _audit(
            cursor,
            run_id,
            table_name,
            rows_staged,
            rows_inserted,
            rows_updated,
            "SUCCEEDED",
        )

        cursor.execute(
            f"SELECT COUNT_BIG(*) FROM dbo.[{table_name}]"
        )

        dw_rows = int(cursor.fetchone()[0])

        # Preserve the existing per-table transaction boundary.
        connection.commit()

        return {
            "table": table_name,
            "staged": rows_staged,
            "inserted": rows_inserted,
            "updated": rows_updated,
            "dw_rows": dw_rows,
        }

    except Exception:
        connection.rollback()

        # Record the failed attempt in a separate transaction.
        try:
            failure_cursor = connection.cursor()

            _audit(
                failure_cursor,
                run_id,
                table_name,
                rows_staged,
                0,
                0,
                "FAILED",
            )

            connection.commit()

        except Exception:
            connection.rollback()

        raise


# ---------------------------------------------------------------------------
# Load reporting
# ---------------------------------------------------------------------------

def _print_summary(
    results: list[dict[str, int | str]],
) -> None:
    headings = (
        "Table",
        "Staged",
        "Inserted",
        "Updated",
        "DW Row Count",
    )

    rows = [
        tuple(
            str(result[key])
            for key in (
                "table",
                "staged",
                "inserted",
                "updated",
                "dw_rows",
            )
        )
        for result in results
    ]

    widths = [
        max(
            len(headings[index]),
            *(len(row[index]) for row in rows),
        )
        for index in range(len(headings))
    ]

    border = "+-" + "-+-".join(
        "-" * width
        for width in widths
    ) + "-+"

    def format_row(values):
        return (
            "| "
            + " | ".join(
                value.ljust(widths[index])
                for index, value in enumerate(values)
            )
            + " |"
        )

    print(border)
    print(format_row(headings))
    print(border)

    for row in rows:
        print(format_row(row))

    print(border)


# ---------------------------------------------------------------------------
# Main Silver-to-Gold load
# ---------------------------------------------------------------------------

def run_local_silver_to_sqlserver() -> list[dict[str, int | str]]:
    """Validate Silver, ensure the warehouse, then stage and merge all tables."""
    import pyodbc

    # Validate every input before making any SQL Server connection.
    input_counts = _validate_silver_inputs()

    print(
        "Silver input validation passed: "
        f"{len(input_counts)} tables, "
        f"{sum(input_counts.values())} total rows"
    )

    host, database, driver, trusted, user, password = (
        _connection_settings()
    )

    ensure_database_and_schema(
        host,
        database,
        driver,
        trusted,
        user,
        password,
    )

    connection_string = _connection_string(
        host,
        database,
        driver,
        trusted,
        user,
        password,
    )

    run_id = str(uuid.uuid4())

    print(
        f"SQL Server target: {database} on {host} ({driver})"
    )

    results = []

    with pyodbc.connect(
        connection_string,
        autocommit=False,
    ) as connection:
        for table_name in LOAD_ORDER:
            result = _process_table(
                connection,
                run_id,
                table_name,
            )

            results.append(result)

            print(
                f"Loaded {table_name}: "
                f"staged={result['staged']}, "
                f"inserted={result['inserted']}, "
                f"updated={result['updated']}, "
                f"dw_rows={result['dw_rows']}"
            )

    _print_summary(results)

    return results


# ---------------------------------------------------------------------------
# Gold warehouse verification
# ---------------------------------------------------------------------------

def verify_gold_warehouse() -> dict[str, int]:
    """Check the latest nine-table audit run, fact presence, and FK integrity."""
    import pyodbc

    host, database, driver, trusted, user, password = (
        _connection_settings()
    )

    connection_string = _connection_string(
        host,
        database,
        driver,
        trusted,
        user,
        password,
    )

    expected_tables = set(LOAD_ORDER)

    try:
        connection = pyodbc.connect(
            connection_string,
            autocommit=True,
        )

    except pyodbc.Error as exc:
        raise RuntimeError(
            "SQL Server verification connection failed: "
            + _redact_connection_error(exc)
        ) from None

    with connection:
        cursor = connection.cursor()

        cursor.execute(
            "SELECT TOP (1) run_id "
            "FROM dbo.etl_load_audit "
            "GROUP BY run_id "
            "ORDER BY MAX(audit_id) DESC"
        )

        latest = cursor.fetchone()

        if latest is None:
            raise RuntimeError(
                "No SQL Server Gold load audit run was found"
            )

        run_id = str(latest[0])

        cursor.execute(
            "SELECT table_name, status "
            "FROM dbo.etl_load_audit "
            "WHERE run_id = ? "
            "ORDER BY audit_id",
            run_id,
        )

        audit_rows = cursor.fetchall()

        successful_tables = {
            row[0]
            for row in audit_rows
            if row[1] == "SUCCEEDED"
        }

        if (
            len(audit_rows) != len(expected_tables)
            or successful_tables != expected_tables
        ):
            raise RuntimeError(
                "Latest Gold audit run is incomplete or contains failures: "
                f"run_id={run_id}, "
                f"successful={sorted(successful_tables)}"
            )

        counts: dict[str, int] = {}

        for table_name in LOAD_ORDER:
            cursor.execute(
                f"SELECT COUNT_BIG(*) FROM dbo.[{table_name}]"
            )

            counts[table_name] = int(
                cursor.fetchone()[0]
            )

        if counts["fact_movies"] == 0:
            raise RuntimeError(
                "Gold data quality failed: dbo.fact_movies is empty"
            )

        unknown_key_columns = {
            "dim_date": "date_key",
            "dim_distributor": "distributor_key",
            "dim_genre": "genre_id",
            "dim_production_company": "company_id",
            "dim_person": "person_id",
        }

        for table_name, key_column in unknown_key_columns.items():
            cursor.execute(
                f"SELECT COUNT_BIG(*) "
                f"FROM dbo.[{table_name}] "
                f"WHERE [{key_column}] = -1"
            )

            sentinel_count = int(
                cursor.fetchone()[0]
            )

            if sentinel_count != 1:
                raise RuntimeError(
                    f"Gold data quality failed: dbo.{table_name} "
                    f"must contain exactly one -1 Unknown row; "
                    f"found {sentinel_count}"
                )

        integrity_queries = {
            "fact_date_orphans": (
                "SELECT COUNT_BIG(*) "
                "FROM dbo.fact_movies f "
                "LEFT JOIN dbo.dim_date d "
                "ON d.date_key = f.release_date_key "
                "WHERE f.release_date_key IS NOT NULL "
                "AND d.date_key IS NULL"
            ),
            "fact_distributor_orphans": (
                "SELECT COUNT_BIG(*) "
                "FROM dbo.fact_movies f "
                "LEFT JOIN dbo.dim_distributor d "
                "ON d.distributor_key = f.distributor_key "
                "WHERE f.distributor_key IS NOT NULL "
                "AND d.distributor_key IS NULL"
            ),
            "genre_bridge_orphans": (
                "SELECT COUNT_BIG(*) "
                "FROM dbo.bridge_movie_genre b "
                "LEFT JOIN dbo.fact_movies f "
                "ON f.imdb_id = b.imdb_id "
                "LEFT JOIN dbo.dim_genre d "
                "ON d.genre_id = b.genre_id "
                "WHERE f.imdb_id IS NULL "
                "OR d.genre_id IS NULL"
            ),
            "company_bridge_orphans": (
                "SELECT COUNT_BIG(*) "
                "FROM dbo.bridge_movie_company b "
                "LEFT JOIN dbo.fact_movies f "
                "ON f.imdb_id = b.imdb_id "
                "LEFT JOIN dbo.dim_production_company d "
                "ON d.company_id = b.company_id "
                "WHERE f.imdb_id IS NULL "
                "OR d.company_id IS NULL"
            ),
            "cast_crew_bridge_orphans": (
                "SELECT COUNT_BIG(*) "
                "FROM dbo.bridge_movie_cast_crew b "
                "LEFT JOIN dbo.fact_movies f "
                "ON f.imdb_id = b.imdb_id "
                "LEFT JOIN dbo.dim_person d "
                "ON d.person_id = b.person_id "
                "WHERE f.imdb_id IS NULL "
                "OR d.person_id IS NULL"
            ),
        }

        failures = {}

        for check_name, query in integrity_queries.items():
            cursor.execute(query)

            failures[check_name] = int(
                cursor.fetchone()[0]
            )

        if any(failures.values()):
            raise RuntimeError(
                f"Gold referential-integrity checks failed: {failures}"
            )

    print(
        f"Gold DQ/audit passed for run {run_id}: "
        f"fact_movies={counts['fact_movies']}, "
        f"tables={len(counts)}, "
        f"orphan_rows={sum(failures.values())}"
    )

    return counts


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def main() -> int:
    try:
        run_local_silver_to_sqlserver()

    except Exception as exc:
        print(
            f"SQL Server load failed: {_redact_connection_error(exc)}",
            file=sys.stderr,
        )

        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
