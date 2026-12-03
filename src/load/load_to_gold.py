"""Incrementally load ReelScope Silver Parquet tables into Gold Delta tables.

Run in a Spark environment with Delta Lake enabled (for example, Databricks).
Each table merge is an independent Delta transaction; the full nine-table run is
not atomic. Source deletes are intentionally not propagated because Silver is
written as a snapshot and does not carry explicit CDC tombstones.
"""

from __future__ import annotations

import builtins
import logging
import os
import re
from collections.abc import Iterable
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import coalesce, col, current_timestamp, lit

try:
    from dotenv import load_dotenv

    if "__file__" in globals():
        env_path = Path(globals()["__file__"]).resolve().parents[2] / ".env"
        load_dotenv(env_path, override=False)
    else:
        load_dotenv(override=False)
except ImportError:
    # Databricks and container runtimes generally inject environment variables.
    pass


LOGGER = logging.getLogger(__name__)
AUDIT_COLUMNS = ("dw_created_at", "dw_updated_at")

# Parent dimensions are loaded before the fact and bridge tables.
TABLE_KEYS: dict[str, list[str]] = {
    "dim_date": ["date_key"],
    "dim_distributor": ["distributor_key"],
    "dim_genre": ["genre_id"],
    "dim_production_company": ["company_id"],
    "dim_person": ["person_id"],
    "fact_movies": ["imdb_id"],
    "bridge_movie_genre": ["imdb_id", "genre_id"],
    "bridge_movie_company": ["imdb_id", "company_id"],
    "bridge_movie_cast_crew": ["imdb_id", "person_id", "role"],
}

ZORDER_TABLES = {
    "fact_movies": "imdb_id",
    "dim_person": "person_id",
    "bridge_movie_cast_crew": "imdb_id",
}

EMPTY_ALLOWED_TABLES = {
    "bridge_movie_genre",
    "bridge_movie_company",
    "bridge_movie_cast_crew",
}

# Explicit source-to-target numeric compatibility and timestamp conversions.
# The float/double-to-bigint legacy casts may drop a fractional component; Silver
# now writes fact_movies.profit as bigint so its normal path remains lossless.
SAFE_SCHEMA_CASTS = {
    ("tinyint", "smallint"),
    ("tinyint", "int"),
    ("tinyint", "bigint"),
    ("smallint", "int"),
    ("smallint", "bigint"),
    ("int", "bigint"),
    ("float", "double"),
    ("float", "bigint"),
    ("double", "bigint"),
    ("timestamp", "timestamp_ntz"),
    ("timestamp_ntz", "timestamp"),
}


def _setting(name: str, default: str) -> str:
    """Read an environment value, falling back to a same-named Databricks widget."""
    if name in os.environ:
        return os.environ[name]

    notebook_dbutils = globals().get("dbutils") or getattr(builtins, "dbutils", None)
    if notebook_dbutils is not None:
        try:
            return notebook_dbutils.widgets.get(name)
        except Exception:
            pass
    return default


def _load_config() -> dict[str, str]:
    """Load and validate storage and catalog settings without logging secrets."""
    config = {
        "account": (
            _setting("AZURE_STORAGE_ACCOUNT_NAME", "reelscopedatalake2026").strip()
            or "reelscopedatalake2026"
        ),
        "silver_container": (
            _setting("AZURE_CONTAINER_SILVER", "silver").strip().strip("/") or "silver"
        ),
        "gold_container": (
            _setting("AZURE_CONTAINER_GOLD", "gold").strip().strip("/") or "gold"
        ),
        "silver_prefix": _setting("SILVER_OUTPUT_PREFIX", "").strip().strip("/"),
        "gold_schema": _setting("GOLD_SCHEMA_NAME", "reelscope_gold").strip() or "reelscope_gold",
    }
    for name in ("account", "silver_container", "gold_container"):
        if not config[name] or "/" in config[name]:
            raise ValueError(f"Invalid storage setting for {name}")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", config["gold_schema"]):
        raise ValueError("GOLD_SCHEMA_NAME must be a simple SQL identifier")
    return config


def _quote_identifier(identifier: str) -> str:
    """Quote a Spark SQL identifier, escaping embedded backticks."""
    return "`" + identifier.replace("`", "``") + "`"


def _qualified_name(schema: str, table: str) -> str:
    return f"{_quote_identifier(schema)}.{_quote_identifier(table)}"


def _silver_base(config: dict[str, str]) -> str:
    return (
        f"abfss://{config['silver_container']}@{config['account']}"
        ".dfs.core.windows.net"
    )


def _gold_base(config: dict[str, str]) -> str:
    return (
        f"abfss://{config['gold_container']}@{config['account']}"
        ".dfs.core.windows.net"
    )


def _resolve_silver_path(
    spark: SparkSession, config: dict[str, str], table: str
) -> str:
    """Prefer the Silver directory, falling back to a legacy .parquet file.

    Serverless may restrict direct Hadoop FileSystem/JVM access. In that case,
    Spark's supported Parquet reader is used to check each candidate.
    """
    prefix = f"{config['silver_prefix']}/" if config["silver_prefix"] else ""
    base = _silver_base(config)
    candidates = (
        f"{base}/{prefix}{table}",
        f"{base}/{prefix}{table}.parquet",
    )
    try:
        hadoop_path = spark._jvm.org.apache.hadoop.fs.Path
        for index, candidate in enumerate(candidates):
            path = hadoop_path(candidate)
            filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
            if (index == 0 and filesystem.isDirectory(path)) or (
                index == 1 and filesystem.isFile(path)
            ):
                return candidate
    except Exception:
        LOGGER.debug(
            "Direct Hadoop path inspection unavailable; checking Silver inputs via Spark",
            exc_info=True,
            extra={"event": "silver_path_jvm_check_unavailable", "table": table},
        )

    directory_error: Exception | None = None
    try:
        # Accessing the schema lists and opens the Parquet directory without
        # collecting its rows, and also works with Serverless storage access.
        spark.read.parquet(candidates[0]).schema
        return candidates[0]
    except Exception as exc:
        directory_error = exc

    try:
        spark.read.parquet(candidates[1]).schema
        return candidates[1]
    except Exception as legacy_error:
        raise FileNotFoundError(
            f"Could not read Silver Parquet input for {table!r}. Checked: "
            + ", ".join(candidates)
            + f". Directory read error: {directory_error}"
        ) from legacy_error


def _find_column_case_insensitive(columns: Iterable[str], wanted: str) -> str | None:
    return next((name for name in columns if name.casefold() == wanted.casefold()), None)


def validate_data_quality(
    df: DataFrame, table_name: str, pk_cols: list[str]
) -> int:
    """Validate schema, allowed emptiness, null keys, and duplicate keys.

    This gate runs before any deduplication. Duplicate keys are a hard failure
    so the merge never chooses an arbitrary source row.
    """
    missing = [column_name for column_name in pk_cols if column_name not in df.columns]
    if missing:
        raise ValueError(
            f"DQ failed for {table_name}: missing key columns {missing}; "
            f"available columns are {df.columns}"
        )

    total_rows = df.count()
    if total_rows == 0 and table_name not in EMPTY_ALLOWED_TABLES:
        raise ValueError(f"DQ failed for {table_name}: expected non-empty input")

    null_predicate = None
    for key in pk_cols:
        predicate = col(key).isNull()
        null_predicate = predicate if null_predicate is None else (null_predicate | predicate)
    null_count = df.filter(null_predicate).count() if null_predicate is not None else 0
    if null_count:
        raise ValueError(
            f"DQ failed for {table_name}: {null_count} rows contain a NULL primary-key value"
        )

    distinct_keys = df.select(*pk_cols).distinct().count()
    duplicate_count = total_rows - distinct_keys
    if duplicate_count:
        raise ValueError(
            f"DQ failed for {table_name}: {duplicate_count} duplicate key rows on {pk_cols}"
        )
    return total_rows


def _with_audit_columns(df: DataFrame) -> DataFrame:
    """Add missing audit columns without creating case-insensitive duplicates."""
    result = df
    for audit_name in AUDIT_COLUMNS:
        if _find_column_case_insensitive(result.columns, audit_name) is None:
            result = result.withColumn(audit_name, current_timestamp())
    return result


def ensure_audit_columns(spark: SparkSession, full_table_name: str) -> list[str]:
    """Add missing audit fields to an existing Gold table and return its columns."""
    existing = spark.table(full_table_name).columns
    missing = [
        audit_name
        for audit_name in AUDIT_COLUMNS
        if _find_column_case_insensitive(existing, audit_name) is None
    ]
    if missing:
        additions = ", ".join(f"{_quote_identifier(name)} TIMESTAMP" for name in missing)
        spark.sql(f"ALTER TABLE {full_table_name} ADD COLUMNS ({additions})")
        existing = spark.table(full_table_name).columns
    return existing


def _align_and_validate_schema(
    source_df: DataFrame,
    target_df: DataFrame,
    table: str,
    pk_cols: list[str],
) -> DataFrame:
    """Align supported Silver types to Gold; reject incompatible type changes.

    Spark's integer JSON inference and the transform's explicit casts can
    produce ``int`` keys while older Gold tables contain ``bigint`` keys.
    Casting the source upward preserves values and keeps the merge condition
    and update expressions aligned with the established Gold schema.
    """
    target_by_lower = {name.casefold(): name for name in target_df.columns}
    aligned = source_df
    for source_name in source_df.columns:
        target_name = target_by_lower.get(source_name.casefold())
        if target_name is None:
            continue  # New columns may be added by Delta schema auto-merge.
        source_type = aligned.schema[source_name].dataType.simpleString().casefold()
        target_type = target_df.schema[target_name].dataType.simpleString()
        target_type_normalized = target_type.casefold()
        if source_type == target_type_normalized:
            continue
        if (source_type, target_type_normalized) in SAFE_SCHEMA_CASTS:
            aligned = aligned.withColumn(
                source_name,
                col(source_name).cast(target_type_normalized),
            )
            continue
        else:
            severity = "key " if source_name in pk_cols else ""
            raise TypeError(
                f"Schema mismatch for {table}.{source_name} ({severity}column): "
                f"Silver is {source_type}, Gold is {target_type_normalized}; "
                "only configured numeric widening and timestamp compatibility casts are supported"
            )
    return aligned


def build_change_condition(data_cols: Iterable[str]) -> str:
    """Build a null-safe OR condition for changed non-key source columns."""
    checks = [
        f"NOT (target.{_quote_identifier(name)} <=> source.{_quote_identifier(name)})"
        for name in data_cols
    ]
    return " OR ".join(checks) if checks else "false"


def _normalize_source(
    table: str, df: DataFrame, pk_cols: list[str]
) -> tuple[DataFrame, int]:
    """Check key columns, normalize nullable role, then run DQ before merge."""
    missing = [column_name for column_name in pk_cols if column_name not in df.columns]
    if missing:
        raise ValueError(
            f"DQ failed for {table}: missing key columns {missing}; available: {df.columns}"
        )
    if table == "bridge_movie_cast_crew":
        role_column = _find_column_case_insensitive(df.columns, "role")
        if role_column is None:
            raise ValueError("DQ failed for bridge_movie_cast_crew: missing role column")
        if role_column != "role":
            df = df.withColumnRenamed(role_column, "role")
        df = df.withColumn("role", coalesce(col("role"), lit("UNKNOWN")))

    source_rows = validate_data_quality(df, table, pk_cols)
    return df, source_rows


def _create_gold_schema(spark: SparkSession, schema: str, gold_base: str) -> None:
    location = gold_base.rstrip("/") + "/"
    location_literal = location.replace("'", "''")
    catalog = spark.sql("SELECT current_catalog()").first()[0]
    if str(catalog).casefold() == "hive_metastore":
        # Hive Metastore uses LOCATION for a database/schema location.
        spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS {_quote_identifier(schema)} "
            f"LOCATION '{location_literal}'"
        )
    else:
        # Unity Catalog supports managed schema locations and uses them for
        # managed table storage created with saveAsTable().
        spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS {_quote_identifier(schema)} "
            f"MANAGED LOCATION '{location_literal}'"
        )


def _load_table(
    spark: SparkSession,
    config: dict[str, str],
    table: str,
    pk_cols: list[str],
) -> dict[str, int | str]:
    """Validate and merge one Silver table into its Gold Delta table."""
    source_path = _resolve_silver_path(spark, config, table)
    source_df = spark.read.format("parquet").load(source_path)
    source_df, source_rows = _normalize_source(table, source_df, pk_cols)
    source_df = _with_audit_columns(source_df)

    full_table_name = _qualified_name(config["gold_schema"], table)
    table_exists = spark.catalog.tableExists(full_table_name)
    if not table_exists:
        (
            source_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(full_table_name)
        )
        inserted, updated = source_rows, 0
        LOGGER.info(
            "Created Gold Delta table %s from %s (%d rows)",
            full_table_name,
            source_path,
            source_rows,
            extra={"event": "gold_initial_load", "table": table},
        )
    else:
        target_columns = ensure_audit_columns(spark, full_table_name)
        source_df = _align_and_validate_schema(
            source_df,
            spark.table(full_table_name),
            table,
            pk_cols,
        )
        target_table = DeltaTable.forName(spark, full_table_name)

        merge_condition = " AND ".join(
            f"target.{_quote_identifier(key)} = source.{_quote_identifier(key)}"
            for key in pk_cols
        )
        non_key_data_columns = [
            name
            for name in source_df.columns
            if name not in pk_cols
            and name.casefold() not in {audit.casefold() for audit in AUDIT_COLUMNS}
        ]
        change_condition = build_change_condition(non_key_data_columns)
        update_mapping = {
            name: f"source.{_quote_identifier(name)}"
            for name in non_key_data_columns
        }
        target_updated_column = _find_column_case_insensitive(
            target_columns, "dw_updated_at"
        )
        if target_updated_column is None:
            raise RuntimeError(f"Audit column dw_updated_at was not added to {full_table_name}")
        update_mapping[target_updated_column] = "current_timestamp()"

        merge_builder = target_table.alias("target").merge(
            source_df.alias("source"), merge_condition
        )
        if hasattr(merge_builder, "withSchemaEvolution"):
            merge_builder = merge_builder.withSchemaEvolution()
        (
            merge_builder
            .whenMatchedUpdate(condition=change_condition, set=update_mapping)
            .whenNotMatchedInsertAll()
            .execute()
        )

        metrics = (
            target_table.history(1)
            .select("operationMetrics")
            .collect()[0]["operationMetrics"]
            or {}
        )
        inserted = int(metrics.get("numTargetRowsInserted", "0"))
        updated = int(metrics.get("numTargetRowsUpdated", "0"))
        LOGGER.info(
            "Merged Gold Delta table %s from %s: inserted=%d updated=%d",
            full_table_name,
            source_path,
            inserted,
            updated,
            extra={"event": "gold_merge_completed", "table": table},
        )

    zorder_column = ZORDER_TABLES.get(table)
    if zorder_column:
        spark.sql(
            f"OPTIMIZE {full_table_name} "
            f"ZORDER BY ({_quote_identifier(zorder_column)})"
        )
    else:
        spark.sql(f"OPTIMIZE {full_table_name}")

    return {
        "table": table,
        "source_rows": source_rows,
        "inserted_rows": inserted,
        "updated_rows": updated,
    }


def _print_summary(results: list[dict[str, int | str]]) -> None:
    """Print a fixed-width summary for all attempted tables."""
    headings = ("Table", "Source Rows", "Inserted", "Updated", "Status")
    rows = [
        (
            str(result["table"]),
            str(result.get("source_rows", "-")),
            str(result.get("inserted_rows", "-")),
            str(result.get("updated_rows", "-")),
            str(result.get("status", "OK")),
        )
        for result in results
    ]
    widths = [
        max(len(headings[i]), *(len(row[i]) for row in rows))
        for i in range(len(headings))
    ]
    line = "+-" + "-+-".join("-" * width for width in widths) + "-+"

    def format_row(values: Iterable[str]) -> str:
        return "| " + " | ".join(value.ljust(widths[i]) for i, value in enumerate(values)) + " |"

    print("\nSilver-to-Gold CDC run summary")
    print(line)
    print(format_row(headings))
    print(line)
    for row in rows:
        print(format_row(row))
    print(line)


def run_silver_to_gold(spark: SparkSession | None = None) -> list[dict[str, int | str]]:
    """Load all nine Star Schema tables in dependency order.

    The function can use a caller-provided Spark session for Airflow/notebook
    integration, or create and stop its own session when run as a script.
    """
    active_spark = spark
    if active_spark is None:
        active_spark = SparkSession.getActiveSession() or SparkSession.getDefaultSession()
    owns_spark = active_spark is None
    results: list[dict[str, int | str]] = []
    try:
        config = _load_config()
        if active_spark is None:
            active_spark = (
                SparkSession.builder.appName("ReelScope_Silver_To_Gold_CDC")
                .getOrCreate()
            )

        # Classic Spark may accept this session setting; Serverless may reject
        # it, so schema evolution is enabled per merge when the API is available.
        try:
            active_spark.conf.set(
                "spark.databricks.delta.schema.autoMerge.enabled", "true"
            )
        except Exception:
            pass

        account_key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY", "").strip()
        if account_key:
            account_host = f"{config['account']}.dfs.core.windows.net"
            try:
                active_spark.conf.set(
                    f"spark.hadoop.fs.azure.account.key.{account_host}", account_key
                )
            except Exception:
                # Serverless should use Unity Catalog storage credentials or
                # workspace identity when per-session Hadoop settings are blocked.
                LOGGER.debug(
                    "Spark session rejected account-key configuration; relying on workspace storage credentials",
                    extra={"event": "storage_session_config_unavailable"},
                )

        _create_gold_schema(active_spark, config["gold_schema"], _gold_base(config))
        for table, pk_cols in TABLE_KEYS.items():
            LOGGER.info(
                "Processing Silver table %s",
                table,
                extra={"event": "gold_table_started", "table": table},
            )
            try:
                result = _load_table(active_spark, config, table, pk_cols)
                results.append(result)
            except Exception:
                LOGGER.exception(
                    "Silver-to-Gold load failed for %s",
                    table,
                    extra={"event": "gold_table_failed", "table": table},
                )
                results.append(
                    {
                        "table": table,
                        "source_rows": "-",
                        "inserted_rows": "-",
                        "updated_rows": "-",
                        "status": "FAILED",
                    }
                )
                for remaining_table in list(TABLE_KEYS)[len(results) :]:
                    results.append(
                        {
                            "table": remaining_table,
                            "source_rows": "-",
                            "inserted_rows": "-",
                            "updated_rows": "-",
                            "status": "NOT RUN",
                        }
                    )
                raise
    except Exception:
        if not results:
            results.extend(
                {
                    "table": table,
                    "source_rows": "-",
                    "inserted_rows": "-",
                    "updated_rows": "-",
                    "status": "NOT RUN",
                }
                for table in TABLE_KEYS
            )
        raise
    finally:
        _print_summary(results)
        if owns_spark and active_spark is not None:
            active_spark.stop()

    return results


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    run_silver_to_gold()


if __name__ == "__main__":
    main()
