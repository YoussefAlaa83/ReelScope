
"""Build ReelScope Silver tables from local Bronze JSON partitions."""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from src.utils.config import DATA_DIR, RAW_DATA_DIR
from src.utils.extraction_state import resolve_source_files


PROCESSED_DIR = DATA_DIR / "processed"
LOGGER = logging.getLogger(__name__)


# Explicit output contract. Keep aligned with the Gold loader.
SILVER_OUTPUT_SCHEMA = {
    "dim_date": {
        "date_key": "bigint",
        "full_date": "date",
        "year": "bigint",
        "quarter": "bigint",
        "month": "bigint",
        "month_name": "string",
        "decade": "string",
    },
    "dim_distributor": {
        "distributor_key": "bigint",
        "distributor_name": "string",
    },
    "dim_genre": {
        "genre_id": "bigint",
        "genre_name": "string",
    },
    "dim_production_company": {
        "company_id": "bigint",
        "company_name": "string",
        "origin_country": "string",
    },
    "dim_person": {
        "person_id": "bigint",
        "person_name": "string",
        "gender": "bigint",
        "known_for_department": "string",
        "popularity": "double",
    },
    "fact_movies": {
        "imdb_id": "string",
        "tmdb_id": "bigint",
        "release_date_key": "bigint",
        "distributor_key": "bigint",
        "title": "string",
        "original_language": "string",
        "mpaa_rating": "string",
        "awards_summary": "string",
        "poster_url": "string",
        "budget": "bigint",
        "domestic_revenue": "bigint",
        "international_revenue": "bigint",
        "worldwide_revenue": "bigint",
        "opening_weekend": "bigint",
        "oscar_wins": "bigint",
        "total_wins": "bigint",
        "nominations_count": "bigint",
        "has_oscar_win": "boolean",
        "budget_tier": "string",
        "domestic_share_pct": "double",
        "international_share_pct": "double",
        "consensus_rating": "double",
        "etl_loaded_at": "timestamp_ntz",
        "profit": "bigint",
        "roi_percentage": "double",
        "runtime_minutes": "bigint",
        "tmdb_rating": "double",
        "tmdb_votes": "bigint",
        "imdb_rating": "double",
        "imdb_votes": "bigint",
        "metascore": "double",
        "rotten_tomatoes_score": "double",
        "popularity": "double",
    },
    "bridge_movie_genre": {
        "imdb_id": "string",
        "genre_id": "bigint",
    },
    "bridge_movie_company": {
        "imdb_id": "string",
        "company_id": "bigint",
    },
    "bridge_movie_cast_crew": {
        "imdb_id": "string",
        "person_id": "bigint",
        "role": "string",
        "character_name": "string",
        "billing_order": "bigint",
    },
}

_INTEGER_SPARK_TYPES = {
    "tinyint",
    "smallint",
    "int",
    "bigint",
}

_NUMERIC_SPARK_TYPES = _INTEGER_SPARK_TYPES | {
    "float",
    "double",
}

_SAFE_SOURCE_TYPES = {
    "bigint": _INTEGER_SPARK_TYPES,
    "double": _NUMERIC_SPARK_TYPES,
    "timestamp_ntz": {"timestamp", "timestamp_ntz"},
    "date": {"date"},
    "string": {"string"},
    "boolean": {"boolean"},
}


# ---------------------------------------------------------------------
# Schema enforcement
# ---------------------------------------------------------------------

def enforce_silver_schema(tables):
    """Validate all Silver tables and enforce their declared column types."""

    missing_tables = set(SILVER_OUTPUT_SCHEMA) - set(tables)
    unexpected_tables = set(tables) - set(SILVER_OUTPUT_SCHEMA)

    if missing_tables or unexpected_tables:
        raise ValueError(
            "Silver table set mismatch; "
            f"missing={sorted(missing_tables)}, "
            f"unexpected={sorted(unexpected_tables)}"
        )

    enforced = {}

    for table_name, expected_columns in SILVER_OUTPUT_SCHEMA.items():
        frame = tables[table_name]

        missing_columns = set(expected_columns) - set(frame.columns)
        unexpected_columns = set(frame.columns) - set(expected_columns)

        if missing_columns or unexpected_columns:
            raise ValueError(
                f"Silver schema mismatch for {table_name}; "
                f"missing={sorted(missing_columns)}, "
                f"unexpected={sorted(unexpected_columns)}"
            )

        casts = []

        for column_name, target_type in expected_columns.items():
            source_type = (
                frame.schema[column_name]
                .dataType.simpleString()
                .casefold()
            )

            allowed_types = _SAFE_SOURCE_TYPES[target_type]

            decimal_to_double = (
                target_type == "double"
                and source_type.startswith("decimal(")
            )

            if source_type not in allowed_types and not decimal_to_double:
                raise TypeError(
                    f"Unsafe Silver cast: "
                    f"{table_name}.{column_name} "
                    f"from {source_type} to {target_type}"
                )

            casts.append(
                F.col(column_name)
                .cast(target_type)
                .alias(column_name)
            )

        enforced[table_name] = frame.select(*casts)

    return enforced


# ---------------------------------------------------------------------
# Local Bronze input
# ---------------------------------------------------------------------

def download_bronze_files(spark, local_only=False):
    """Resolve required Bronze JSON files from local storage only."""

    del spark, local_only

    sources = {
        "tmdb_detailed_movies_*.json": ("TMDb", "tmdb"),
        "omdb_movies_*.json": ("OMDb", "omdb"),
        "bom_movies_*.json": ("Box Office Mojo", "bom"),
    }

    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)

    resolved = {}

    for pattern, (source_name, source_key) in sources.items():
        paths = resolve_source_files(
            source_key,
            pattern,
            restore_azure=False,
        )

        paths = [
            path for path in paths
            if path.is_file()
        ]

        if not paths:
            raise FileNotFoundError(
                f"No local {source_name} Bronze files found. "
                f"Expected pattern {pattern!r} under {RAW_DATA_DIR}"
            )

        resolved[pattern] = [
            str(path)
            for path in paths
        ]

        LOGGER.info(
            "Resolved %s local Bronze files: %s",
            source_name,
            len(paths),
            extra={
                "event": "bronze_files_resolved",
                "source": source_name.casefold(),
            },
        )

    return resolved


def _read_latest_partition_records(spark, paths, id_column):
    """Read envelope JSON files and retain one deterministic latest record."""

    if not paths:
        raise FileNotFoundError(
            f"No input files supplied for identifier {id_column!r}"
        )

    frame = (
        spark.read
        .option("multiLine", True)
        .json(paths)
        .select(
            F.explode("movies").alias("m"),
            F.input_file_name().alias("_source_path"),
        )
        .select(
            "m.*",
            "_source_path",
        )
    )

    if id_column not in frame.columns:
        raise ValueError(
            f"Bronze files do not contain expected identifier "
            f"{id_column!r}"
        )

    directory_date = F.regexp_extract(
        F.col("_source_path"),
        r"/(\d{4}-\d{2}-\d{2})/",
        1,
    )

    filename_date = F.regexp_extract(
        F.col("_source_path"),
        r"(\d{4}-\d{2}-\d{2})",
        1,
    )

    frame = frame.withColumn(
        "_partition_date",
        F.coalesce(
            F.when(directory_date != "", directory_date),
            F.when(filename_date != "", filename_date),
            F.lit("0000-00-00"),
        ),
    )

    payload_columns = sorted(
        column
        for column in frame.columns
        if column not in {"_source_path", "_partition_date"}
    )

    payload_hash = F.sha2(
        F.to_json(
            F.struct(
                *[
                    F.col(column)
                    for column in payload_columns
                ]
            )
        ),
        256,
    )

    window = Window.partitionBy(
        F.col(id_column)
    ).orderBy(
        F.col("_partition_date").desc(),
        F.col("_source_path").asc(),
        payload_hash.asc(),
    )

    return (
        frame
        .filter(F.col(id_column).isNotNull())
        .withColumn(
            "_partition_rank",
            F.row_number().over(window),
        )
        .filter(F.col("_partition_rank") == 1)
        .drop(
            "_partition_date",
            "_partition_rank",
            "_source_path",
        )
    )


# ---------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------


def get_spark(local_only=False):
    """Create Spark session using the configured execution master."""

    master = (
        "local[*]"
        if local_only
        else os.getenv("SPARK_MASTER_URL", "local[*]").strip()
    )

    if not master:
        master = "local[*]"

    builder = (
        SparkSession.builder
        .appName("ReelScope_Silver_Transform")
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
    )

    # Only set master when explicitly running in local mode.
    # In cluster mode, spark-submit controls the master.
    if local_only:
        builder = builder.master("local[*]")

    return builder.getOrCreate()



# ---------------------------------------------------------------------
# TMDb cleaning
# ---------------------------------------------------------------------

def clean_tmdb(tmdb):
    """Validate TMDb IDs, deduplicate movies, and normalize numeric fields."""

    df = (
        tmdb
        .withColumn(
            "imdb_id",
            F.trim(F.lower(F.col("imdb_id"))),
        )
        .filter(
            F.col("imdb_id").rlike(r"^tt[0-9]+$")
        )
    )

    payload_tie = F.to_json(
        F.struct(
            *[
                F.col(column)
                for column in sorted(df.columns)
            ]
        )
    )

    window = Window.partitionBy("imdb_id").orderBy(
        F.col("vote_count").desc_nulls_last(),
        F.col("id").asc_nulls_last(),
        F.col("title").asc_nulls_last(),
        payload_tie.asc(),
    )

    df = (
        df
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    for column in ("budget", "revenue", "runtime"):
        parsed = F.expr(
            f"try_cast(cast(`{column}` as string) as bigint)"
        )

        df = df.withColumn(
            column,
            F.when(parsed > 0, parsed),
        )

    return df.withColumn(
        "release_date",
        F.to_date("release_date", "yyyy-MM-dd"),
    )


# ---------------------------------------------------------------------
# Genre dimension and bridge
# ---------------------------------------------------------------------

def build_genres(movies):
    """Build dim_genre and bridge_movie_genre."""

    genres = movies.select(
        "imdb_id",
        F.explode("genres").alias("g"),
    )

    bridge = (
        genres
        .select(
            "imdb_id",
            F.col("g.id").alias("genre_id"),
        )
        .filter(F.col("genre_id").isNotNull())
        .dropDuplicates(["imdb_id", "genre_id"])
    )

    candidates = (
        genres
        .select(
            F.col("g.id").alias("genre_id"),
            F.col("g.name").alias("genre_name"),
        )
        .filter(F.col("g.id").isNotNull())
    )

    window = Window.partitionBy("genre_id").orderBy(
        F.col("genre_name").asc_nulls_last(),
    )

    dim = (
        candidates
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    return dim, bridge


# ---------------------------------------------------------------------
# Production company dimension and bridge
# ---------------------------------------------------------------------

def build_companies(movies):
    """Build dim_production_company and bridge_movie_company."""

    companies = movies.select(
        "imdb_id",
        F.explode("production_companies").alias("c"),
    )

    bridge = (
        companies
        .select(
            "imdb_id",
            F.col("c.id").alias("company_id"),
        )
        .filter(F.col("company_id").isNotNull())
        .dropDuplicates(["imdb_id", "company_id"])
    )

    candidates = (
        companies
        .select(
            F.col("c.id").alias("company_id"),
            F.col("c.name").alias("company_name"),
            F.col("c.origin_country").alias("origin_country"),
        )
        .filter(F.col("c.id").isNotNull())
    )

    window = Window.partitionBy("company_id").orderBy(
        F.col("company_name").asc_nulls_last(),
        F.col("origin_country").asc_nulls_last(),
    )

    dim = (
        candidates
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    return dim, bridge


# ---------------------------------------------------------------------
# Person dimension and cast/crew bridge
# ---------------------------------------------------------------------

def build_people(movies):
    """Build dim_person and bridge_movie_cast_crew."""

    cast = (
        movies
        .select(
            "imdb_id",
            F.explode("credits.cast").alias("p"),
        )
        .filter(
            (F.col("p.order") < 5)
            & F.col("p.id").isNotNull()
        )
        .select(
            "imdb_id",
            F.col("p.id").alias("person_id"),
            F.col("p.name").alias("person_name"),
            F.col("p.gender").alias("gender"),
            F.col("p.known_for_department").alias(
                "known_for_department"
            ),
            F.col("p.popularity").alias("popularity"),
            F.lit("Actor").alias("role"),
            F.col("p.character").alias("character_name"),
            F.col("p.order").alias("billing_order"),
        )
    )

    crew = (
        movies
        .select(
            "imdb_id",
            F.explode("credits.crew").alias("p"),
        )
        .filter(
            (F.col("p.job") == "Director")
            & F.col("p.id").isNotNull()
        )
        .select(
            "imdb_id",
            F.col("p.id").alias("person_id"),
            F.col("p.name").alias("person_name"),
            F.col("p.gender").alias("gender"),
            F.col("p.known_for_department").alias(
                "known_for_department"
            ),
            F.col("p.popularity").alias("popularity"),
            F.lit("Director").alias("role"),
            F.lit(None).cast("string").alias("character_name"),
            F.lit(None).cast("long").alias("billing_order"),
        )
    )

    people = cast.unionByName(crew)

    bridge = (
        people
        .select(
            "imdb_id",
            "person_id",
            "role",
            "character_name",
            "billing_order",
        )
        .dropDuplicates(
            ["imdb_id", "person_id", "role"]
        )
    )

    person_dim = people.select(
        "person_id",
        "person_name",
        "gender",
        "known_for_department",
        "popularity",
    )

    person_tie = F.to_json(
        F.struct(
            *[
                F.col(column)
                for column in sorted(person_dim.columns)
            ]
        )
    )

    person_window = Window.partitionBy("person_id").orderBy(
        F.col("popularity").desc_nulls_last(),
        F.col("person_name").asc_nulls_last(),
        person_tie.asc(),
    )

    dim = (
        person_dim
        .withColumn("_rn", F.row_number().over(person_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    return dim, bridge


# ---------------------------------------------------------------------
# Date dimension
# ---------------------------------------------------------------------

def build_dim_date(movies):
    """Build one row per distinct valid movie release date."""

    dates = (
        movies
        .select("release_date")
        .filter(F.col("release_date").isNotNull())
        .dropDuplicates()
    )

    return dates.select(
        F.date_format(
            "release_date",
            "yyyyMMdd",
        ).cast("bigint").alias("date_key"),
        F.col("release_date").alias("full_date"),
        F.year("release_date").alias("year"),
        F.quarter("release_date").alias("quarter"),
        F.month("release_date").alias("month"),
        F.date_format("release_date", "MMMM").alias("month_name"),
        F.concat(
            (
                F.floor(F.year("release_date") / 10) * 10
            ).cast("string"),
            F.lit("s"),
        ).alias("decade"),
    )


# ---------------------------------------------------------------------
# Shared cleaning helpers
# ---------------------------------------------------------------------

def na(column):
    """Trim text and convert empty/N/A values to null."""

    value = F.trim(F.col(column))

    return F.when(
        (value != "") & (F.upper(value) != "N/A"),
        value,
    )


def num(column):
    """Parse numeric strings containing formatting characters."""

    return F.expr(
        "try_cast("
        f"regexp_replace(cast(`{column}` as string), '[^0-9.]', '') "
        "as double)"
    )


# ---------------------------------------------------------------------
# OMDb cleaning
# ---------------------------------------------------------------------

def clean_omdb(omdb):
    """Convert OMDb strings to typed columns and deduplicate IMDb IDs."""

    source = omdb

    if "Ratings" not in source.columns:
        source = source.withColumn(
            "Ratings",
            F.array().cast(
                "array<struct<Source:string,Value:string>>"
            ),
        )

    for column in (
        "Awards",
        "Rated",
        "Poster",
        "Metascore",
        "imdbRating",
        "imdbVotes",
        "BoxOffice",
        "imdbID",
    ):
        if column not in source.columns:
            source = source.withColumn(
                column,
                F.lit(None).cast("string"),
            )

    source = (
        source
        .withColumn(
            "_rotten_raw",
            F.get(
                F.filter(
                    F.col("Ratings"),
                    lambda rating: (
                        rating["Source"] == "Rotten Tomatoes"
                    ),
                ),
                0,
            ).getField("Value"),
        )
        .withColumn(
            "_oscar_wins",
            F.expr(
                "try_cast("
                "regexp_extract(Awards, 'Won ([0-9]+) Oscar', 1) "
                "as bigint)"
            ),
        )
        .withColumn(
            "_total_wins",
            F.expr(
                "try_cast("
                "regexp_extract(Awards, '([0-9]+) wins?', 1) "
                "as bigint)"
            ),
        )
        .withColumn(
            "_nominations_count",
            F.expr(
                "try_cast("
                "regexp_extract(Awards, '([0-9]+) nominations?', 1) "
                "as bigint)"
            ),
        )
        .withColumn(
            "_rotten_score",
            F.expr(
                "try_cast("
                "regexp_replace(_rotten_raw, '%', '') "
                "as double)"
            ),
        )
    )

    df = source.select(
        F.trim(
            F.lower(F.col("imdbID"))
        ).alias("imdb_id"),
        na("Rated").alias("omdb_rated"),
        na("Awards").alias("awards_summary"),
        na("Poster").alias("poster_url"),
        F.expr(
            "try_cast("
            "regexp_replace(cast(`Metascore` as string), '[^0-9.]', '') "
            "as double)"
        ).alias("metascore"),
        num("imdbRating").alias("imdb_rating"),
        F.expr(
            "try_cast("
            "regexp_replace(cast(`imdbVotes` as string), '[^0-9.]', '') "
            "as bigint)"
        ).alias("imdb_votes"),
        F.expr(
            "try_cast("
            "regexp_replace(cast(`BoxOffice` as string), '[^0-9.]', '') "
            "as bigint)"
        ).alias("omdb_boxoffice"),
        F.col("_rotten_score").alias("rotten_tomatoes_score"),
        F.col("_oscar_wins").alias("oscar_wins"),
        F.col("_total_wins").alias("total_wins"),
        F.col("_nominations_count").alias("nominations_count"),
    )

    payload_tie = F.to_json(
        F.struct(
            *[
                F.col(column)
                for column in sorted(df.columns)
            ]
        )
    )

    window = Window.partitionBy("imdb_id").orderBy(
        F.col("imdb_votes").desc_nulls_last(),
        F.col("imdb_rating").desc_nulls_last(),
        F.col("metascore").desc_nulls_last(),
        payload_tie.asc(),
    )

    return (
        df
        .filter(
            F.col("imdb_id").rlike(r"^tt[0-9]+$")
        )
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


# ---------------------------------------------------------------------
# Box Office Mojo cleaning
# ---------------------------------------------------------------------

def clean_bom(bom):
    """Convert BOM monetary fields and retain one record per IMDb ID."""

    def money(column):
        parsed = F.expr(
            "try_cast("
            f"regexp_replace(cast(`{column}` as string), '[^0-9]', '') "
            "as bigint)"
        )

        return F.when(parsed > 0, parsed)

    required_columns = {
        "imdb_id": "string",
        "domestic_revenue": "string",
        "international_revenue": "string",
        "worldwide_revenue": "string",
        "opening_weekend": "string",
        "distributor": "string",
        "mpaa_rating": "string",
    }

    source = bom

    for column, data_type in required_columns.items():
        if column not in source.columns:
            source = source.withColumn(
                column,
                F.lit(None).cast(data_type),
            )

    selected = source.select(
        F.trim(
            F.lower(F.col("imdb_id"))
        ).alias("imdb_id"),
        money("domestic_revenue").alias("bom_domestic"),
        money("international_revenue").alias("bom_international"),
        money("worldwide_revenue").alias("bom_worldwide"),
        money("opening_weekend").alias("opening_weekend"),
        F.when(
            F.col("distributor").isNull()
        |   (F.trim(F.col("distributor")) == "")
        |   F.upper(F.trim(F.col("distributor"))).isin(
                "N/A", "NA", "TBD", "UNKNOWN", "-", "—"
            ),
            F.lit(None).cast("string"),
        ).otherwise(
            F.trim(F.col("distributor"))
        ).alias("distributor"),
        na("mpaa_rating").alias("bom_mpaa"),
    )

    payload_tie = F.to_json(
        F.struct(
            *[
                F.col(column)
                for column in sorted(selected.columns)
            ]
        )
    )

    window = Window.partitionBy("imdb_id").orderBy(
        F.col("bom_worldwide").desc_nulls_last(),
        F.col("bom_domestic").desc_nulls_last(),
        F.col("distributor").asc_nulls_last(),
        payload_tie.asc(),
    )

    return (
        selected
        .filter(
            F.col("imdb_id").rlike(r"^tt[0-9]+$")
        )
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


# ---------------------------------------------------------------------
# Distributor dimension
# ---------------------------------------------------------------------

def build_dim_distributor(df):
    """Build a stable distributor dimension with a reserved Unknown key."""

    names = (
        df
        .select(
            F.coalesce(
                F.trim(F.col("distributor_name")),
                F.lit("Unknown"),
            ).alias("distributor_name")
        )
        .withColumn(
            "_norm",
            F.lower(F.trim(F.col("distributor_name"))),
        )
        .groupBy("_norm")
        .agg(
            F.min("distributor_name").alias("distributor_name")
        )
    )

    known = (
        names
        .filter(F.col("_norm") != "unknown")
        .withColumn(
            "distributor_key",
            F.xxhash64("_norm"),
        )
        .withColumn(
            "distributor_key",
            F.when(
                F.col("distributor_key") == -1,
                F.lit(-2),
            ).otherwise(F.col("distributor_key")),
        )
    )

    # Fail rather than publish a dimension with colliding surrogate keys.
    collisions = (
        known
        .groupBy("distributor_key")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if collisions:
        raise ValueError(
            "Distributor hash collision detected. "
            "Silver dimension was not generated."
        )

    unknown = df.sparkSession.createDataFrame(
        [(-1, "Unknown", "unknown")],
        ["distributor_key", "distributor_name", "_norm"],
    )

    return known.unionByName(unknown)


# ---------------------------------------------------------------------
# Fact table
# ---------------------------------------------------------------------

def build_fact(movies, omdb, bom):
    """Combine TMDb, OMDb and BOM data into fact_movies."""

    df = (
        movies
        .join(omdb, "imdb_id", "left")
        .join(bom, "imdb_id", "left")
        .withColumn(
            "distributor_name",
            F.when(
                F.col("distributor").isNull()
                | (F.trim(F.col("distributor")) == ""),
                F.lit("Unknown"),
            ).otherwise(
                F.trim(F.col("distributor"))
            ),
        )
        .withColumn(
            "_distributor_norm",
            F.lower(F.trim(F.col("distributor_name"))),
        )
    )

    dim_distributor_internal = build_dim_distributor(df)

    df = df.join(
        dim_distributor_internal.select(
            "distributor_key",
            "_norm",
        ),
        df["_distributor_norm"] == dim_distributor_internal["_norm"],
        "left",
    )

    budget = F.col("budget")

    worldwide = F.coalesce(
        F.col("bom_worldwide"),
        F.col("revenue"),
    )

    domestic = F.col("bom_domestic")

    # Derive international revenue only when the inputs are consistent.
    derived_international = F.when(
        worldwide.isNotNull()
        & domestic.isNotNull()
        & (worldwide >= domestic),
        worldwide - domestic,
    )

    international = F.coalesce(
        F.col("bom_international"),
        derived_international,
    )

    budget_tier = (
        F.when(budget.isNull(), F.lit(None).cast("string"))
        .when(budget < 10_000_000, "Low")
        .when(budget < 100_000_000, "Mid")
        .otherwise("Blockbuster")
    )

    total_wins = F.coalesce(
        F.col("total_wins"),
        F.lit(0),
    )

    oscar_wins = F.coalesce(
        F.col("oscar_wins"),
        F.lit(0),
    )

    fact = df.select(
        "imdb_id",
        F.col("id").alias("tmdb_id"),
        F.coalesce(
            F.date_format(
                "release_date",
                "yyyyMMdd",
            ).cast("bigint"),
            F.lit(-1),
        ).alias("release_date_key"),
        "distributor_key",
        "title",
        "original_language",
        F.coalesce(
            F.col("bom_mpaa"),
            F.col("omdb_rated"),
        ).alias("mpaa_rating"),
        "awards_summary",
        "poster_url",
        budget.alias("budget"),
        domestic.alias("domestic_revenue"),
        international.alias("international_revenue"),
        worldwide.alias("worldwide_revenue"),
        "opening_weekend",
        oscar_wins.alias("oscar_wins"),
        total_wins.alias("total_wins"),
        "nominations_count",
        (oscar_wins > 0).alias("has_oscar_win"),
        budget_tier.alias("budget_tier"),
        F.when(
            worldwide > 0,
            F.round(domestic / worldwide * 100, 2),
        ).alias("domestic_share_pct"),
        F.when(
            worldwide > 0,
            F.round(international / worldwide * 100, 2),
        ).alias("international_share_pct"),
        F.round(
            (
                F.col("imdb_rating")
                + F.col("vote_average")
            ) / 2,
            2,
        ).alias("consensus_rating"),
        F.current_timestamp()
        .cast("timestamp_ntz")
        .alias("etl_loaded_at"),
        F.when(
            (budget > 0) & (worldwide > 0),
            worldwide - budget,
        ).cast("bigint").alias("profit"),
        F.when(
            (budget > 0) & (worldwide > 0),
            F.round(
                (worldwide - budget) / budget * 100,
                2,
            ),
        ).alias("roi_percentage"),
        F.col("runtime").alias("runtime_minutes"),
        F.col("vote_average").alias("tmdb_rating"),
        F.col("vote_count").alias("tmdb_votes"),
        "imdb_rating",
        "imdb_votes",
        "metascore",
        "rotten_tomatoes_score",
        "popularity",
    )

    dim_distributor = (
        dim_distributor_internal
        .select(
            "distributor_key",
            "distributor_name",
        )
    )

    return fact, dim_distributor


# ---------------------------------------------------------------------
# Unknown dimension members
# ---------------------------------------------------------------------

def _add_unknown_member(frame, key_column, values):
    """Add one unknown row without changing the existing dimension schema."""

    unknown = frame.sparkSession.createDataFrame(
        [values],
        frame.schema,
    )

    return (
        frame
        .unionByName(unknown)
        .dropDuplicates([key_column])
    )


# ---------------------------------------------------------------------
# Data integrity
# ---------------------------------------------------------------------

def check_integrity(tables):
    """Validate primary keys, bridge keys and referential integrity."""

    fact = tables["fact_movies"]

    checks = {
        "fact: duplicate imdb_id": (
            fact.count()
            - fact.select("imdb_id").distinct().count()
        ),
        "fact: null imdb_id": (
            fact.filter(F.col("imdb_id").isNull()).count()
        ),
        "fact -> dim_date": (
            fact
            .filter(F.col("release_date_key").isNotNull())
            .join(
                tables["dim_date"],
                fact["release_date_key"]
                == tables["dim_date"]["date_key"],
                "left_anti",
            )
            .count()
        ),
        "fact -> dim_distributor": (
            fact
            .join(
                tables["dim_distributor"],
                "distributor_key",
                "left_anti",
            )
            .count()
        ),
        "genre bridge -> fact": (
            tables["bridge_movie_genre"]
            .join(fact, "imdb_id", "left_anti")
            .count()
        ),
        "genre bridge -> dim_genre": (
            tables["bridge_movie_genre"]
            .join(
                tables["dim_genre"],
                "genre_id",
                "left_anti",
            )
            .count()
        ),
        "company bridge -> fact": (
            tables["bridge_movie_company"]
            .join(fact, "imdb_id", "left_anti")
            .count()
        ),
        "company bridge -> dim_production_company": (
            tables["bridge_movie_company"]
            .join(
                tables["dim_production_company"],
                "company_id",
                "left_anti",
            )
            .count()
        ),
        "person bridge -> fact": (
            tables["bridge_movie_cast_crew"]
            .join(fact, "imdb_id", "left_anti")
            .count()
        ),
        "person bridge -> dim_person": (
            tables["bridge_movie_cast_crew"]
            .join(
                tables["dim_person"],
                "person_id",
                "left_anti",
            )
            .count()
        ),
    }

    primary_keys = {
        "dim_date": ["date_key"],
        "dim_genre": ["genre_id"],
        "dim_person": ["person_id"],
        "dim_production_company": ["company_id"],
        "dim_distributor": ["distributor_key"],
    }

    composite_keys = {
        "bridge_movie_genre": [
            "imdb_id",
            "genre_id",
        ],
        "bridge_movie_company": [
            "imdb_id",
            "company_id",
        ],
        "bridge_movie_cast_crew": [
            "imdb_id",
            "person_id",
            "role",
        ],
    }

    for table, columns in primary_keys.items():
        frame = tables[table]

        null_condition = " OR ".join(
            f"`{column}` IS NULL"
            for column in columns
        )

        checks[f"{table}: null primary key"] = (
            frame.filter(null_condition).count()
        )

        checks[f"{table}: duplicate primary key"] = (
            frame.count()
            - frame.select(*columns).distinct().count()
        )

    for table, columns in composite_keys.items():
        frame = tables[table]

        null_condition = " OR ".join(
            f"`{column}` IS NULL"
            for column in columns
        )

        checks[f"{table}: null composite key"] = (
            frame.filter(null_condition).count()
        )

        checks[f"{table}: duplicate composite key"] = (
            frame.count()
            - frame.select(*columns).distinct().count()
        )

    for name, bad_rows in checks.items():
        print(
            ("OK   " if bad_rows == 0 else "FAIL ")
            + name,
            bad_rows,
        )

    failures = {
        name: count
        for name, count in checks.items()
        if count != 0
    }

    if failures:
        raise ValueError(
            f"Silver integrity checks failed: {failures}"
        )


# ---------------------------------------------------------------------
# PyArrow / Parquet export
# ---------------------------------------------------------------------

_ARROW_TYPES = {
    "bigint": pa.int64(),
    "date": pa.date32(),
    "string": pa.string(),
    "double": pa.float64(),
    "boolean": pa.bool_(),
    "timestamp_ntz": pa.timestamp("us"),
}


def _arrow_schema_for(frame):
    """Build an explicit Arrow schema from the validated Spark schema."""

    fields = []

    for field in frame.schema.fields:
        spark_type = field.dataType.simpleString().casefold()

        if spark_type not in _ARROW_TYPES:
            raise TypeError(
                f"Unsupported Arrow export type: "
                f"{field.name} ({spark_type})"
            )

        fields.append(
            pa.field(
                field.name,
                _ARROW_TYPES[spark_type],
                nullable=True,
            )
        )

    return pa.schema(fields)


def _write_parquet_atomic(frame, destination):
    """Write one Parquet file using a temporary file and atomic replacement."""

    destination.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary = destination.with_name(
        f".{destination.name}.{uuid.uuid4().hex}.tmp"
    )

    try:
        batches = frame._collect_as_arrow()
        arrow_schema = _arrow_schema_for(frame)

        if batches:
            arrow_table = pa.Table.from_batches(batches)
            arrow_table = arrow_table.cast(
                arrow_schema,
                safe=True,
            )
        else:
            arrow_table = pa.Table.from_batches(
                [],
                schema=arrow_schema,
            )

        pq.write_table(
            arrow_table,
            temporary,
            compression="snappy",
        )

        with temporary.open("rb") as file:
            os.fsync(file.fileno())

        os.replace(
            temporary,
            destination,
        )

    finally:
        if temporary.exists():
            temporary.unlink(missing_ok=True)


def write_silver(tables, run_date=None):
    """Write the nine Silver tables as local single-file Parquet outputs."""

    output_roots = [PROCESSED_DIR]

    if run_date:
        output_roots.append(
            PROCESSED_DIR / run_date
        )

    for table_name, frame in tables.items():
        for output_root in output_roots:
            destination = (
                output_root / f"{table_name}.parquet"
            )

            _write_parquet_atomic(
                frame,
                destination,
            )

            LOGGER.info(
                "Wrote Silver table %s to %s",
                table_name,
                destination,
                extra={
                    "event": "silver_table_written",
                    "table": table_name,
                },
            )


def _write_quality_report(quality, run_date=None):
    """Publish the quality report only after all Parquet writes succeed."""

    report = json.dumps(
        quality,
        indent=2,
        ensure_ascii=False,
    )

    destinations = [
        PROCESSED_DIR / "silver_quality_report.json"
    ]

    if run_date:
        destinations.append(
            PROCESSED_DIR
            / run_date
            / "silver_quality_report.json"
        )

    for destination in destinations:
        destination.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        temporary = destination.with_name(
            f".{destination.name}.{uuid.uuid4().hex}.tmp"
        )

        try:
            with temporary.open(
                "w",
                encoding="utf-8",
                newline="\n",
            ) as file:
                file.write(report)
                file.flush()
                os.fsync(file.fileno())

            os.replace(
                temporary,
                destination,
            )

        finally:
            if temporary.exists():
                temporary.unlink(missing_ok=True)


# ---------------------------------------------------------------------
# Main transformation
# ---------------------------------------------------------------------

def run_spark_transformation(
    run_date=None,
    local_only=False,
):
    """Run the complete local Bronze-to-Silver transformation."""

    if run_date:
        try:
            run_date = datetime.strptime(
                run_date,
                "%Y-%m-%d",
            ).date().isoformat()
        except ValueError as exc:
            raise ValueError(
                "--run-date must be a valid YYYY-MM-DD date"
            ) from exc

    spark = get_spark(local_only=local_only)

    movies = None
    tables = {}

    try:
        resolved_inputs = download_bronze_files(
            spark,
            local_only=local_only,
        )

        tmdb_raw = _read_latest_partition_records(
            spark,
            resolved_inputs["tmdb_detailed_movies_*.json"],
            "id",
        )

        omdb_raw = _read_latest_partition_records(
            spark,
            resolved_inputs["omdb_movies_*.json"],
            "imdbID",
        )

        bom_raw = _read_latest_partition_records(
            spark,
            resolved_inputs["bom_movies_*.json"],
            "imdb_id",
        )

        empty_sources = []

        for source_name, frame in (
            ("TMDb", tmdb_raw),
            ("OMDb", omdb_raw),
            ("Box Office Mojo", bom_raw),
        ):
            if frame.limit(1).count() == 0:
                empty_sources.append(source_name)

        if empty_sources:
            raise ValueError(
                "Required Bronze sources contain no records: "
                + ", ".join(empty_sources)
            )

        omdb = clean_omdb(omdb_raw)
        bom = clean_bom(bom_raw)

        movies = clean_tmdb(tmdb_raw).cache()

        if movies.limit(1).count() == 0:
            raise ValueError(
                "TMDb cleaning produced no valid movies with IMDb IDs."
            )

        dim_genre, bridge_genre = build_genres(movies)
        dim_company, bridge_company = build_companies(movies)
        dim_person, bridge_person = build_people(movies)
        dim_date = build_dim_date(movies)

        fact, dim_distributor = build_fact(
            movies,
            omdb,
            bom,
        )

        dim_date = _add_unknown_member(
            dim_date,
            "date_key",
            (-1, None, None, None, None, "Unknown", "Unknown"),
        )

        dim_genre = _add_unknown_member(
            dim_genre,
            "genre_id",
            (-1, "Unknown"),
        )

        dim_company = _add_unknown_member(
            dim_company,
            "company_id",
            (-1, "Unknown", "Unknown"),
        )

        dim_person = _add_unknown_member(
            dim_person,
            "person_id",
            (-1, "Unknown", None, "Unknown", None),
        )

        tables = {
            "fact_movies": fact,
            "dim_date": dim_date,
            "dim_distributor": dim_distributor,
            "dim_genre": dim_genre,
            "dim_production_company": dim_company,
            "dim_person": dim_person,
            "bridge_movie_genre": bridge_genre,
            "bridge_movie_company": bridge_company,
            "bridge_movie_cast_crew": bridge_person,
        }

        tables = enforce_silver_schema(tables)

        tables = {
            name: frame.cache()
            for name, frame in tables.items()
        }

        source_counts = {
            "tmdb": movies.count(),
            "omdb": omdb.count(),
            "bom": bom.count(),
        }

        tmdb_ids = movies.select(
            "imdb_id"
        ).distinct()

        quality = {
            "generated_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),

            "source_rows": source_counts,

            "join_match_rates": {
                "tmdb_to_omdb": (
                    omdb
                    .join(tmdb_ids, "imdb_id", "inner")
                    .select("imdb_id")
                    .distinct()
                    .count()
                    / max(source_counts["tmdb"], 1)
                ),

                "tmdb_to_bom": (
                    bom
                    .join(tmdb_ids, "imdb_id", "inner")
                    .select("imdb_id")
                    .distinct()
                    .count()
                    / max(source_counts["tmdb"], 1)
                ),

                "omdb_to_bom": (
                    omdb
                    .join(
                        bom.select("imdb_id"),
                        "imdb_id",
                        "inner",
                    )
                    .select("imdb_id")
                    .distinct()
                    .count()
                    / max(source_counts["omdb"], 1)
                ),
            },

            "table_rows": {
                name: frame.count()
                for name, frame in tables.items()
            },
        }

        LOGGER.info(
            "Source join match rates: %s",
            quality["join_match_rates"],
            extra={
                "event": "source_join_match_rates"
            },
        )

        for name, frame in tables.items():
            print(name, quality["table_rows"][name])

        check_integrity(tables)

        quality["integrity_assertions"] = "passed"

        write_silver(
            tables,
            run_date=run_date,
        )

        _write_quality_report(
            quality,
            run_date=run_date,
        )

        LOGGER.info(
            "Silver transformation completed successfully.",
            extra={
                "event": "silver_transformation_completed"
            },
        )

        fact.select(
            "imdb_id",
            "title",
            "budget",
            "worldwide_revenue",
            "profit",
            "roi_percentage",
            "distributor_key",
            "mpaa_rating",
            "imdb_rating",
        ).show(
            5,
            truncate=False,
        )

        return quality

    finally:
        if movies is not None:
            movies.unpersist()

        for frame in tables.values():
            frame.unpersist()

        spark.stop()

        print("Spark session stopped.")


# ---------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Build local ReelScope Silver Parquet tables"
    )

    parser.add_argument(
        "--local-only",
        action="store_true",
        help="Run Spark locally instead of using the configured Spark master",
    )

    parser.add_argument(
        "--run-date",
        help="Also write a snapshot under data/processed/YYYY-MM-DD",
    )

    args = parser.parse_args()

    run_spark_transformation(
        run_date=args.run_date,
        local_only=args.local_only,
    )


if __name__ == "__main__":
    main()
