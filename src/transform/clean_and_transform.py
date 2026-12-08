import os
import json
import logging
import re
import argparse
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.utils.config import DATA_DIR, RAW_DATA_DIR

PROCESSED_DIR = DATA_DIR / "processed"
LOGGER = logging.getLogger(__name__)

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
    "dim_genre": {"genre_id": "bigint", "genre_name": "string"},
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
    "bridge_movie_genre": {"imdb_id": "string", "genre_id": "bigint"},
    "bridge_movie_company": {"imdb_id": "string", "company_id": "bigint"},
    "bridge_movie_cast_crew": {
        "imdb_id": "string",
        "person_id": "bigint",
        "role": "string",
        "character_name": "string",
        "billing_order": "bigint",
    },
}

_INTEGER_SPARK_TYPES = {"tinyint", "smallint", "int", "bigint"}
_NUMERIC_SPARK_TYPES = _INTEGER_SPARK_TYPES | {"float", "double"}
_SAFE_SOURCE_TYPES = {
    "bigint": _INTEGER_SPARK_TYPES,
    "double": _NUMERIC_SPARK_TYPES,
    "timestamp_ntz": {"timestamp", "timestamp_ntz"},
    "date": {"date"},
    "string": {"string"},
    "boolean": {"boolean"},
}
_ARROW_TYPES = {
    "bigint": pa.int64(),
    "double": pa.float64(),
    "string": pa.string(),
    "boolean": pa.bool_(),
    "date": pa.date32(),
    "timestamp_ntz": pa.timestamp("us"),
}


def _arrow_schema(table_name):
    expected_columns = SILVER_OUTPUT_SCHEMA[table_name]
    return pa.schema([
        pa.field(column_name, _ARROW_TYPES[spark_type], nullable=True)
        for column_name, spark_type in expected_columns.items()
    ])


def _resolve_azure_account_credentials():
    account = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "").strip()
    account_key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY", "").strip()
    if account and account_key:
        return account, account_key

    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "").strip()
    if conn_str:
        parts = {}
        for segment in conn_str.split(";"):
            if "=" in segment:
                k, v = segment.split("=", 1)
                parts[k.strip()] = v.strip()
        acc = account or parts.get("AccountName", "").strip()
        key = account_key or parts.get("AccountKey", "").strip()
        if acc and key:
            return acc, key

    return account or "reelscopedatalake2026", ""


def enforce_silver_schema(tables):
    """Validate each output projection and cast it to the Silver type contract."""
    missing_tables = set(SILVER_OUTPUT_SCHEMA) - set(tables)
    unexpected_tables = set(tables) - set(SILVER_OUTPUT_SCHEMA)
    if missing_tables or unexpected_tables:
        raise ValueError(
            f"Silver table set mismatch; missing={sorted(missing_tables)}, "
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
                f"missing={sorted(missing_columns)}, unexpected={sorted(unexpected_columns)}"
            )

        actual_types = dict(frame.dtypes)
        projected = []
        for column_name, target_type in expected_columns.items():
            source_type = actual_types[column_name]
            allowed_types = _SAFE_SOURCE_TYPES[target_type]
            if source_type not in allowed_types:
                raise TypeError(
                    f"Unsupported Silver type for {table_name}.{column_name}: "
                    f"got {source_type}, expected one of {sorted(allowed_types)}"
                )
            col_expr = F.col(column_name)
            if source_type != target_type:
                col_expr = col_expr.cast(target_type)
            projected.append(col_expr.alias(column_name))

        enforced[table_name] = frame.select(*projected)

    return enforced


def download_bronze_files(spark, local_only=False):
    """Resolve local date-partitioned Bronze files and optionally merge ADLS partitions."""
    sources = {
        "tmdb_detailed_movies_*.json": "tmdb_detailed_movies_",
        "omdb_movies_*.json": "omdb_movies_",
        "bom_movies_*.json": "bom_movies_",
    }
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    resolved = {}
    account, account_key = _resolve_azure_account_credentials()
    use_adls = (not local_only) and bool(account and account_key)
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    bronze_files = None

    for pattern, filename_prefix in sources.items():
        local_matches = sorted(
            RAW_DATA_DIR.rglob(pattern),
            key=lambda p: (
                re.search(r"[/\\](\d{4}-\d{2}-\d{2})[/\\]", str(p)).group(1)
                if re.search(r"[/\\](\d{4}-\d{2}-\d{2})[/\\]", str(p))
                else "0000-00-00",
                p.stat().st_mtime,
                str(p),
            ),
        )
        if not use_adls:
            if not local_matches:
                raise FileNotFoundError(
                    f"No local {filename_prefix}*.json file found under {RAW_DATA_DIR}"
                )
            resolved[pattern] = [str(path) for path in local_matches]
            continue

        if bronze_files is None:
            root_uri = f"abfss://bronze@{account}.dfs.core.windows.net/"
            root = jvm.org.apache.hadoop.fs.Path(root_uri)
            filesystem = root.getFileSystem(hadoop_conf)
            if not filesystem.exists(root):
                raise FileNotFoundError(f"Bronze container is unavailable: {root_uri}")

            bronze_files = []
            iterator = filesystem.listFiles(root, True)
            while iterator.hasNext():
                status = iterator.next()
                if status.isFile() and status.getPath().getName().endswith(".json"):
                    bronze_files.append(status)

        candidates = [
            status
            for status in bronze_files
            if status.getPath().getName().startswith(filename_prefix)
        ]
        if not candidates and not local_matches:
            raise FileNotFoundError(
                f"No {filename_prefix}*.json file found locally or in Bronze container"
            )

        def partition_key(status):
            path = status.getPath().toString()
            match = re.search(r"/(\d{4}-\d{2}-\d{2})/", path)
            return (match.group(1) if match else "0000-00-00", status.getModificationTime(), path)

        local_names = {path.name for path in local_matches}
        remote_paths = [
            status.getPath().toString()
            for status in sorted(candidates, key=partition_key)
            if status.getPath().getName() not in local_names
        ]
        resolved[pattern] = [str(path) for path in local_matches] + remote_paths
    return resolved


def _read_latest_partition_records(spark, paths, id_column):
    """Read envelope JSON files and retain the newest partition per source ID."""
    frame = (
        spark.read.option("multiLine", True)
        .json(paths)
        .select(
            F.explode("movies").alias("m"),
            F.input_file_name().alias("_source_path"),
        )
        .select(
            "m.*",
            F.regexp_extract(F.col("_source_path"), r"[/\\](\d{4}-\d{2}-\d{2})[/\\]", 1).alias("_partition_date"),
            F.col("_source_path").alias("_source_path"),
        )
    )
    if id_column not in frame.columns:
        raise ValueError(f"Bronze source files do not contain expected identifier column {id_column!r}")

    data_cols = [
        c for c in sorted(frame.columns)
        if c not in {"_partition_date", "_source_path"}
    ]
    payload_tie = F.to_json(F.struct(*[F.col(c) for c in data_cols]))
    window = Window.partitionBy(F.col(id_column)).orderBy(
        F.col("_partition_date").desc_nulls_last(),
        F.col("_source_path").desc_nulls_last(),
        payload_tie.asc(),
    )
    return (
        frame.withColumn("_partition_rank", F.row_number().over(window))
        .filter((F.col(id_column).isNull()) | (F.col("_partition_rank") == 1))
        .drop("_partition_date", "_partition_rank", "_source_path")
    )


def get_spark(local_only=False):
    """Start Spark using cluster/env master by default; configure ABFS only when credentials exist."""
    account, account_key = _resolve_azure_account_credentials()
    master = "local[*]" if local_only else os.getenv("SPARK_MASTER_URL", "local[*]").strip()
    builder = (
        SparkSession.builder
        .appName("ReelScope_Silver_Transform")
        .master(master)
        .config("spark.driver.memory", "4g")
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
    )
    if account and account_key and not local_only:
        account_host = f"{account}.dfs.core.windows.net"
        builder = (
            builder
            .config("spark.hadoop.fs.azure.account.key." + account_host, account_key)
            .config("spark.hadoop.fs.azure.account.auth.type." + account_host, "SharedKey")
        )
    return builder.getOrCreate()


def clean_tmdb(tmdb):
    """One row per movie: valid imdb_id, no duplicates, 0 -> null, real date type."""
    df = (
        tmdb
        .withColumn("imdb_id", F.trim(F.lower(F.col("imdb_id"))))
        .filter(F.col("imdb_id").rlike("^tt[0-9]+$"))
    )

    payload_tie = F.to_json(F.struct(*[F.col(c) for c in sorted(df.columns)]))
    w = Window.partitionBy("imdb_id").orderBy(
        F.col("vote_count").desc_nulls_last(),
        F.col("id").asc_nulls_last(),
        F.col("title").asc_nulls_last(),
        payload_tie.asc(),
    )
    df = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    for c in ["budget", "revenue", "runtime"]:
        parsed = F.expr(f"try_cast(cast(`{c}` as string) as bigint)")
        df = df.withColumn(c, F.when(parsed > 0, parsed))
    return df.withColumn("release_date", F.to_date("release_date", "yyyy-MM-dd"))


def build_genres(movies):
    """dim_genre + bridge_movie_genre from the nested genres list."""
    g = (
        movies.select("imdb_id", F.explode("genres").alias("g"))
        .select(
            "imdb_id",
            F.col("g.id").cast("bigint").alias("genre_id"),
            F.trim(F.col("g.name")).alias("genre_name"),
        )
        .filter(F.col("genre_id").isNotNull() & (F.col("genre_id") != -1))
    )
    bridge = g.select("imdb_id", "genre_id").dropDuplicates(["imdb_id", "genre_id"])
    genre_window = Window.partitionBy("genre_id").orderBy(
        F.col("genre_name").asc_nulls_last()
    )
    dim = (
        g.select("genre_id", "genre_name")
        .withColumn("_rn", F.row_number().over(genre_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return dim, bridge


def build_companies(movies):
    """dim_production_company + bridge_movie_company from the nested production_companies list."""
    c = (
        movies.select("imdb_id", F.explode("production_companies").alias("c"))
        .select(
            "imdb_id",
            F.col("c.id").cast("bigint").alias("company_id"),
            F.trim(F.col("c.name")).alias("company_name"),
            F.upper(F.trim(F.col("c.origin_country"))).alias("origin_country"),
        )
        .filter(F.col("company_id").isNotNull() & (F.col("company_id") != -1))
    )
    bridge = c.select("imdb_id", "company_id").dropDuplicates(["imdb_id", "company_id"])
    company_window = Window.partitionBy("company_id").orderBy(
        F.col("company_name").asc_nulls_last(),
        F.col("origin_country").asc_nulls_last(),
    )
    dim = (
        c.select("company_id", "company_name", "origin_country")
        .withColumn("_rn", F.row_number().over(company_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return dim, bridge


def build_people(movies):
    """dim_person + bridge_movie_cast_crew: top-5 billed actors and directors."""
    cast = (
        movies.select("imdb_id", F.explode("credits.cast").alias("p"))
        .filter((F.col("p.order") < 5) & F.col("p.id").isNotNull() & (F.col("p.id") != -1))
        .select(
            "imdb_id",
            F.col("p.id").cast("bigint").alias("person_id"),
            F.col("p.name").alias("person_name"),
            F.col("p.gender").alias("gender"),
            F.col("p.known_for_department").alias("known_for_department"),
            F.col("p.popularity").alias("popularity"),
            F.lit("Actor").alias("role"),
            F.col("p.character").alias("character_name"),
            F.col("p.order").alias("billing_order"),
        )
    )
    crew = (
        movies.select("imdb_id", F.explode("credits.crew").alias("p"))
        .filter((F.col("p.job") == "Director") & F.col("p.id").isNotNull() & (F.col("p.id") != -1))
        .select(
            "imdb_id",
            F.col("p.id").cast("bigint").alias("person_id"),
            F.col("p.name").alias("person_name"),
            F.col("p.gender").alias("gender"),
            F.col("p.known_for_department").alias("known_for_department"),
            F.col("p.popularity").alias("popularity"),
            F.lit("Director").alias("role"),
            F.lit(None).cast("string").alias("character_name"),
            F.lit(None).cast("long").alias("billing_order"),
        )
    )
    people = cast.unionByName(crew)
    bridge_window = Window.partitionBy("imdb_id", "person_id", "role").orderBy(
        F.col("billing_order").asc_nulls_last(),
        F.col("character_name").asc_nulls_last(),
    )
    bridge = (
        people.select("imdb_id", "person_id", "role", "character_name", "billing_order")
        .withColumn("_rn", F.row_number().over(bridge_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    person_dim = people.select("person_id", "person_name", "gender", "known_for_department", "popularity")
    person_tie = F.to_json(F.struct(*[F.col(c) for c in sorted(person_dim.columns)]))
    person_window = Window.partitionBy("person_id").orderBy(
        F.col("popularity").desc_nulls_last(),
        F.col("person_name").asc_nulls_last(),
        person_tie.asc(),
    )
    dim = (
        person_dim.withColumn("_rn", F.row_number().over(person_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return dim, bridge


def build_dim_date(movies):
    """One row per distinct release date."""
    d = movies.select("release_date").filter(F.col("release_date").isNotNull()).dropDuplicates()
    return d.select(
        F.date_format("release_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("release_date").alias("full_date"),
        F.year("release_date").alias("year"),
        F.quarter("release_date").alias("quarter"),
        F.month("release_date").alias("month"),
        F.date_format("release_date", "MMMM").alias("month_name"),
        F.concat((F.floor(F.year("release_date") / 10) * 10).cast("string"), F.lit("s")).alias("decade"),
    )


def na(col):
    """Text column: trim it and turn '' / 'N/A' into null."""
    c = F.trim(F.col(col))
    return F.when((c != "") & (c != "N/A"), c)


def num(col):
    """Text like '$203,227,580' or '2,617,722' -> double (null if not a number)."""
    return F.expr(
        f"try_cast(regexp_replace(cast(`{col}` as string), '[^0-9.]', '') as double)"
    )


def clean_omdb(omdb):
    """OMDb: strings -> proper types, one row per imdb_id."""
    source = (
        omdb
        .withColumn(
            "_rotten_raw",
            F.get(
                F.filter(F.col("Ratings"), lambda r: r["Source"] == "Rotten Tomatoes"),
                0,
            ).getField("Value"),
        )
        .withColumn("_oscar_wins", F.expr("try_cast(regexp_extract(Awards, 'Won ([0-9]+) Oscar', 1) as int)"))
        .withColumn("_total_wins", F.expr("try_cast(regexp_extract(Awards, '([0-9]+) wins?', 1) as int)"))
        .withColumn("_nominations_count", F.expr("try_cast(regexp_extract(Awards, '([0-9]+) nominations?', 1) as int)"))
        .withColumn("_rotten_score", F.expr("try_cast(regexp_replace(_rotten_raw, '%', '') as int)"))
    )

    df = source.select(
        F.trim(F.lower(F.col("imdbID"))).alias("imdb_id"),
        na("Rated").alias("omdb_rated"),
        na("Awards").alias("awards_summary"),
        na("Poster").alias("poster_url"),
        F.expr("try_cast(regexp_replace(cast(`Metascore` as string), '[^0-9.]', '') as int)").alias("metascore"),
        num("imdbRating").alias("imdb_rating"),
        F.expr("try_cast(regexp_replace(cast(`imdbVotes` as string), '[^0-9.]', '') as bigint)").alias("imdb_votes"),
        F.expr("try_cast(regexp_replace(cast(`BoxOffice` as string), '[^0-9.]', '') as bigint)").alias("omdb_boxoffice"),
        F.col("_rotten_score").alias("rotten_tomatoes_score"),
        F.col("_oscar_wins").alias("oscar_wins"),
        F.col("_total_wins").alias("total_wins"),
        F.col("_nominations_count").alias("nominations_count"),
    )

    window = Window.partitionBy("imdb_id").orderBy(
        F.col("imdb_votes").desc_nulls_last(),
        F.col("imdb_rating").desc_nulls_last(),
        F.col("metascore").desc_nulls_last(),
        F.to_json(F.struct(*[F.col(c) for c in sorted(df.columns)])).asc(),
    )

    return (
        df.filter(F.col("imdb_id").rlike("^tt[0-9]+$"))
        .withColumn("row_num", F.row_number().over(window))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )


def clean_bom(bom):
    """Box Office Mojo: money columns, 0 -> null, one row per imdb_id."""
    def money(col):
        c = F.expr(f"try_cast(regexp_replace(cast(`{col}` as string), '[^0-9]', '') as bigint)")
        return F.when(c > 0, c)

    selected = bom.select(
        F.trim(F.lower(F.col("imdb_id"))).alias("imdb_id"),
        money("domestic_revenue").alias("bom_domestic"),
        money("international_revenue").alias("bom_international"),
        money("worldwide_revenue").alias("bom_worldwide"),
        money("opening_weekend").alias("opening_weekend"),
        na("distributor").alias("distributor"),
        na("mpaa_rating").alias("bom_mpaa"),
    )
    tie = F.to_json(F.struct(*[F.col(c) for c in sorted(selected.columns)]))
    return (
        selected.withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("imdb_id").orderBy(
                    F.col("bom_worldwide").desc_nulls_last(),
                    F.col("bom_domestic").desc_nulls_last(),
                    F.col("distributor").asc_nulls_last(),
                    tie.asc(),
                )
            ),
        )
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def build_dim_distributor(df):
    """One row per normalized distributor ('Unknown' -> -1) with deterministic surrogate key."""
    names = df.select(
        F.coalesce(F.trim(F.col("distributor")), F.lit("Unknown")).alias("distributor_name")
    )
    names = names.withColumn("_norm", F.lower(F.trim(F.col("distributor_name"))))
    name_window = Window.partitionBy("_norm").orderBy(F.col("distributor_name").asc())
    canonical = (
        names.withColumn("_rn", F.row_number().over(name_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    known = (
        canonical.filter(F.col("_norm") != "unknown")
        .withColumn("_raw_hash", F.xxhash64("_norm"))
        .withColumn(
            "distributor_key",
            F.when(F.col("_raw_hash") == F.lit(-1), F.lit(-2)).otherwise(F.col("_raw_hash")),
        )
    )
    collision_window = Window.partitionBy("distributor_key").orderBy(F.col("distributor_name").asc())
    known = (
        known.withColumn("_rn", F.row_number().over(collision_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_raw_hash")
    )

    unknown = names.sparkSession.createDataFrame(
        [(-1, "Unknown", "unknown")],
        ["distributor_key", "distributor_name", "_norm"],
    )
    return known.unionByName(unknown).select("distributor_key", "distributor_name", "_norm")


def build_fact(movies, omdb, bom):
    """fact_movies: one row per movie, TMDb + OMDb + Mojo combined, with profit and ROI."""
    df = (
        movies.join(omdb, "imdb_id", "left")
        .join(bom, "imdb_id", "left")
        .withColumn("_norm", F.lower(F.trim(F.coalesce(F.col("distributor"), F.lit("Unknown")))))
    )
    dim_distributor_full = build_dim_distributor(df)
    df = df.join(dim_distributor_full.select("distributor_key", "_norm"), "_norm", "left").drop("_norm")
    dim_distributor = dim_distributor_full.select("distributor_key", "distributor_name")

    budget = F.col("budget")
    worldwide = F.coalesce(F.col("bom_worldwide"), F.col("revenue"))
    domestic = F.col("bom_domestic")
    international = F.coalesce(
        F.col("bom_international"),
        F.when(worldwide.isNotNull() & domestic.isNotNull(), worldwide - domestic),
    )

    budget_tier = (
        F.when(budget.isNull() | (budget <= 0), F.lit("Unknown"))
        .when(budget < 10_000_000, F.lit("Low"))
        .when(budget < 100_000_000, F.lit("Mid"))
        .otherwise(F.lit("Blockbuster"))
    )
    total_wins = F.coalesce(F.col("total_wins"), F.lit(0))
    oscar_wins = F.coalesce(F.col("oscar_wins"), F.lit(0))
    fact = df.select(
        "imdb_id",
        F.col("id").alias("tmdb_id"),
        F.coalesce(F.date_format("release_date", "yyyyMMdd").cast("int"), F.lit(-1)).alias("release_date_key"),
        F.coalesce(F.col("distributor_key"), F.lit(-1)).alias("distributor_key"),
        "title",
        "original_language",
        F.coalesce(F.col("bom_mpaa"), F.col("omdb_rated")).alias("mpaa_rating"),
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
        F.when(worldwide > 0, F.round(domestic / worldwide * 100, 2)).alias("domestic_share_pct"),
        F.when(worldwide > 0, F.round(international / worldwide * 100, 2)).alias("international_share_pct"),
        F.round((F.col("imdb_rating") + F.col("vote_average")) / 2, 2).alias("consensus_rating"),
        F.current_timestamp().cast("timestamp_ntz").alias("etl_loaded_at"),
        F.when((budget > 0) & (worldwide > 0), worldwide - budget).cast("bigint").alias("profit"),
        F.when((budget > 0) & (worldwide > 0), F.round((worldwide - budget) / budget * 100, 2)).alias("roi_percentage"),
        F.col("runtime").alias("runtime_minutes"),
        F.col("vote_average").alias("tmdb_rating"),
        F.col("vote_count").alias("tmdb_votes"),
        "imdb_rating",
        "imdb_votes",
        "metascore",
        "rotten_tomatoes_score",
        "popularity",
    )
    return fact, dim_distributor


def check_integrity(tables):
    """Validate primary keys, bridge composite keys, Unknown members, and referential integrity."""
    fact = tables["fact_movies"]
    checks = {
        "fact: duplicate imdb_id": fact.count() - fact.select("imdb_id").distinct().count(),
        "fact: null imdb_id": fact.filter(F.col("imdb_id").isNull()).count(),
        "fact: null release_date_key": fact.filter(F.col("release_date_key").isNull()).count(),
        "fact: null distributor_key": fact.filter(F.col("distributor_key").isNull()).count(),
        "fact -> dim_date": fact.join(
            tables["dim_date"], fact["release_date_key"] == tables["dim_date"]["date_key"], "left_anti"
        ).count(),
        "fact -> dim_distributor": fact.join(tables["dim_distributor"], "distributor_key", "left_anti").count(),
        "genre bridge -> fact": tables["bridge_movie_genre"].join(fact, "imdb_id", "left_anti").count(),
        "genre bridge -> dim_genre": tables["bridge_movie_genre"].join(tables["dim_genre"], "genre_id", "left_anti").count(),
        "company bridge -> fact": tables["bridge_movie_company"].join(fact, "imdb_id", "left_anti").count(),
        "company bridge -> dim_production_company": tables["bridge_movie_company"].join(
            tables["dim_production_company"], "company_id", "left_anti"
        ).count(),
        "person bridge -> fact": tables["bridge_movie_cast_crew"].join(fact, "imdb_id", "left_anti").count(),
        "person bridge -> dim_person": tables["bridge_movie_cast_crew"].join(tables["dim_person"], "person_id", "left_anti").count(),
    }
    primary_keys = {
        "dim_date": ["date_key"],
        "dim_genre": ["genre_id"],
        "dim_person": ["person_id"],
        "dim_production_company": ["company_id"],
        "dim_distributor": ["distributor_key"],
    }
    composite_keys = {
        "bridge_movie_genre": ["imdb_id", "genre_id"],
        "bridge_movie_company": ["imdb_id", "company_id"],
        "bridge_movie_cast_crew": ["imdb_id", "person_id", "role"],
    }
    for table, cols in primary_keys.items():
        frame = tables[table]
        key_col = cols[0]
        checks[f"{table}: null primary key"] = frame.filter(" OR ".join(f"{c} IS NULL" for c in cols)).count()
        checks[f"{table}: duplicate primary key"] = frame.count() - frame.select(*cols).distinct().count()
        unknown_count = frame.filter(F.col(key_col) == F.lit(-1)).count()
        checks[f"{table}: missing or duplicate -1 Unknown member"] = 0 if unknown_count == 1 else 1
    for table, cols in composite_keys.items():
        frame = tables[table]
        checks[f"{table}: null composite key"] = frame.filter(" OR ".join(f"{c} IS NULL" for c in cols)).count()
        checks[f"{table}: duplicate composite key"] = frame.count() - frame.select(*cols).distinct().count()
    for name, bad in checks.items():
        print(("OK   " if bad == 0 else "FAIL ") + name, bad)
    if any(checks.values()):
        raise ValueError("Integrity check failed")


def write_silver(tables, upload=True, run_date=None):
    """Write flat Parquet tables locally and optionally upload to ADLS Silver."""
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    dated_dir = PROCESSED_DIR / run_date if run_date else None
    if dated_dir is not None:
        dated_dir.mkdir(parents=True, exist_ok=True)

    account, account_key = _resolve_azure_account_credentials()
    use_adls = bool(upload and account and account_key)
    prefix = os.getenv("SILVER_OUTPUT_PREFIX", "").strip().strip("/")
    output_root = f"{prefix}/" if prefix else ""

    for name, df in tables.items():
        target_schema = _arrow_schema(name)
        raw_batches = list(df._collect_as_arrow())
        batches = [
            pa.RecordBatch.from_arrays(
                batch.columns,
                schema=pa.schema([
                    pa.field(
                        field.name,
                        target_schema.field(field.name).type,
                        nullable=target_schema.field(field.name).nullable,
                    )
                    for field in batch.schema
                ]),
            )
            for batch in raw_batches
        ]
        arrow_table = (
            pa.Table.from_batches(batches, schema=target_schema)
            if batches
            else pa.Table.from_arrays(
                [pa.array([], type=field.type) for field in target_schema],
                schema=target_schema,
            )
        )
        local_file = PROCESSED_DIR / f"{name}.parquet"
        pq.write_table(arrow_table, local_file, compression="snappy")
        if dated_dir is not None:
            pq.write_table(arrow_table, dated_dir / f"{name}.parquet", compression="snappy")
        LOGGER.info("Wrote local Silver Parquet %s", local_file, extra={"event": "silver_local_written"})

        if use_adls:
            destination = f"abfss://silver@{account}.dfs.core.windows.net/{output_root}{name}"
            df.write.mode("overwrite").parquet(destination)
            LOGGER.info("Wrote ADLS Silver table %s to %s", name, destination, extra={"event": "silver_table_written"})


def run_spark_transformation(local_only=False, run_date=None):
    """Main entry point for the Silver transformation."""
    if run_date is not None and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", run_date):
        raise ValueError(f"Invalid --run-date {run_date!r}; expected YYYY-MM-DD")

    spark = get_spark(local_only=local_only)
    movies = None
    tables = {}
    try:
        resolved_inputs = download_bronze_files(spark, local_only=local_only)
        tmdb_raw = _read_latest_partition_records(spark, resolved_inputs["tmdb_detailed_movies_*.json"], "imdb_id")
        omdb_raw = _read_latest_partition_records(spark, resolved_inputs["omdb_movies_*.json"], "imdbID")
        bom_raw = _read_latest_partition_records(spark, resolved_inputs["bom_movies_*.json"], "imdb_id")

        omdb = clean_omdb(omdb_raw)
        bom = clean_bom(bom_raw)
        movies = clean_tmdb(tmdb_raw).cache()

        dim_genre, bridge_genre = build_genres(movies)
        dim_company, bridge_company = build_companies(movies)
        dim_person, bridge_person = build_people(movies)
        dim_date = build_dim_date(movies)
        fact, dim_distributor = build_fact(movies, omdb, bom)

        def with_unknown(frame, key_col, values):
            cleaned = frame.filter(F.col(key_col) != F.lit(-1))
            unknown = cleaned.sparkSession.createDataFrame([values], cleaned.schema)
            return cleaned.unionByName(unknown)

        dim_date = with_unknown(dim_date, "date_key", (-1, None, None, None, None, "Unknown", "Unknown"))
        dim_genre = with_unknown(dim_genre, "genre_id", (-1, "Unknown"))
        dim_company = with_unknown(dim_company, "company_id", (-1, "Unknown", "Unknown"))
        dim_person = with_unknown(dim_person, "person_id", (-1, "Unknown", None, "Unknown", None))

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
        tables = {name: frame.cache() for name, frame in tables.items()}

        source_counts = {"tmdb": movies.count(), "omdb": omdb.count(), "bom": bom.count()}
        tmdb_ids = movies.select("imdb_id").distinct()
        quality = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "run_date": run_date,
            "source_rows": source_counts,
            "join_match_rates": {
                "tmdb_to_omdb": omdb.join(tmdb_ids, "imdb_id", "inner").select("imdb_id").distinct().count() / max(source_counts["tmdb"], 1),
                "tmdb_to_bom": bom.join(tmdb_ids, "imdb_id", "inner").select("imdb_id").distinct().count() / max(source_counts["tmdb"], 1),
                "omdb_to_bom": omdb.join(bom.select("imdb_id"), "imdb_id", "inner").select("imdb_id").distinct().count() / max(source_counts["omdb"], 1),
            },
            "table_rows": {name: frame.count() for name, frame in tables.items()},
        }
        LOGGER.info("Source join match rates: %s", quality["join_match_rates"], extra={"event": "source_join_match_rates"})

        for name, df in tables.items():
            print(name, df.count())

        check_integrity(tables)
        quality["integrity_assertions"] = "passed"

        write_silver(tables, upload=not local_only, run_date=run_date)

        PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
        report_payload = json.dumps(quality, indent=2)
        (PROCESSED_DIR / "silver_quality_report.json").write_text(report_payload, encoding="utf-8")
        if run_date:
            (PROCESSED_DIR / run_date / "silver_quality_report.json").write_text(report_payload, encoding="utf-8")
        LOGGER.info("Silver quality report written", extra={"event": "silver_quality_report_written"})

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
        ).show(5, truncate=False)
    finally:
        if movies is not None:
            movies.unpersist()
        for frame in tables.values():
            frame.unpersist()
        if spark is not None:
            spark.stop()
            print("Spark session stopped.")


def main():
    parser = argparse.ArgumentParser(description="Run ReelScope Silver transformation.")
    parser.add_argument(
        "--local-only",
        action="store_true",
        help="Read local raw partitions only and skip ADLS uploads.",
    )
    parser.add_argument(
        "--run-date",
        default=None,
        help="Optional YYYY-MM-DD snapshot folder under data/processed/.",
    )
    args = parser.parse_args()
    run_spark_transformation(local_only=args.local_only, run_date=args.run_date)


if __name__ == "__main__":
    main()
