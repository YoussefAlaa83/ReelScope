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

# Explicit Parquet contract for every Silver table. Keep this aligned with the
# table projections below and with TABLE_KEYS in the Gold loader.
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
    "date": pa.date32(),
    "double": pa.float64(),
    "string": pa.string(),
    "boolean": pa.bool_(),
    "timestamp_ntz": pa.timestamp("us"),
}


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
                f"Silver schema columns mismatch for {table_name}; "
                f"missing={sorted(missing_columns)}, "
                f"unexpected={sorted(unexpected_columns)}"
            )

        casts = []
        for column_name, target_type in expected_columns.items():
            source_type = frame.schema[column_name].dataType.simpleString().casefold()
            allowed_types = _SAFE_SOURCE_TYPES[target_type]
            if source_type not in allowed_types and not (
                target_type == "double" and source_type.startswith("decimal(")
            ):
                raise TypeError(
                    f"Cannot safely cast {table_name}.{column_name} from "
                    f"{source_type} to {target_type}"
                )
            casts.append(F.col(column_name).cast(target_type).alias(column_name))
        enforced[table_name] = frame.select(*casts)
    return enforced


def _silver_arrow_schema(table_name):
    """Build the Arrow schema from the Silver contract, including empty tables."""
    return pa.schema([
        pa.field(column, _ARROW_TYPES[target_type])
        for column, target_type in SILVER_OUTPUT_SCHEMA[table_name].items()
    ])


def _silver_arrow_table(table_name, frame):
    """Collect one Silver frame as Arrow using its explicit contract schema."""
    arrow_schema = _silver_arrow_schema(table_name)
    batches = frame._collect_as_arrow()
    return pa.Table.from_batches(batches, schema=arrow_schema)


def download_bronze_files(spark, local_only=False):
    """Resolve local raw partitions first, using ADLS only for missing sources."""
    sources = {
        "tmdb_detailed_movies_*.json": "tmdb_detailed_movies_",
        "omdb_movies_*.json": "omdb_movies_",
        "bom_movies_*.json": "bom_movies_",
    }
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    resolved = {}
    account = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "").strip()
    container = os.getenv("AZURE_CONTAINER_BRONZE", "bronze").strip() or "bronze"
    use_adls = bool(os.getenv("AZURE_STORAGE_ACCOUNT_KEY", "").strip()) and not local_only
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    bronze_files = None
    for pattern, filename_prefix in sources.items():
        local_matches = sorted(RAW_DATA_DIR.rglob(pattern), key=lambda p: (str(p.parent), p.name))
        if local_matches:
            resolved[pattern] = [str(path) for path in local_matches]
            continue
        if local_only or not use_adls:
            raise FileNotFoundError(
                f"No local {filename_prefix}*.json files found under {RAW_DATA_DIR}; "
                "Azure fallback is disabled or not configured"
            )
        if not account:
            if local_matches:
                resolved[pattern] = [str(path) for path in local_matches]
                continue
            raise ValueError("AZURE_STORAGE_ACCOUNT_NAME must be set to read Bronze data from ADLS")
        # Extractors upload these basenames with explicit blob names. Search the
        # Bronze filesystem recursively so the resolver also handles accounts
        # where the upload prefix is flattened or nested differently.
        if bronze_files is None:
            root_uri = f"abfss://{container}@{account}.dfs.core.windows.net/"
            try:
                root = jvm.org.apache.hadoop.fs.Path(root_uri)
                filesystem = root.getFileSystem(hadoop_conf)
                bronze_files = []
                if filesystem.exists(root):
                    iterator = filesystem.listFiles(root, True)
                    while iterator.hasNext():
                        status = iterator.next()
                        if status.isFile() and status.getPath().getName().endswith(".json"):
                            bronze_files.append(status)
            except Exception as exc:
                LOGGER.warning("Cannot enumerate Azure Bronze; falling back to local raw files: %s", exc)
                bronze_files = []
        candidates = [
            status for status in bronze_files
            if status.getPath().getName().startswith(filename_prefix)
        ]
        if not candidates:
            if local_matches:
                resolved[pattern] = [str(path) for path in local_matches]
                continue
            raise FileNotFoundError(
                f"No {filename_prefix}MM_DD_YYYY.json file found anywhere in Bronze container"
            )
        def partition_key(status):
            path = status.getPath().toString()
            match = re.search(r"/(\d{4}-\d{2}-\d{2})/", path)
            return (match.group(1) if match else "0000-00-00", status.getModificationTime(), path)
        remote_paths = [status.getPath().toString() for status in sorted(candidates, key=partition_key)]
        resolved[pattern] = [str(path) for path in local_matches] + remote_paths
    return resolved


def _read_latest_partition_records(spark, paths, id_column):
    """Read envelope JSON files and retain the newest partition per source ID."""
    frame = (spark.read.option("multiLine", True).json(paths)
             .select(F.explode("movies").alias("m"), F.input_file_name().alias("_source_path"))
             .select("m.*", F.regexp_extract("_source_path", r"/(\d{4}-\d{2}-\d{2})/", 1).alias("_partition_date")))
    if id_column not in frame.columns:
        raise ValueError(f"Bronze source files do not contain expected identifier column {id_column!r}")
    payload_columns = sorted(
        column for column in frame.columns
        if column not in {"_source_path", "_partition_date"}
    )
    payload_tie = F.to_json(F.struct(*[F.col(column) for column in payload_columns]))
    window = Window.partitionBy(F.col(id_column)).orderBy(
        F.col("_partition_date").desc(),
        F.col("_source_path").desc(),
        payload_tie.asc(),
    )
    return (frame.withColumn("_partition_rank", F.row_number().over(window))
            .filter((F.col(id_column).isNull()) | (F.col("_partition_rank") == 1))
            .drop("_partition_date", "_partition_rank", "_source_path"))

def get_spark(local_only=False):
    """Start Spark locally by default; configure ABFS only for remote fallback."""
    account = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "").strip()
    account_key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY", "").strip()
    master = "local[*]" if local_only else os.getenv("SPARK_MASTER_URL", "local[*]").strip()
    builder = (SparkSession.builder
               .appName("ReelScope_Silver_Transform")
               .master(master)
               .config("spark.driver.memory", "4g")
               .config("spark.sql.timestampType", "TIMESTAMP_NTZ"))
    if account and account_key and not local_only:
        account_host = f"{account}.dfs.core.windows.net"
        builder = (builder
                   .config("spark.hadoop.fs.azure.account.key." + account_host, account_key)
                   .config("spark.hadoop.fs.azure.account.auth.type." + account_host, "SharedKey"))
    return builder.getOrCreate()

def clean_tmdb(tmdb):
    """One row per movie: valid imdb_id, no duplicates, 0 -> null, real date type."""
    df = (tmdb
          .withColumn("imdb_id", F.trim(F.lower(F.col("imdb_id"))))
          .filter(F.col("imdb_id").rlike("^tt[0-9]+$")))

    # keep one row per imdb_id (the one with most votes)
    payload_tie = F.to_json(F.struct(*[F.col(c) for c in sorted(df.columns)]))
    w = Window.partitionBy("imdb_id").orderBy(F.col("vote_count").desc_nulls_last(), F.col("id").asc_nulls_last(), F.col("title").asc_nulls_last(), payload_tie.asc())
    df = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    for c in ["budget", "revenue", "runtime"]:
        parsed = F.expr(f"try_cast(cast(`{c}` as string) as bigint)")
        df = df.withColumn(c, F.when(parsed > 0, parsed))  # 0 / invalid values mean unknown -> null
    return df.withColumn("release_date", F.to_date("release_date", "yyyy-MM-dd"))


def build_genres(movies):
    """dim_genre + bridge_movie_genre from the nested genres list."""
    g = movies.select("imdb_id", F.explode("genres").alias("g"))
    bridge = g.select("imdb_id", F.col("g.id").alias("genre_id")).dropDuplicates()
    dim = g.select(F.col("g.id").alias("genre_id"), F.col("g.name").alias("genre_name"))
    tie = F.to_json(F.struct(*[F.col(column) for column in sorted(dim.columns)]))
    window = Window.partitionBy("genre_id").orderBy(
        F.col("genre_name").isNull().asc(),
        F.length("genre_name").desc_nulls_last(),
        F.lower("genre_name").asc_nulls_last(),
        F.col("genre_name").asc_nulls_last(),
        tie.asc(),
    )
    dim = dim.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1).drop("_rn")
    return dim, bridge


def build_companies(movies):
    """dim_production_company + bridge_movie_company from the nested production_companies list."""
    c = movies.select("imdb_id", F.explode("production_companies").alias("c"))
    bridge = c.select("imdb_id", F.col("c.id").alias("company_id")).dropDuplicates()
    dim = c.select(F.col("c.id").alias("company_id"), F.col("c.name").alias("company_name"),
                   F.col("c.origin_country").alias("origin_country"))
    tie = F.to_json(F.struct(*[F.col(column) for column in sorted(dim.columns)]))
    window = Window.partitionBy("company_id").orderBy(
        F.col("company_name").isNull().asc(),
        F.length("company_name").desc_nulls_last(),
        F.lower("company_name").asc_nulls_last(),
        F.col("company_name").asc_nulls_last(),
        F.col("origin_country").isNull().asc(),
        F.length("origin_country").desc_nulls_last(),
        F.lower("origin_country").asc_nulls_last(),
        F.col("origin_country").asc_nulls_last(),
        tie.asc(),
    )
    dim = dim.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1).drop("_rn")
    return dim, bridge

def build_people(movies):
    """dim_person + bridge_movie_cast_crew: top-5 billed actors and directors."""
    cast = (movies.select("imdb_id", F.explode("credits.cast").alias("p"))
            .filter(F.col("p.order") < 5)
            .select("imdb_id",
                    F.col("p.id").alias("person_id"), F.col("p.name").alias("person_name"),
                    F.col("p.gender").alias("gender"),
                    F.col("p.known_for_department").alias("known_for_department"),
                    F.col("p.popularity").alias("popularity"),
                    F.lit("Actor").alias("role"),
                    F.col("p.character").alias("character_name"),
                    F.col("p.order").alias("billing_order")))

    crew = (movies.select("imdb_id", F.explode("credits.crew").alias("p"))
            .filter(F.col("p.job") == "Director")
            .select("imdb_id",
                    F.col("p.id").alias("person_id"), F.col("p.name").alias("person_name"),
                    F.col("p.gender").alias("gender"),
                    F.col("p.known_for_department").alias("known_for_department"),
                    F.col("p.popularity").alias("popularity"),
                    F.lit("Director").alias("role"),
                    F.lit(None).cast("string").alias("character_name"),
                    F.lit(None).cast("long").alias("billing_order")))

    people = cast.unionByName(crew)
    bridge = (people.select("imdb_id", "person_id", "role", "character_name", "billing_order")
              .dropDuplicates(["imdb_id", "person_id", "role"]))
    person_dim = people.select("person_id", "person_name", "gender", "known_for_department", "popularity")
    person_tie = F.to_json(F.struct(*[F.col(c) for c in sorted(person_dim.columns)]))
    person_window = Window.partitionBy("person_id").orderBy(
        F.col("popularity").desc_nulls_last(), F.col("person_name").asc_nulls_last(), person_tie.asc())
    dim = person_dim.withColumn("_rn", F.row_number().over(person_window)).filter(F.col("_rn") == 1).drop("_rn")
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
        F.concat((F.floor(F.year("release_date") / 10) * 10).cast("string"), F.lit("s")).alias("decade"))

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

    source = (omdb
        .withColumn("_rotten_raw", F.get(
            F.filter(
                F.col("Ratings"),
                lambda r: r["Source"] == "Rotten Tomatoes"
            ),
            0
        ).getField("Value"))
        .withColumn("_oscar_wins", F.expr("try_cast(regexp_extract(Awards, 'Won ([0-9]+) Oscar', 1) as int)"))
        .withColumn("_total_wins", F.expr("try_cast(regexp_extract(Awards, '([0-9]+) wins?', 1) as int)"))
        .withColumn("_nominations_count", F.expr("try_cast(regexp_extract(Awards, '([0-9]+) nominations?', 1) as int)"))
        .withColumn("_rotten_score", F.expr("try_cast(regexp_replace(_rotten_raw, '%', '') as int)")))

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
        F.col("_nominations_count").alias("nominations_count")
    )

    window = Window.partitionBy("imdb_id").orderBy(
        F.col("imdb_votes").desc_nulls_last(),
        F.col("imdb_rating").desc_nulls_last(),
        F.col("metascore").desc_nulls_last()
        , F.to_json(F.struct(*[F.col(c) for c in sorted(df.columns)])).asc()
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

    selected = (bom.select(
        F.trim(F.lower(F.col("imdb_id"))).alias("imdb_id"),
        money("domestic_revenue").alias("bom_domestic"),
        money("international_revenue").alias("bom_international"),
        money("worldwide_revenue").alias("bom_worldwide"),
        money("opening_weekend").alias("opening_weekend"),
        na("distributor").alias("distributor"),
        na("mpaa_rating").alias("bom_mpaa"))
        )
    tie = F.to_json(F.struct(*[F.col(c) for c in sorted(selected.columns)]))
    return (selected.withColumn("_rn", F.row_number().over(Window.partitionBy("imdb_id").orderBy(F.col("bom_worldwide").desc_nulls_last(), F.col("bom_domestic").desc_nulls_last(), F.col("distributor").asc_nulls_last(), tie.asc())))
            .filter(F.col("_rn") == 1).drop("_rn"))

def _normalized_distributor_name(column):
    """Return the canonical distributor value shared by the fact and dimension."""
    cleaned = F.trim(column)
    return F.when(cleaned.isNull() | (cleaned == ""), F.lit("Unknown")).otherwise(cleaned)


def _budget_tier(budget):
    """Classify known budgets while preserving missing values as SQL NULL."""
    return (F.when(budget.isNull(), F.lit(None).cast("string"))
            .when(budget < 10_000_000, "Low")
            .when(budget < 100_000_000, "Mid")
            .otherwise("Blockbuster"))


def build_dim_distributor(df):
    """One row per distributor ('Unknown' when missing) with a surrogate key."""
    names = df.select(
        F.col("distributor_name"), F.col("_distributor_norm").alias("_norm")
    ).distinct()
    known = names.filter(F.col("_norm") != "unknown").withColumn(
        "distributor_key", F.xxhash64(F.col("_norm"))
    ).filter(F.col("distributor_key") != -1)
    # Hash collisions can map distinct normalized names to the same key. Keep
    # the same deterministic representative every run before adding Unknown.
    key_window = Window.partitionBy("distributor_key").orderBy(
        F.col("distributor_name").asc_nulls_last()
    )
    known = (known.withColumn("_row_num", F.row_number().over(key_window))
             .filter(F.col("_row_num") == 1)
             .drop("_row_num"))
    unknown = names.sparkSession.createDataFrame([(-1, "Unknown", "unknown")], ["distributor_key", "distributor_name", "_norm"])
    return known.unionByName(unknown).select("distributor_key", "distributor_name")


def build_fact(movies, omdb, bom):
    """fact_movies: one row per movie, TMDb + OMDb + Mojo combined, with profit and ROI."""
    df = (movies.join(omdb, "imdb_id", "left").join(bom, "imdb_id", "left")
          .withColumn("distributor_name", _normalized_distributor_name(F.col("distributor")))
          .withColumn("_distributor_norm", F.lower(F.trim(F.col("distributor_name"))))
          .withColumn("distributor_key", F.when(
              F.col("_distributor_norm") == "unknown", F.lit(-1)
          ).otherwise(F.xxhash64(F.col("_distributor_norm")))))
    dim_distributor = build_dim_distributor(df)

    budget = F.col("budget")
    worldwide = F.coalesce(F.col("bom_worldwide"), F.col("revenue"))   # Mojo first, TMDb as fallback
    domestic = F.col("bom_domestic")
    international = F.coalesce(F.col("bom_international"),
                               F.when(worldwide.isNotNull() & domestic.isNotNull(), worldwide - domestic))

    budget_tier = _budget_tier(budget)
    total_wins = F.coalesce(F.col("total_wins"), F.lit(0))
    oscar_wins = F.coalesce(F.col("oscar_wins"), F.lit(0))
    fact = df.select(
        "imdb_id",
        F.col("id").alias("tmdb_id"),
        F.date_format("release_date", "yyyyMMdd").cast("int").alias("release_date_key"),
        "distributor_key",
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
        "oscar_wins", "total_wins", "nominations_count",
        (oscar_wins > 0).alias("has_oscar_win"),
        budget_tier.alias("budget_tier"),
        F.when(worldwide > 0, F.round(domestic / worldwide * 100, 2)).alias("domestic_share_pct"),
        F.when(worldwide > 0, F.round(international / worldwide * 100, 2)).alias("international_share_pct"),
        F.round((F.col("imdb_rating") + F.col("vote_average")) / 2, 2).alias("consensus_rating"),
        F.current_timestamp().cast("timestamp_ntz").alias("etl_loaded_at"),
        F.when((budget > 0) & (worldwide > 0), worldwide - budget)
        .cast("bigint")
        .alias("profit"),
        F.when((budget > 0) & (worldwide > 0), F.round((worldwide - budget) / budget * 100, 2)).alias("roi_percentage"),
        F.col("runtime").alias("runtime_minutes"),
        F.col("vote_average").alias("tmdb_rating"),
        F.col("vote_count").alias("tmdb_votes"),
        "imdb_rating", "imdb_votes", "metascore", "rotten_tomatoes_score", "popularity")
    return fact, dim_distributor


def check_integrity(tables):
    """Validate primary keys, bridge composite keys, and referential integrity."""
    fact = tables["fact_movies"]
    checks = {
        "fact: duplicate imdb_id": fact.count() - fact.select("imdb_id").distinct().count(),
        "fact: null imdb_id": fact.filter(F.col("imdb_id").isNull()).count(),
        "fact -> dim_date": fact.filter(F.col("release_date_key").isNotNull())
            .join(tables["dim_date"], fact["release_date_key"] == tables["dim_date"]["date_key"], "left_anti").count(),
        "fact -> dim_distributor": fact.join(tables["dim_distributor"], "distributor_key", "left_anti").count(),
        "genre bridge -> fact": tables["bridge_movie_genre"].join(fact, "imdb_id", "left_anti").count(),
        "genre bridge -> dim_genre": tables["bridge_movie_genre"].join(tables["dim_genre"], "genre_id", "left_anti").count(),
        "company bridge -> fact": tables["bridge_movie_company"].join(fact, "imdb_id", "left_anti").count(),
        "company bridge -> dim_production_company": tables["bridge_movie_company"].join(tables["dim_production_company"], "company_id", "left_anti").count(),
        "person bridge -> fact": tables["bridge_movie_cast_crew"].join(fact, "imdb_id", "left_anti").count(),
        "person bridge -> dim_person": tables["bridge_movie_cast_crew"].join(tables["dim_person"], "person_id", "left_anti").count(),
    }
    primary_keys = {
        "dim_date": ["date_key"], "dim_genre": ["genre_id"], "dim_person": ["person_id"],
        "dim_production_company": ["company_id"], "dim_distributor": ["distributor_key"],
    }
    unknown_keys = {
        "dim_date": "date_key",
        "dim_distributor": "distributor_key",
        "dim_genre": "genre_id",
        "dim_production_company": "company_id",
        "dim_person": "person_id",
    }
    for table, key_col in unknown_keys.items():
        unknown_count = tables[table].filter(F.col(key_col) == -1).count()
        checks[f"{table}: Unknown member count"] = abs(unknown_count - 1)
    composite_keys = {
        "bridge_movie_genre": ["imdb_id", "genre_id"],
        "bridge_movie_company": ["imdb_id", "company_id"],
        "bridge_movie_cast_crew": ["imdb_id", "person_id", "role"],
    }
    for table, cols in primary_keys.items():
        frame = tables[table]
        checks[f"{table}: null primary key"] = frame.filter(" OR ".join(f"{c} IS NULL" for c in cols)).count()
        checks[f"{table}: duplicate primary key"] = frame.count() - frame.select(*cols).distinct().count()
    for table, cols in composite_keys.items():
        frame = tables[table]
        checks[f"{table}: null composite key"] = frame.filter(" OR ".join(f"{c} IS NULL" for c in cols)).count()
        checks[f"{table}: duplicate composite key"] = frame.count() - frame.select(*cols).distinct().count()
    for name, bad in checks.items():
        print(("OK   " if bad == 0 else "FAIL ") + name, bad)
    if any(checks.values()):
        raise ValueError("Integrity check failed")


def write_silver(tables, run_date=None):
    """Write local single-file Parquet tables and an optional dated snapshot.

    Arrow output avoids Hadoop's Windows-only ``winutils.exe`` requirement and
    produces dashboard-ready files directly. The Silver dataset is small enough
    for these validated tables to be collected to the driver for local export.
    """
    output_roots = [PROCESSED_DIR]
    if run_date:
        output_roots.append(PROCESSED_DIR / run_date)
    for name, df in tables.items():
        arrow_table = _silver_arrow_table(name, df)
        for output_root in output_roots:
            output_root.mkdir(parents=True, exist_ok=True)
            destination = output_root / f"{name}.parquet"
            temporary = output_root / f"{name}.parquet.tmp"
            pq.write_table(arrow_table, temporary)
            temporary.replace(destination)
            LOGGER.info("Wrote Silver table %s to %s", name, destination,
                        extra={"event": "silver_table_written", "table": name})



def run_spark_transformation(run_date=None, local_only=False):
    """Run Silver from local partitions, optionally creating a dated output."""
    spark = get_spark(local_only=local_only)
    movies = None

    try:
        resolved_inputs = download_bronze_files(spark, local_only=local_only)
        # Read raw source files
        tmdb_raw = _read_latest_partition_records(spark, resolved_inputs["tmdb_detailed_movies_*.json"], "id")
        omdb_raw = _read_latest_partition_records(spark, resolved_inputs["omdb_movies_*.json"], "imdbID")
        bom_raw = _read_latest_partition_records(spark, resolved_inputs["bom_movies_*.json"], "imdb_id")

        # Stop early if any required source is missing
        missing = [
            name for name, data in [
                ("TMDb", tmdb_raw),
                ("OMDb", omdb_raw),
                ("Box Office Mojo", bom_raw)
            ]
            if data is None
        ]

        if missing:
            raise FileNotFoundError(
                "Missing required raw data: " + ", ".join(missing)
            )

        # Clean source data
        omdb = clean_omdb(omdb_raw)
        bom = clean_bom(bom_raw)
        movies = clean_tmdb(tmdb_raw).cache()

        # Build dimensions and bridge tables
        dim_genre, bridge_genre = build_genres(movies)
        dim_company, bridge_company = build_companies(movies)
        dim_person, bridge_person = build_people(movies)
        dim_date = build_dim_date(movies)
        fact, dim_distributor = build_fact(movies, omdb, bom)

        # Add one canonical Unknown member per dimension, keeping each schema intact.
        def with_unknown(frame, key_col, values):
            unknown = frame.sparkSession.createDataFrame([values], frame.schema)
            source_rows = frame.filter(F.col(key_col).isNull() | (F.col(key_col) != -1))
            return source_rows.unionByName(unknown)
        dim_date = with_unknown(dim_date, "date_key", (-1, None, None, None, None, "Unknown", "Unknown"))
        dim_genre = with_unknown(dim_genre, "genre_id", (-1, "Unknown"))
        dim_company = with_unknown(dim_company, "company_id", (-1, "Unknown", "Unknown"))
        dim_person = with_unknown(dim_person, "person_id", (-1, "Unknown", None, "Unknown", None))

        # Collect all Silver tables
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
            "source_rows": source_counts,
            "join_match_rates": {
                "tmdb_to_omdb": omdb.join(tmdb_ids, "imdb_id", "inner").select("imdb_id").distinct().count() / max(source_counts["tmdb"], 1),
                "tmdb_to_bom": bom.join(tmdb_ids, "imdb_id", "inner").select("imdb_id").distinct().count() / max(source_counts["tmdb"], 1),
                "omdb_to_bom": omdb.join(bom.select("imdb_id"), "imdb_id", "inner").select("imdb_id").distinct().count() / max(source_counts["omdb"], 1),
            },
            "table_rows": {name: frame.count() for name, frame in tables.items()},
        }
        LOGGER.info("Source join match rates: %s", quality["join_match_rates"], extra={"event": "source_join_match_rates"})
        # Display table row counts
        for name, df in tables.items():
            print(name, df.count())

        # Remove prior pass markers before validation/export so failed runs cannot
        # leave a stale successful quality report behind.
        report_paths = [PROCESSED_DIR / "silver_quality_report.json"]
        if run_date:
            report_paths.append(PROCESSED_DIR / run_date / "silver_quality_report.json")
        for report_path in report_paths:
            report_path.unlink(missing_ok=True)

        # Validate relationships
        check_integrity(tables)

        quality["integrity_assertions"] = "passed"
        # Persist latest and optional date-stamped Silver tables locally.
        write_silver(tables, run_date=run_date)

        # Publish the pass report only after every Parquet table has been written.
        PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
        report = json.dumps(quality, indent=2)
        (PROCESSED_DIR / "silver_quality_report.json").write_text(report, encoding="utf-8")
        if run_date:
            snapshot_dir = PROCESSED_DIR / run_date
            snapshot_dir.mkdir(parents=True, exist_ok=True)
            (snapshot_dir / "silver_quality_report.json").write_text(report, encoding="utf-8")
        LOGGER.info("Silver quality report written", extra={"event": "silver_quality_report_written"})

        # Display a sample of the fact table
        fact.select(
            "imdb_id",
            "title",
            "budget",
            "worldwide_revenue",
            "profit",
            "roi_percentage",
            "distributor_key",
            "mpaa_rating",
            "imdb_rating"
        ).show(5, truncate=False)

    finally:
        if movies is not None:
            movies.unpersist()

        for frame in locals().get("tables", {}).values():
            frame.unpersist()

        if spark is not None:
            spark.stop()
        print("Spark session stopped.")


def main():
    parser = argparse.ArgumentParser(description="Build local ReelScope Silver Parquet tables")
    parser.add_argument("--local-only", action="store_true",
                        help="Do not configure or attempt Azure Bronze access")
    parser.add_argument("--run-date", help="Also write a snapshot under data/processed/YYYY-MM-DD")
    args = parser.parse_args()
    if args.run_date and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", args.run_date):
        parser.error("--run-date must use YYYY-MM-DD format")
    run_spark_transformation(run_date=args.run_date, local_only=args.local_only)


if __name__ == "__main__":
    main()
