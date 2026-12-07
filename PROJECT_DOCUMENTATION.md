# ReelScope — See Beyond the Screen

### End-to-End Movie Box Office, Ratings & Metadata Data Engineering Pipeline

**Prepared by:** Youssef Alaa | **Program:** Digital Egypt Pioneers Initiative (DEPI) — Round 5 | Microsoft Data Engineering Track | **Warehouse:** `ReelScope_DW` (SQL Server Express) | **Orchestrator:** Apache Airflow (Docker)

---

## 1. Executive Overview

Cinema performance is recorded across metadata catalogs, critic and audience rating aggregators, and box-office trackers. Each source uses different identifiers, fields, and coverage, leaving analysts to reconcile incomplete datasets before answering a deceptively simple question: *Do big budgets guarantee higher ROI, or do critical acclaim and Oscar wins drive sustainable box-office returns?*

ReelScope brings TMDb, OMDb, and Box Office Mojo records together around IMDb identifiers, then organizes the results into a consistent analytical Star Schema. The current project baseline is **6,624 verified movies** in `dbo.fact_movies` in `ReelScope_DW` on `YOUSSEF\SQLEXPRESS`. Airflow coordinates extraction, Spark builds and validates the Silver layer, and SQL Server Express provides the Gold warehouse for reporting and analysis.

The warehouse supports questions such as:

- How do worldwide revenue, budget, profit, and return on investment vary by release year?
- Which genres and distributors are associated with higher revenue or ROI?
- What share of reported worldwide revenue is domestic versus international?
- How do ratings, awards, and Oscar wins relate to financial performance?
- Which people, companies, and genres are associated with each movie?

The primary consumers are data analysts, BI developers, and project stakeholders evaluating financial performance, ratings, awards, genres, distributors, production companies, and film talent.

## 2. System Architecture & Medallion Design

```mermaid
flowchart TD
    SOURCES[TMDb API · OMDb API · Box Office Mojo]
    BRONZE[Bronze · date-partitioned JSON and checkpoints]
    SPARK[Apache Spark · clean_and_transform.py]
    SILVER[Silver · canonical Parquet and dated snapshots]
    QUALITY[Silver quality report]
    STAGING[stg.* · NVARCHAR(4000)]
    MERGE[Validated idempotent SQL MERGE]
    GOLD[dbo.* · ReelScope_DW]
    AUDIT[dbo.etl_load_audit]
    VIEWS[Four analytical views]
    BI[Analytical and BI consumers]

    SOURCES --> BRONZE --> SPARK --> SILVER --> STAGING --> MERGE --> GOLD --> VIEWS --> BI
    SPARK --> QUALITY
    MERGE --> AUDIT
```

The Airflow DAG `reelscope_end_to_end_etl` coordinates this local-file pipeline. Optional Azure Blob/ADLS configuration supports Bronze upload, restore, and transform input fallback; the active Gold target is SQL Server Express in `ReelScope_DW`.

| Layer | Responsibility | Durable output |
|---|---|---|
| **Bronze** | Preserve source responses and extraction progress so work can resume. | `data/raw/YYYY-MM-DD/*.json`, `data/checkpoints/extraction_state.json`, and OMDb quota state. |
| **Silver** | Normalize source data, derive measures, enforce table schemas, and validate keys and relationships. | `data/processed/*.parquet`, optional `data/processed/YYYY-MM-DD/` snapshots, and `silver_quality_report.json`. |
| **Gold** | Validate staged records and maintain typed warehouse tables with auditable upserts. | `stg.*`, `dbo.*`, and `dbo.etl_load_audit` in `ReelScope_DW`. |

## 3. Data Ingestion Layer (Bronze)

The extractors in `src/extract/` preserve source responses as date-partitioned JSON and track completed IDs so interrupted work can resume.

### TMDb discovery and detail capture

`tmdb_extractor.py` divides its configured target across `popularity.desc` (30%), `vote_count.desc` (40%), and `revenue.desc` (30%). Discovery filters with `vote_count.gte=200`, excludes IDs already seen, and stops at 500 pages per strategy. A shared request-start limiter coordinates discovery and up to five concurrent detail requests. Retry handling covers 429 and selected 5xx responses, supports numeric or HTTP-date `Retry-After`, caps server-requested waits at 30 seconds, and rejects unsuccessful JSON responses. Completed details are saved every 250 successes. API key query values are redacted from handled request errors.

### OMDb enrichment and quota management

`omdb_extractor.py` enriches IMDb IDs from TMDb detail data. It rotates through `OMDB_API_KEYS` in a thread-safe round-robin pool with up to two workers. Daily usage is reserved in blocks of 25, up to 1,000 calls per key per UTC day. `omdb_daily_usage.json` stores UTC dates and hashed key fingerprints rather than raw keys. HTTP 401/429 responses or a provider quota response exhaust the active key; 429 handling waits briefly before rotation. `Movie not found!` is recorded separately from transient network and rate-limit failures. Successful and not-found outcomes are checkpointed every 250 items.

### Box Office Mojo collection

`bom_extractor.py` processes IMDb IDs sequentially with a configured `User-Agent` and randomized request delays of 1.2–2.5 seconds. The title page supplies title, rating, distributor, release, and box-office fields. When release details are incomplete, the scraper follows a release link and parses that page as a fallback. A confirmed 404 is recorded as missing; 202/403/429, empty or challenge responses, and transient request failures remain eligible for retry. Successful and confirmed-missing results both count toward the 100-outcome checkpoint interval.

### Resume state and durable output

`src/utils/extraction_state.py` defines the shared `--run-date` and `--dry-run` flags and validates partition dates. Extractors write under `data/raw/<run-date>/` and maintain `data/checkpoints/extraction_state.json`; OMDb quota reservations are stored in `data/checkpoints/omdb_daily_usage.json`. JSON persistence uses unique temporary files in the destination directory, flushes and `fsync()`s data, then commits with atomic `os.replace()`. Cross-process advisory locks use `fcntl.flock` on POSIX and `msvcrt.locking` on Windows to protect checkpoint and quota read-modify-write cycles. Optional Azure Blob helpers can restore missing Bronze files without replacing local copies.

## 4. Data Transformation & Quality Layer (Silver)

`src/transform/clean_and_transform.py` turns recursively discovered TMDb, OMDb, and BOM partitions into the nine Silver tables.

### Execution and input resolution

The Airflow `transform_silver` task executes `docker exec` against `reelscope-spark-master`, then invokes `/opt/spark/bin/spark-submit` with master `spark://spark-master:7077`. It supplies `PYTHONPATH=/opt/spark/work-dir`, `SPARK_MASTER_URL`, and the run-date argument. The `--local-only` option selects Spark local mode and disables Azure Bronze fallback. In cluster mode, the transform can configure ABFS account-key access when the optional Azure account settings are present.

The transform searches `RAW_DATA_DIR` recursively for TMDb detail, OMDb movie, and BOM movie JSON files. If local files for a source are absent, optional ADLS fallback uses `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ACCOUNT_KEY`, and `AZURE_CONTAINER_BRONZE`. Deterministic Spark windows order records by partition date, source path, and serialized payload so repeated IDs resolve consistently. Discovery spans raw partitions; `--run-date` controls Silver output partitioning, not a filter on Bronze input.

### Cleaning, dimensions, facts, and measures

TMDb movie records use normalized IMDb IDs and deterministic deduplication that prefers higher vote counts. Invalid or zero budget, revenue, and runtime values become unknown; release dates are typed as dates. OMDb ratings and award text are parsed into numeric ratings, vote counts, award totals, and nominations. BOM amounts are parsed as integers, with nonpositive values set to null. Genre, production company, person, and date dimensions are derived from TMDb data; the cast/crew bridge includes the first five billed actors and directors. Distributor names are normalized consistently for facts and dimensions, with an `xxhash64` key over the normalized name and `-1` for `Unknown`.

The fact projection derives the following measures and indicators:

| Column | Current derivation |
|---|---|
| `profit` | `worldwide_revenue - budget` when both budget and worldwide revenue are positive; otherwise null. Worldwide revenue prefers BOM and falls back to TMDb revenue. |
| `roi_percentage` | `(worldwide_revenue - budget) / budget * 100`, rounded to two decimal places, only when both budget and worldwide revenue are positive. |
| `budget_tier` | Null for missing budget; `Low` below 10,000,000; `Mid` below 100,000,000; otherwise `Blockbuster`. |
| `domestic_share_pct` | Domestic revenue divided by worldwide revenue, times 100, when worldwide revenue is positive. |
| `international_share_pct` | International revenue divided by worldwide revenue, times 100, when worldwide revenue is positive. International revenue can fall back to worldwide minus domestic when both are present. |
| `consensus_rating` | Mean of OMDb `imdb_rating` and TMDb `vote_average`, rounded to two decimal places. |
| `has_oscar_win` | Boolean indicating whether parsed `oscar_wins` is greater than zero; missing win counts are coalesced to zero. |

### Schema contract and quality gates

`SILVER_OUTPUT_SCHEMA` defines columns and Spark types for all nine outputs. Explicit PyArrow schemas preserve this contract even when a bridge table has zero rows.

Before export, integrity checks cover fact and dimension primary keys, all bridge composite keys, null key values, fact-to-date/distributor relationships, bridge-to-fact/dimension relationships, and exactly one `-1` Unknown member in each of the five dimensions. The transform writes canonical Parquet files under `data/processed/`; with `--run-date`, it also writes the same tables and a quality report under `data/processed/<run-date>/`. The canonical quality report is published only after all nine Parquet files succeed.

## 5. Dimensional Data Warehouse (Gold Layer — `ReelScope_DW`)

The active warehouse is SQL Server Express database `ReelScope_DW`, created and populated by `src/load/load_to_sqlserver.py` using `sql/create_dwh_schema.sql`.

```mermaid
erDiagram
    dim_date ||--o{ fact_movies : release_date
    dim_distributor ||--o{ fact_movies : distributor
    fact_movies ||--o{ bridge_movie_genre : movie
    dim_genre ||--o{ bridge_movie_genre : genre
    fact_movies ||--o{ bridge_movie_company : movie
    dim_production_company ||--o{ bridge_movie_company : company
    fact_movies ||--o{ bridge_movie_cast_crew : movie
    dim_person ||--o{ bridge_movie_cast_crew : person

    dim_date {
        BIGINT date_key PK
    }
    dim_distributor {
        BIGINT distributor_key PK
    }
    dim_genre {
        BIGINT genre_id PK
    }
    dim_production_company {
        BIGINT company_id PK
    }
    dim_person {
        BIGINT person_id PK
    }
    fact_movies {
        NVARCHAR imdb_id PK
        BIGINT release_date_key FK
        BIGINT distributor_key FK
    }
    bridge_movie_genre {
        NVARCHAR imdb_id PK, FK
        BIGINT genre_id PK, FK
    }
    bridge_movie_company {
        NVARCHAR imdb_id PK, FK
        BIGINT company_id PK, FK
    }
    bridge_movie_cast_crew {
        NVARCHAR imdb_id PK, FK
        BIGINT person_id PK, FK
        NVARCHAR role PK
    }
```

The fact table is keyed by IMDb ID. Its date and distributor keys connect to shared dimensions, while bridge tables represent movie-to-genre, movie-to-company, and movie-to-person role relationships. The diagram shows only primary and foreign keys; the complete typed contract follows.

### Warehouse data dictionary

Types and nullability below are the SQL Server target definitions from `sql/create_dwh_schema.sql`. Staging columns are intentionally excluded here; all corresponding `stg.*` source columns are nullable `NVARCHAR(4000)`.

#### `dbo.fact_movies`

| Column | SQL Server type | Nullability / key |
|---|---|---|
| `imdb_id` | `NVARCHAR(20)` | `NOT NULL`, primary key |
| `tmdb_id` | `BIGINT` | NULL |
| `release_date_key` | `BIGINT` | NULL, FK to `dim_date.date_key` |
| `distributor_key` | `BIGINT` | NULL, FK to `dim_distributor.distributor_key` |
| `title` | `NVARCHAR(1000)` | NULL |
| `original_language` | `NVARCHAR(20)` | NULL |
| `mpaa_rating` | `NVARCHAR(50)` | NULL |
| `awards_summary` | `NVARCHAR(2000)` | NULL |
| `poster_url` | `NVARCHAR(2000)` | NULL |
| `budget` | `BIGINT` | NULL |
| `domestic_revenue` | `BIGINT` | NULL |
| `international_revenue` | `BIGINT` | NULL |
| `worldwide_revenue` | `BIGINT` | NULL |
| `opening_weekend` | `BIGINT` | NULL |
| `oscar_wins` | `BIGINT` | NULL |
| `total_wins` | `BIGINT` | NULL |
| `nominations_count` | `BIGINT` | NULL |
| `has_oscar_win` | `BIT` | NULL |
| `budget_tier` | `NVARCHAR(50)` | NULL |
| `domestic_share_pct` | `DECIMAL(18,2)` | NULL |
| `international_share_pct` | `DECIMAL(18,2)` | NULL |
| `consensus_rating` | `DECIMAL(18,2)` | NULL |
| `etl_loaded_at` | `DATETIME2(6)` | NULL |
| `profit` | `BIGINT` | NULL |
| `roi_percentage` | `DECIMAL(18,2)` | NULL |
| `runtime_minutes` | `BIGINT` | NULL |
| `tmdb_rating` | `DECIMAL(18,2)` | NULL |
| `tmdb_votes` | `BIGINT` | NULL |
| `imdb_rating` | `DECIMAL(18,2)` | NULL |
| `imdb_votes` | `BIGINT` | NULL |
| `metascore` | `DECIMAL(18,2)` | NULL |
| `rotten_tomatoes_score` | `DECIMAL(18,2)` | NULL |
| `popularity` | `FLOAT` | NULL |
| `dw_created_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dw_updated_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |

#### Dimensions

| Table | Column | SQL Server type | Nullability / key |
|---|---|---|---|
| `dbo.dim_date` | `date_key` | `BIGINT` | `NOT NULL`, primary key |
| `dbo.dim_date` | `full_date` | `DATE` | NULL |
| `dbo.dim_date` | `year` | `BIGINT` | NULL |
| `dbo.dim_date` | `quarter` | `BIGINT` | NULL |
| `dbo.dim_date` | `month` | `BIGINT` | NULL |
| `dbo.dim_date` | `month_name` | `NVARCHAR(30)` | NULL |
| `dbo.dim_date` | `decade` | `NVARCHAR(20)` | NULL |
| `dbo.dim_date` | `dw_created_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.dim_date` | `dw_updated_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.dim_distributor` | `distributor_key` | `BIGINT` | `NOT NULL`, primary key |
| `dbo.dim_distributor` | `distributor_name` | `NVARCHAR(500)` | NULL |
| `dbo.dim_distributor` | `dw_created_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.dim_distributor` | `dw_updated_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.dim_genre` | `genre_id` | `BIGINT` | `NOT NULL`, primary key |
| `dbo.dim_genre` | `genre_name` | `NVARCHAR(200)` | NULL |
| `dbo.dim_genre` | `dw_created_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.dim_genre` | `dw_updated_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.dim_production_company` | `company_id` | `BIGINT` | `NOT NULL`, primary key |
| `dbo.dim_production_company` | `company_name` | `NVARCHAR(1000)` | NULL |
| `dbo.dim_production_company` | `origin_country` | `NVARCHAR(10)` | NULL |
| `dbo.dim_production_company` | `dw_created_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.dim_production_company` | `dw_updated_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.dim_person` | `person_id` | `BIGINT` | `NOT NULL`, primary key |
| `dbo.dim_person` | `person_name` | `NVARCHAR(500)` | NULL |
| `dbo.dim_person` | `gender` | `BIGINT` | NULL |
| `dbo.dim_person` | `known_for_department` | `NVARCHAR(200)` | NULL |
| `dbo.dim_person` | `popularity` | `FLOAT` | NULL |
| `dbo.dim_person` | `dw_created_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.dim_person` | `dw_updated_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |

#### Bridge tables

| Table | Column | SQL Server type | Nullability / key |
|---|---|---|---|
| `dbo.bridge_movie_genre` | `imdb_id` | `NVARCHAR(20)` | `NOT NULL`, composite PK; FK to `fact_movies` |
| `dbo.bridge_movie_genre` | `genre_id` | `BIGINT` | `NOT NULL`, composite PK; FK to `dim_genre` |
| `dbo.bridge_movie_genre` | `dw_created_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.bridge_movie_genre` | `dw_updated_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.bridge_movie_company` | `imdb_id` | `NVARCHAR(20)` | `NOT NULL`, composite PK; FK to `fact_movies` |
| `dbo.bridge_movie_company` | `company_id` | `BIGINT` | `NOT NULL`, composite PK; FK to `dim_production_company` |
| `dbo.bridge_movie_company` | `dw_created_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.bridge_movie_company` | `dw_updated_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.bridge_movie_cast_crew` | `imdb_id` | `NVARCHAR(20)` | `NOT NULL`, composite PK; FK to `fact_movies` |
| `dbo.bridge_movie_cast_crew` | `person_id` | `BIGINT` | `NOT NULL`, composite PK; FK to `dim_person` |
| `dbo.bridge_movie_cast_crew` | `role` | `NVARCHAR(30)` | `NOT NULL`, composite PK |
| `dbo.bridge_movie_cast_crew` | `character_name` | `NVARCHAR(1000)` | NULL |
| `dbo.bridge_movie_cast_crew` | `billing_order` | `BIGINT` | NULL |
| `dbo.bridge_movie_cast_crew` | `dw_created_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |
| `dbo.bridge_movie_cast_crew` | `dw_updated_at` | `DATETIME2(6)` | `NOT NULL`, default `SYSUTCDATETIME()` |

#### Audit table

| Table | Column | SQL Server type | Nullability / key |
|---|---|---|---|
| `dbo.etl_load_audit` | `audit_id` | `BIGINT IDENTITY(1,1)` | `NOT NULL`, primary key |
| `dbo.etl_load_audit` | `run_id` | `UNIQUEIDENTIFIER` | `NOT NULL` |
| `dbo.etl_load_audit` | `run_timestamp` | `DATETIME2(6)` | `NOT NULL` |
| `dbo.etl_load_audit` | `table_name` | `SYSNAME` | `NOT NULL` |
| `dbo.etl_load_audit` | `rows_staged` | `BIGINT` | `NOT NULL` |
| `dbo.etl_load_audit` | `rows_inserted` | `BIGINT` | `NOT NULL` |
| `dbo.etl_load_audit` | `rows_updated` | `BIGINT` | `NOT NULL` |
| `dbo.etl_load_audit` | `status` | `NVARCHAR(20)` | `NOT NULL` |

#### Analytical views

| View | Output columns | Definition summary |
|---|---|---|
| `dbo.vw_financial_by_year` | `year`, `movie_count`, `total_worldwide_revenue`, `total_budget`, `total_profit`, `average_roi_percentage` | Groups fact rows by `dim_date.year`, with a left join from fact to date. |
| `dbo.vw_genre_performance` | `genre_id`, `genre_name`, `movie_count`, `total_worldwide_revenue`, `total_profit`, `average_roi_percentage` | Aggregates distinct movie count and financial fields through the movie-genre bridge. |
| `dbo.vw_distributor_summary` | `distributor_key`, `distributor_name`, `movie_count`, `total_worldwide_revenue`, `total_budget`, `total_profit`, `average_roi_percentage` | Groups fact measures by distributor, retaining dimension rows with a left join. |
| `dbo.vw_oscar_impact` | `has_oscar_win`, `movie_count`, `total_worldwide_revenue`, `average_worldwide_revenue`, `total_oscar_wins`, `average_roi_percentage` | Groups fact financial and Oscar measures by `has_oscar_win`. |

### Staging, validation, and merge behavior

The DDL defines one `stg.*` table corresponding to each of the nine Silver tables. Staging columns are nullable `NVARCHAR(4000)` to allow fast ingestion without loading-order foreign-key constraints. The loader truncates each staging table before inserting that table’s rows and enables `fast_executemany` for nonempty batches.

Before merge, the loader checks target `NVARCHAR` size limits, key nulls, and castability to target numeric/date/time types. Errors identify the target table, column, and key. The load order places dimensions first, then `fact_movies`, then the three bridges. Key-based merges use `TRY_CAST` to target types. Matched changes are detected with `EXISTS (SELECT source_value EXCEPT SELECT target_value)`, which treats two null values as equal. `OUTPUT $action` supplies insert/update row counts.

Each table is processed in its own transaction. On a table error, the loader rolls back that table and attempts to write a `FAILED` audit row; the nine-table load as a whole is not atomic. Post-load verification checks that the latest audit run includes all nine successful tables, `fact_movies` is nonempty, each of the five dimensions has exactly one `-1` member, and the fact/bridge relationships have no orphans.

The generated `MERGE` inserts new keys and updates changed rows; it has no `WHEN NOT MATCHED BY SOURCE THEN DELETE` clause. A source row removed from a later Silver snapshot therefore does not automatically delete the corresponding Gold row.

## 6. Workflow Orchestration & Infrastructure

### DAG tasks, dependencies, and retry policy

The DAG file is `dags/reelscope_etl_dag.py`. The seven tasks form a serial dependency chain:

```text
preflight_extract
  -> extract_tmdb
  -> extract_omdb
  -> extract_bom
  -> transform_silver
  -> load_sqlserver_gold
  -> data_quality_audit
```

| Task | Operator / action | Timeout |
|---|---|---|
| `preflight_extract` | Python operator validates source credentials and SQL settings, then performs `SELECT 1`. | Inherits one hour. |
| `extract_tmdb` | Bash operator runs the TMDb extractor with `--run-date`. | 2 hours |
| `extract_omdb` | Bash operator runs the OMDb extractor with `--run-date`. | 2 hours |
| `extract_bom` | Bash operator runs the BOM scraper with `--run-date`. | 5 hours |
| `transform_silver` | Bash operator invokes `docker exec ... spark-submit ... clean_and_transform.py --run-date ...`. | Inherits one hour. |
| `load_sqlserver_gold` | Bash operator runs the SQL Server loader against canonical Parquet files. | 2 hours |
| `data_quality_audit` | Python operator verifies the latest warehouse load and referential integrity. | 30 minutes |

Default arguments set two retries, a three-minute retry delay, a one-hour task execution timeout, and `depends_on_past=False`. Extractor, transform, loader, and audit tasks override the timeout where shown. The DAG has `catchup=False`, `max_active_runs=1`, a naive start date of 2026-12-01 at 08:00, and schedule `0 8 */3 * *` (08:00 on matching days of each month, not a fixed 72-hour interval).

All four extract/transform commands render `macros.datetime.now().strftime('%Y-%m-%d')` when their task command is templated. This is wall-clock time in the Airflow container’s timezone; the expression itself does not specify UTC. Each task renders separately, so a run that crosses midnight can use more than one partition date. The extractors’ own fallback date is UTC, but the DAG supplies an explicit date argument.

### Docker Compose and images

- `docker-compose.yaml` defines Airflow init, webserver, and scheduler services; a Postgres 15 metadata database; and Spark master and worker services. SQL Server is not a Compose service: Airflow reaches the host SQL Server using `SQLSERVER_DOCKER_HOST` (default `host.docker.internal`) and `SQLSERVER_PORT`.
- Airflow mounts `dags/`, `src/`, `data/`, `.env`, `sql/`, and the Docker socket. It sets `PYTHONPATH=/opt/airflow`. The Docker socket and Docker CLI support the DAG’s `docker exec` into the Spark master container.
- Spark master and worker mount the repository at `/opt/spark/work-dir` and the data directory at `/opt/spark/work-dir/data`; `PYTHONPATH` points at the work directory and Ivy cache is mounted at `/tmp/.ivy2`.
- `Dockerfile.airflow` is based on `apache/airflow:2.10.4-python3.11`. It installs the Docker CLI and ODBC dependencies, registers Microsoft’s package signing key and Debian/Ubuntu repository using `/etc/os-release`, installs Microsoft ODBC Driver 18, then installs `requirements.txt` and the Airflow Docker provider as the `airflow` user.
- `Dockerfile.spark` is based on `apache/spark:3.5.3`, installs `python-dotenv` and `pyarrow>=4,<13`, installs the Hadoop/Azure jars used by optional ABFS access, prepares `/tmp/.ivy2`, and runs as user `spark`.

## 7. Engineering Challenges & Production Solutions

### 1. Cross-Source Entity Resolution & Schema Heterogeneity

**Problem.** TMDb, OMDb, and Box Office Mojo publish different identifiers and fields. TMDb has its own numeric `id` plus `imdb_id`; OMDb uses `imdbID`; Box Office Mojo records are keyed by IMDb ID.

**Root Cause.** Source IDs are not interchangeable, and each source has partial coverage. Requiring a match from all sources would drop movies with missing ratings or box-office records.

**Engineering Solution.** The Silver layer normalizes IMDb IDs and uses them as the canonical cross-source key. The TMDb movie set drives the fact projection, with left joins to OMDb and BOM so missing enrichment does not remove a movie. Source identifiers remain distinct (`tmdb_id`, `imdb_id`). Each of the five dimensions contains one `-1` Unknown member, verified before export.

### 2. API Rate Limits, Daily Quota Exhaustion & Anti-Scraping Protections

**Problem.** TMDb and OMDb enforce request limits, while Box Office Mojo can challenge or throttle automated requests. Treating every failed request as a missing movie would silently reduce coverage.

**Root Cause.** Discovery strategies can overlap, OMDb limits are tracked per key and UTC day, and a bot challenge is not equivalent to a confirmed 404.

**Engineering Solution.** TMDb discovery spreads requests across `popularity.desc`, `vote_count.desc`, and `revenue.desc`, with shared pacing, bounded retries, and capped `Retry-After` handling. OMDb rotates multiple API keys and persists daily quota reservations in `omdb_daily_usage.json` without storing raw keys. Box Office Mojo is scraped sequentially with 1.2–2.5 second randomized delays. Confirmed 404s are checkpointed as missing; 202/403/429 and transient responses remain eligible for retry. When title-page fields are incomplete, the scraper follows and parses the release-page DOM.

### 3. Long-Running Fault Tolerance & Atomic State Persistence

**Problem.** Long extraction runs can stop partway through discovery, enrichment, or scraping, and concurrent processes may update the same checkpoint or quota state.

**Root Cause.** A shared temporary filename can collide, and an unlocked JSON read-modify-write can overwrite another process's progress. Saving only at the end makes recovery expensive.

**Engineering Solution.** Cross-process locks use `fcntl.flock` on POSIX and `msvcrt.locking` on Windows to protect checkpoint and quota updates. State and extractor JSON outputs use unique temporary files, flush and `fsync()` their contents, then atomically replace the destination with `os.replace()`. Bounded checkpoint batches reduce the amount of work lost on interruption, while date-partitioned Bronze files under `data/raw/YYYY-MM-DD/` preserve each run's outputs.

### 4. Airflow Data Interval (`{{ ds }}`) vs. Wall-Clock Execution Date Partitioning

**Problem.** A scheduled Airflow run's `{{ ds }}` is its logical data-interval date, not necessarily the calendar date when extraction executes.

**Root Cause.** The original extractor commands used the interval start date. That is useful for interval-based backfills, but does not label data with execution-day wall-clock time.

**Engineering Solution.** The DAG now renders `macros.datetime.now().strftime('%Y-%m-%d')` for all three extractors and passes the date to `clean_and_transform.py --run-date`. Extractors use it for `data/raw/<run-date>/`; the transform uses it for a dated Silver snapshot and also updates canonical Parquet files. The expression uses the Airflow container's local timezone, not an explicitly specified UTC timezone, and each task renders independently. A run spanning midnight can still use different partition dates.

### 5. Deterministic Spark Deduplication, Null-Budget Classification & Empty-Table Parquet Export

**Problem.** Repeated source rows can yield inconsistent dimension values or duplicate keys. Missing budgets must stay unknown, and empty bridge tables still need a usable Parquet schema.

**Root Cause.** Unordered deduplication leaves representative selection unspecified. Null values can fall through a conditional classification, while an empty Arrow batch has no data from which to infer its schema.

**Engineering Solution.** Spark windows with explicit ordering and serialized-row tie-breakers select deterministic representatives. Null budgets remain null instead of falling into the `Blockbuster` branch. Integrity checks run before export, the success report is written only after all nine Parquet files succeed, and explicit `pyarrow.Schema` definitions allow zero-row tables to serialize with the agreed columns and types.

### 6. Containerized Airflow-to-Windows SQL Server Express Connectivity & ODBC Driver 18

**Problem.** Airflow runs in Linux containers while SQL Server Express is hosted on Windows. The connection needs a Linux ODBC driver, a reachable TCP listener, and authentication supported by the container.

**Root Cause.** Windows named-instance discovery and integrated authentication are not automatically available inside a Linux container. Driver 18 installation also depends on Microsoft's signed package repository matching the base image.

**Engineering Solution.** `Dockerfile.airflow` registers Microsoft's signing key and distribution-matched repository using `/etc/os-release`, then installs `msodbcsql18` and `docker.io` for the DAG's Docker CLI use. SQL Server TCP/IP is configured on the selected port (the `.env.example` value is `14330`). Compose routes Airflow through `host.docker.internal` with SQL credentials; the preflight checks driver/settings and runs a read-only `SELECT 1`. Local Windows execution can use trusted authentication when configured.

### 7. Idempotent Incremental Warehouse Loading (`stg.*` → `SQL MERGE` → `dbo.*`)

**Problem.** Typed Silver values must be loaded safely into a constrained warehouse while respecting foreign keys and avoiding unnecessary updates on retries.

**Root Cause.** Direct bulk insertion couples input staging to target types and key order. Unchecked casts can turn invalid values into nulls, and ordinary comparisons are unreliable when compared values are null.

**Engineering Solution.** Nullable `stg.*` tables use `NVARCHAR(4000)` for bulk staging. The loader validates target string lengths, key nulls, and `TRY_CAST` compatibility before merge. Dimensions load before the fact and bridges. Key-based SQL `MERGE` uses `EXCEPT` for null-safe change detection and `OUTPUT $action` for row counts. Per-table transactions record `SUCCEEDED` or `FAILED` status in `dbo.etl_load_audit`, and post-load checks verify the latest run and relationships. Upserts do not delete Gold rows absent from a later Silver snapshot.

### 8. Credential Hygiene & Repository Hardening

**Problem.** Secrets in tracked files or request/connection diagnostics can leak credentials, while scratch artifacts can obscure the authoritative warehouse schema.

**Root Cause.** HTTP exceptions may include API-key query values and ODBC diagnostics may echo `UID` or `PWD` fragments. Local credentials should not be source-controlled, and scratch SQL should not be confused with the warehouse DDL.

**Engineering Solution.** API keys and database credentials are supplied through `.env` or process environment; `.env` is gitignored, and `.env.example` contains placeholders. Request, Azure, and ODBC error messages redact credential-bearing values. The scratch query `sql/TestPipeline.sql` was removed, leaving `sql/create_dwh_schema.sql` as the warehouse DDL.

## 8. Deployment, Configuration & Verification Guide

### Environment variable reference

Copy `.env.example` to `.env` and replace the placeholder credentials locally. Do not commit `.env`, put secrets in shell history, or paste secret values into documentation.

| Variable | Example/default in `.env.example` | Use |
|---|---|---|
| `TMDB_API_KEY` | Placeholder | TMDb API authentication. |
| `OMDB_API_KEYS` | Two placeholder entries | Comma-separated OMDb API keys; code also accepts legacy `OMDB_API_KEY`. |
| `SQLSERVER_HOST` | `localhost` | Local SQL Server host. |
| `SQLSERVER_PORT` | `14330` | SQL Server TCP listener port. |
| `SQLSERVER_DATABASE` | `ReelScope_DW` | Required warehouse database name. |
| `SQLSERVER_TRUSTED_CONNECTION` | `true` | Local Windows trusted-auth setting. |
| `SQLSERVER_ODBC_DRIVER` | `auto` | ODBC driver selection. |
| `SQLSERVER_USER` | Blank | SQL-authentication user; set for Dockerized Airflow SQL login. |
| `SQLSERVER_PASSWORD` | Blank | SQL-authentication password; set for Dockerized Airflow SQL login. |
| `SQLSERVER_DOCKER_HOST` | `host.docker.internal` | Host SQL Server name from Airflow container. |
| `SQLSERVER_DOCKER_TRUSTED_CONNECTION` | `false` | Compose’s SQL authentication selection for container. |
| `AIRFLOW_ADMIN_USER` | `admin` | Airflow UI administrator name. |
| `AIRFLOW_ADMIN_PASSWORD` | Placeholder | Required Airflow UI administrator password. |
| `AIRFLOW_DB_USER` | `airflow` | Required Postgres/Airflow metadata username. |
| `AIRFLOW_DB_PASSWORD` | Placeholder | Required Postgres/Airflow metadata password. |
| `AIRFLOW_DB_NAME` | `airflow` | Airflow metadata database name. |
| `LOG_LEVEL` | `INFO` | Application logging level. |
| `TMDB_MAX_MOVIES` | `2000` | TMDb discovery target. |
| `REQUEST_TIMEOUT` | `15` | HTTP request timeout in seconds. |
| `AZURE_STORAGE_CONNECTION_STRING` | Blank | Optional extractor Blob upload/restore configuration. |
| `AZURE_STORAGE_ACCOUNT_NAME` | Placeholder | Optional ADLS account name used by transform fallback. |
| `AZURE_STORAGE_ACCOUNT_KEY` | Placeholder | Optional ADLS account key used by transform fallback. |
| `AZURE_CONTAINER_BRONZE` | `bronze` | Optional raw source container. |
| `AZURE_CONTAINER_SILVER` | `silver` | Optional Azure container setting. |
| `AZURE_CONTAINER_GOLD` | `gold` | Optional Azure container setting; not used by the active SQL Server Gold load. |

The Compose configuration overrides `SQLSERVER_HOST` with `SQLSERVER_DOCKER_HOST`, passes `SQLSERVER_PORT`, and defaults Dockerized trusted authentication to false. For a local Windows loader, the example host/port and `SQLSERVER_TRUSTED_CONNECTION` must match the installed SQL Server Express configuration. The example `SQLSERVER_PORT` is only a sample; configure SQL Server TCP/IP to listen on that port.

### Setup and Docker Compose

1. Install Docker Desktop and SQL Server Express. Enable TCP/IP in SQL Server Configuration Manager and configure a reachable TCP port.
2. Copy `.env.example` to `.env`. Set TMDb and OMDb credentials, required Airflow/Postgres passwords, and SQL Server credentials for the Dockerized Airflow connection. Keep real values out of version control.
3. Initialize the warehouse by executing `sql/create_dwh_schema.sql` in SQL Server Management Studio with permission to create the database and objects. The SQL Server loader also reads and executes this DDL as part of its setup.
4. Build and start the stack from the repository root:

   ```bash
   docker compose up -d --build
   ```

5. Open the Airflow UI at `http://localhost:8080` and enable/trigger `reelscope_end_to_end_etl`. The Spark master UI is exposed at `http://localhost:8081`.

### Standalone CLI examples

Run standalone commands from the repository root with Python 3.11+ and the packages in `requirements.txt`. Extraction dry-run reports candidate and skipped counts without API requests or extraction result/checkpoint writes:

- TMDb: `python src/extract/tmdb_extractor.py --dry-run --run-date 2026-12-07`
- OMDb: `python src/extract/omdb_extractor.py --dry-run --run-date 2026-12-07`
- BOM: `python src/extract/bom_extractor.py --dry-run --limit 10 --run-date 2026-12-07`

To transform local Bronze files and write canonical plus dated Silver output, use `python src/transform/clean_and_transform.py --local-only --run-date 2026-12-07`. The SQL Server loader reads canonical `data/processed/<table>.parquet` files and has no `--run-date` flag; run it with `python src/load/load_to_sqlserver.py`.

### Read-only SQL verification examples

After a load, these queries inspect the baseline count, most recent audit rows, and dimension sentinel counts. Run them in a SQL client connected to `ReelScope_DW`.

```sql
USE [ReelScope_DW];

SELECT COUNT_BIG(*) AS fact_movie_count
FROM dbo.fact_movies;

WITH latest_run AS (
    SELECT TOP (1) run_id
    FROM dbo.etl_load_audit
    GROUP BY run_id
    ORDER BY MAX(audit_id) DESC
)
SELECT a.run_id, a.table_name, a.rows_staged, a.rows_inserted,
       a.rows_updated, a.status
FROM dbo.etl_load_audit AS a
JOIN latest_run AS r ON r.run_id = a.run_id
ORDER BY a.audit_id;

SELECT 'dim_date' AS table_name, COUNT_BIG(*) AS unknown_rows
FROM dbo.dim_date WHERE date_key = -1
UNION ALL
SELECT 'dim_distributor', COUNT_BIG(*)
FROM dbo.dim_distributor WHERE distributor_key = -1
UNION ALL
SELECT 'dim_genre', COUNT_BIG(*)
FROM dbo.dim_genre WHERE genre_id = -1
UNION ALL
SELECT 'dim_production_company', COUNT_BIG(*)
FROM dbo.dim_production_company WHERE company_id = -1
UNION ALL
SELECT 'dim_person', COUNT_BIG(*)
FROM dbo.dim_person WHERE person_id = -1;
```

## 9. Analytics Integration & Future Scalability Roadmap

Power BI can connect to SQL Server database `ReelScope_DW` and model the declared fact/dimension and bridge relationships. The views `dbo.vw_financial_by_year`, `dbo.vw_genre_performance`, `dbo.vw_distributor_summary`, and `dbo.vw_oscar_impact` provide aggregate entry points for financial, genre, distributor, and Oscar analysis. The repository does not currently contain a Power BI report or its connection configuration.

Recommended next engineering increments are:

- Add CI/CD validation for Python compilation, automated unit/integration tests for extraction state and transformation contracts, and static checks for SQL/schema parity.
- Activate optional ADLS Gen2 Bronze access in a controlled deployment by supplying the documented account and container settings, while retaining the local filesystem path for development.
- Evaluate a separately validated forecasting workflow for box-office revenue and ROI using the existing historical measures; no forecasting model is currently implemented.

---

## 10. Author & Program Attribution

**Prepared by Youssef Alaa**

Digital Egypt Pioneers Initiative (DEPI) — Round 5 | Microsoft Data Engineering Track
