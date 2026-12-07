# ReelScope — See Beyond the Screen

![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Apache Airflow 2.10.4](https://img.shields.io/badge/Apache_Airflow-2.10.4-017CEE?logo=apacheairflow&logoColor=white)
![Apache Spark 3.5.3](https://img.shields.io/badge/Apache_Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![SQL Server Express](https://img.shields.io/badge/SQL_Server-Express-CC2927?logo=microsoftsqlserver&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

ReelScope is an end-to-end movie metadata and box office data engineering pipeline. It collects movie records from the TMDb API and OMDb API and box office information from Box Office Mojo, stages JSON locally, transforms it with Apache Spark into a Silver Parquet layer, and loads a SQL Server Express star schema in `ReelScope_DW` through Apache Airflow running in Docker. The current project baseline is **6,624 verified movies** in `dbo.fact_movies` in `ReelScope_DW`.

## End-to-End Architecture & Orchestration (`reelscope_end_to_end_etl`)

```mermaid
flowchart LR
    subgraph Sources
        TMDB[TMDb API]
        OMDB[OMDb API]
        BOM[Box Office Mojo]
    end

    subgraph Bronze[Bronze — local raw JSON]
        RAW[data/raw/YYYY-MM-DD/*.json]
        STATE[data/checkpoints/extraction_state.json]
        USAGE[data/checkpoints/omdb_daily_usage.json]
    end

    subgraph Silver[Silver — Apache Spark]
        TRANSFORM[src/transform/clean_and_transform.py]
        PARQUET[data/processed/*.parquet]
        SNAPSHOT[data/processed/YYYY-MM-DD/]
        QUALITY[data/processed/silver_quality_report.json + dated copy]
    end

    subgraph Gold[Gold — SQL Server Express: ReelScope_DW]
        STAGING[stg.* NVARCHAR(4000)]
        MERGE[Idempotent SQL MERGE]
        DWH[dbo.* Star Schema]
        AUDIT[dbo.etl_load_audit]
    end

    TMDB --> RAW
    OMDB --> RAW
    BOM --> RAW
    RAW --> TRANSFORM
    STATE -. resume .-> TMDB
    STATE -. resume .-> OMDB
    STATE -. resume .-> BOM
    USAGE -. quota .-> OMDB
    TRANSFORM --> PARQUET
    TRANSFORM --> SNAPSHOT
    TRANSFORM --> QUALITY
    PARQUET --> STAGING --> MERGE --> DWH
    MERGE --> AUDIT
```

The `reelscope_end_to_end_etl` DAG is defined in `dags/reelscope_etl_dag.py`. Its seven tasks run in this order:

1. **`preflight_extract`** validates TMDb and OMDb credentials, resolves SQL Server settings, and performs a read-only `SELECT 1` connectivity check with a five-second timeout.
2. **`extract_tmdb`** discovers movie IDs and fetches TMDb movie details.
3. **`extract_omdb`** enriches candidate movies with OMDb data.
4. **`extract_bom`** scrapes Box Office Mojo records for IMDb IDs from the TMDb detail output.
5. **`transform_silver`** invokes `clean_and_transform.py` using `spark-submit` in the Spark master container and passes a `--run-date` for the dated output snapshot.
6. **`load_sqlserver_gold`** runs `src/load/load_to_sqlserver.py` against the canonical Parquet files.
7. **`data_quality_audit`** runs `verify_gold_warehouse()` after the load.

The DAG schedule is `0 8 */3 * *` with `catchup=False` and `max_active_runs=1`. Extract and transform command templates each render `macros.datetime.now().strftime('%Y-%m-%d')`; this is a wall-clock date in the Airflow container’s timezone. Each task renders its command independently, so a run crossing midnight can use different partition dates across tasks. To use UTC consistently, keep the Airflow container timezone set to UTC and avoid runs that span midnight, or change the DAG to capture one run date and reuse it.

## Key Engineering & Security Highlights

### Incremental extraction and quota handling

- `src/utils/extraction_state.py` stores completed IDs in `data/checkpoints/extraction_state.json`. JSON updates use temporary files and atomic replacement; advisory file locks protect checkpoint and OMDb quota read-modify-write operations across processes.
- TMDb discovery combines `popularity.desc`, `vote_count.desc`, and `revenue.desc` strategies, bounds discovery pagination, and fetches details with a thread pool. Transient responses use retry handling, including capped `Retry-After` waits.
- OMDb uses the comma-separated `OMDB_API_KEYS` setting with thread-safe round-robin key selection. Daily reservations are tracked in `data/checkpoints/omdb_daily_usage.json` using UTC dates.
- Box Office Mojo requests run sequentially, with randomized delays, a configured `User-Agent`, and page parsing fallbacks. Confirmed HTTP 404 outcomes are handled separately from challenge or throttling responses.
- Extracted files are written under `data/raw/<run-date>/`; extraction output includes a JSON envelope with fields appropriate to each source. The raw directory is also mounted into Airflow and Spark containers by Compose.

### Deterministic Spark transformation and quality gates

- `src/transform/clean_and_transform.py` declares `SILVER_OUTPUT_SCHEMA` for all nine tables and exports Parquet through PyArrow using explicit Arrow schemas, including for empty tables.
- Spark windows provide deterministic source and dimension deduplication. The transformation derives `profit`, `roi_percentage`, `consensus_rating`, `budget_tier`, `domestic_share_pct`, `international_share_pct`, and `has_oscar_win` with null and division guards.
- `check_integrity()` checks primary and composite keys, foreign-key relationships, and exactly one `-1` Unknown member in each of the five dimensions before publishing Parquet output and the quality report.
- The transform always writes canonical files in `data/processed/`. When supplied `--run-date`, it also writes a snapshot under `data/processed/<run-date>/` and a dated quality report. The current DAG passes a run date to enable this snapshot.

### Idempotent SQL Server load and audit

- `src/load/load_to_sqlserver.py` loads dimensions before the fact and bridge tables, stages source rows in `stg.*`, validates lengths and castability, then merges into `dbo.*`.
- Merge change detection uses SQL `EXCEPT` comparisons for null-safe value checks and `OUTPUT $action` to count inserted and updated rows. The loader uses `fast_executemany` for bulk staging and records per-table outcomes in `dbo.etl_load_audit`.
- `verify_gold_warehouse()` checks load audit status, referential integrity, and the Unknown sentinel members after loading.
- API keys and database credentials are read from environment configuration. Extractor, Azure storage, and SQL connection error paths redact credential-bearing values before logging; do not put real secrets in source control or documentation.

## Data Warehouse Star Schema (`ReelScope_DW`)

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_MOVIES : release_date
    DIM_DISTRIBUTOR ||--o{ FACT_MOVIES : distributor
    FACT_MOVIES ||--o{ BRIDGE_MOVIE_GENRE : has
    DIM_GENRE ||--o{ BRIDGE_MOVIE_GENRE : classifies
    FACT_MOVIES ||--o{ BRIDGE_MOVIE_COMPANY : produced_by
    DIM_PRODUCTION_COMPANY ||--o{ BRIDGE_MOVIE_COMPANY : credits
    FACT_MOVIES ||--o{ BRIDGE_MOVIE_CAST_CREW : features
    DIM_PERSON ||--o{ BRIDGE_MOVIE_CAST_CREW : participates

    DIM_DATE {
        BIGINT date_key PK
        DATE full_date
        BIGINT year
        BIGINT quarter
        BIGINT month
    }
    DIM_DISTRIBUTOR {
        BIGINT distributor_key PK
        NVARCHAR distributor_name
    }
    DIM_GENRE {
        BIGINT genre_id PK
        NVARCHAR genre_name
    }
    DIM_PRODUCTION_COMPANY {
        BIGINT company_id PK
        NVARCHAR company_name
        NVARCHAR origin_country
    }
    DIM_PERSON {
        BIGINT person_id PK
        NVARCHAR person_name
        BIGINT gender
        NVARCHAR known_for_department
        FLOAT popularity
    }
    FACT_MOVIES {
        NVARCHAR imdb_id PK
        BIGINT tmdb_id
        BIGINT release_date_key FK
        BIGINT distributor_key FK
        BIGINT budget
        BIGINT worldwide_revenue
        BIGINT profit
        DECIMAL roi_percentage
    }
    BRIDGE_MOVIE_GENRE {
        NVARCHAR imdb_id PK, FK
        BIGINT genre_id PK, FK
    }
    BRIDGE_MOVIE_COMPANY {
        NVARCHAR imdb_id PK, FK
        BIGINT company_id PK, FK
    }
    BRIDGE_MOVIE_CAST_CREW {
        NVARCHAR imdb_id PK, FK
        BIGINT person_id PK, FK
        NVARCHAR role PK
    }
```

The schema is created in `sql/create_dwh_schema.sql`. The script creates `ReelScope_DW` if needed, then creates `stg` landing tables and `dbo` warehouse tables. The SQL Server loader can execute this checked-in DDL during its setup.

| Object | Role / key |
|---|---|
| `dbo.dim_date` | Date dimension; primary key `date_key`. |
| `dbo.dim_distributor` | Distributor dimension; primary key `distributor_key`. |
| `dbo.dim_genre` | Genre dimension; primary key `genre_id`. |
| `dbo.dim_production_company` | Production company dimension; primary key `company_id`. |
| `dbo.dim_person` | Person dimension; primary key `person_id`. |
| `dbo.fact_movies` | Movie facts; primary key `imdb_id`, foreign keys to date and distributor. |
| `dbo.bridge_movie_genre` | Movie-to-genre relationship; composite key (`imdb_id`, `genre_id`). |
| `dbo.bridge_movie_company` | Movie-to-company relationship; composite key (`imdb_id`, `company_id`). |
| `dbo.bridge_movie_cast_crew` | Movie-to-person role relationship; composite key (`imdb_id`, `person_id`, `role`). |
| `dbo.etl_load_audit` | Per-run, per-table load counts and status. |

The DDL also defines four analytical views:

| View | Summary |
|---|---|
| `dbo.vw_financial_by_year` | Movie counts and financial totals grouped by release year. |
| `dbo.vw_genre_performance` | Movie counts and financial measures by genre. |
| `dbo.vw_distributor_summary` | Movie counts and financial measures by distributor. |
| `dbo.vw_oscar_impact` | Financial measures grouped by Oscar-win status. |

## Repository Structure

```text
.
├── dags/
│   └── reelscope_etl_dag.py
├── src/
│   ├── extract/
│   │   ├── __init__.py
│   │   ├── bom_extractor.py
│   │   ├── omdb_extractor.py
│   │   └── tmdb_extractor.py
│   ├── transform/
│   │   ├── __init__.py
│   │   └── clean_and_transform.py
│   ├── load/
│   │   ├── __init__.py
│   │   ├── load_to_sqlserver.py
│   │   └── load_to_gold.py  # alternate Delta Lake loader; not called by the active DAG
│   ├── utils/
│   │   ├── __init__.py
│   │   ├── azure_storage.py
│   │   ├── config.py
│   │   └── extraction_state.py
│   └── config.py
├── sql/
│   ├── create_dwh_schema.sql
│   └── erdplus.png
├── .env.example
├── .gitignore
├── docker-compose.yaml
├── Dockerfile.airflow
├── Dockerfile.spark
├── LICENSE
└── requirements.txt
```

## Setup, Configuration & Quickstart

### Prerequisites

- Docker Desktop with Docker Compose.
- SQL Server Express configured for TCP/IP connections from the host and Docker Desktop. The sample configuration uses port `14330`; set it to the port SQL Server actually listens on.
- Python 3.11 or later for standalone scripts. The Airflow image uses Python 3.11; the Spark image is based on Spark 3.5.3.
- TMDb and OMDb API credentials for extraction. Box Office Mojo extraction uses HTTP requests to its public pages.

### Configure the environment

Copy `.env.example` to `.env`, then replace all credential placeholders locally. Never commit `.env` or paste credentials into issue reports.

| Variable | Required / default | Purpose |
|---|---|---|
| `TMDB_API_KEY` | Required for TMDb extraction | TMDb API key. |
| `OMDB_API_KEYS` | Required for OMDb extraction | Comma-separated OMDb API keys; `OMDB_API_KEY` is also accepted by the code as a legacy fallback. |
| `SQLSERVER_HOST` | Example: `localhost` | SQL Server hostname for local execution. |
| `SQLSERVER_PORT` | Example: `14330` | SQL Server TCP port; the loader formats it with the host. |
| `SQLSERVER_DATABASE` | `ReelScope_DW` | Warehouse database; the loader requires this database name. |
| `SQLSERVER_TRUSTED_CONNECTION` | `true` in the example | Local Windows authentication setting. |
| `SQLSERVER_ODBC_DRIVER` | `auto` | Detect Driver 18 first, then Driver 17, or set an installed driver name. |
| `SQLSERVER_DOCKER_HOST` | `host.docker.internal` | Host name used by Airflow containers to reach SQL Server on the host. |
| `SQLSERVER_DOCKER_TRUSTED_CONNECTION` | `false` | Compose’s container authentication mode; SQL credentials are normally needed. |
| `SQLSERVER_USER`, `SQLSERVER_PASSWORD` | Needed for SQL authentication | SQL Server login for the Airflow loader. Keep values only in the local `.env`. |
| `AIRFLOW_ADMIN_USER` | `admin` | Airflow UI administrator username. Change the example value if desired. |
| `AIRFLOW_ADMIN_PASSWORD` | Required by Compose | Airflow UI administrator password. |
| `AIRFLOW_DB_USER`, `AIRFLOW_DB_PASSWORD` | Required by Compose | Postgres credentials used by Airflow metadata storage. |
| `AIRFLOW_DB_NAME` | `airflow` | Airflow metadata database name. |
| `TMDB_MAX_MOVIES` | `2000` | TMDb discovery target. |
| `REQUEST_TIMEOUT` | `15` seconds | HTTP request timeout used by extractors. |
| `LOG_LEVEL` | `INFO` | Logging threshold. |
| `AZURE_STORAGE_CONNECTION_STRING` | Optional | Enables extractor blob upload/restore when configured. |
| `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ACCOUNT_KEY` | Optional | Used by the transform’s ADLS Bronze fallback. |
| `AZURE_CONTAINER_BRONZE`, `AZURE_CONTAINER_SILVER`, `AZURE_CONTAINER_GOLD` | `bronze`, `silver`, `gold` | Container names used by optional Azure paths. |

For the Dockerized Airflow SQL Server connection, set `SQLSERVER_USER` and `SQLSERVER_PASSWORD`, leave integrated authentication disabled through `SQLSERVER_DOCKER_TRUSTED_CONNECTION=false`, and set `SQLSERVER_DOCKER_HOST`/`SQLSERVER_PORT` for the host’s SQL Server listener. The sample `.env` values are placeholders and must be reviewed for the local setup.

### Initialize the warehouse

The loader’s setup executes the checked-in `sql/create_dwh_schema.sql` to create `ReelScope_DW`, staging tables, warehouse tables, audit table, and views. Alternatively, open that script in SQL Server Management Studio and execute it with a login allowed to create databases and schema objects.

### Run with Docker Compose

After preparing `.env` and enabling SQL Server TCP/IP connectivity:

```bash
docker compose up -d --build
```

The Compose configuration starts Airflow webserver/scheduler/init, Postgres, and Spark master/worker services. The Airflow UI is published on `http://localhost:8080`; the Spark master UI is published on `http://localhost:8081`. The active DAG submits the transform to the Spark master container and runs the SQL Server loader from Airflow.

### Run standalone commands

From the repository root, use Python 3.11+ with the dependencies in `requirements.txt` installed. Extractor dry-run mode counts candidates without API requests or writing extraction results/checkpoints:

```bash
python src/extract/tmdb_extractor.py --dry-run --run-date 2026-12-07
python src/extract/omdb_extractor.py --dry-run --run-date 2026-12-07
python src/extract/bom_extractor.py --dry-run --limit 10 --run-date 2026-12-07
```

To run a local-only Silver transform from already-present raw partitions and create a dated Silver snapshot:

```bash
python src/transform/clean_and_transform.py --local-only --run-date 2026-12-07
```

The SQL Server loader reads the canonical Parquet files in `data/processed/` and does not accept a `--run-date` flag:

```bash
python src/load/load_to_sqlserver.py
```

The extractors default their partition date to the current UTC date when `--run-date` is omitted. The transform only writes a dated snapshot when `--run-date` is supplied; it always updates the canonical processed files.

## Author & Program Attribution

Developed by **Youssef Alaa** (`YoussefAlaa83`) as the Graduation Project for the **Digital Egypt Pioneers Initiative (DEPI) — Round 5 | Microsoft Data Engineering Track**.
