# ReelScope — See Beyond the Screen

![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Apache Airflow 2.10.4](https://img.shields.io/badge/Apache_Airflow-2.10.4-017CEE?logo=apacheairflow&logoColor=white)
![Apache Spark 3.5.3](https://img.shields.io/badge/Apache_Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![SQL Server Express](https://img.shields.io/badge/SQL_Server-Express-CC2927?logo=microsoftsqlserver&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

**ReelScope** is an end-to-end data engineering project that brings together movie metadata, ratings, awards, and box-office information from multiple sources. It collects data from the TMDb and OMDb APIs and Box Office Mojo, preserves the raw records locally, transforms and validates them with Apache Spark, and loads the resulting datasets into a SQL Server data warehouse.

The project follows a **Medallion Architecture** and uses **Apache Airflow** to orchestrate the workflow in a Dockerized environment. Its goal is to make movie-industry data easier to connect, query, and analyze — from a film's genres and production details to its ratings and financial performance.

---

## Table of Contents

- [Project at a Glance](#project-at-a-glance)
- [Architecture](#architecture)
- [Pipeline Workflow](#pipeline-workflow)
- [Data Sources](#data-sources)
- [Medallion Data Layers](#medallion-data-layers)
- [Data Warehouse](#data-warehouse)
- [Engineering Highlights](#engineering-highlights)
- [Technology Stack](#technology-stack)
- [Repository Structure](#repository-structure)
- [Setup and Configuration](#setup-and-configuration)
- [Run the Pipeline](#run-the-pipeline)
- [Outputs](#outputs)
- [Documentation](#documentation)
- [Author](#author)

---

## Project at a Glance

| Area | Implementation |
|---|---|
| Data sources | TMDb API, OMDb API, Box Office Mojo |
| Architecture | Medallion Architecture — Bronze, Silver, Gold |
| Orchestration | Apache Airflow |
| Processing | Apache Spark |
| Intermediate storage | Local JSON and Parquet files |
| Data warehouse | SQL Server Express — `ReelScope_DW` |
| Warehouse model | Star Schema with fact, dimension, and bridge tables |
| Runtime environment | Docker Compose |

ReelScope uses the IMDb ID as the common identifier when matching movie records across sources. TMDb IDs are retained as source identifiers and are not treated as interchangeable with IMDb IDs.

## Architecture

```mermaid
flowchart TD
    subgraph Sources["External Data Sources"]
        TMDB["TMDb API"]
        OMDB["OMDb API"]
        BOM["Box Office Mojo"]
    end

    subgraph Bronze["Bronze — Local Raw Data"]
        RAW["Date-partitioned JSON files"]
        STATE["Extraction checkpoints"]
        USAGE["OMDb daily usage"]
    end

    subgraph Silver["Silver — Apache Spark"]
        CLEAN["Clean, standardize and combine"]
        PARQUET["Nine Parquet datasets"]
        QUALITY["Silver quality report"]
    end

    subgraph Gold["Gold — SQL Server: ReelScope_DW"]
        STAGING["stg.* staging tables"]
        MERGE["Validated incremental MERGE"]
        DWH["dbo.* Star Schema"]
        AUDIT["ETL load audit"]
        VIEWS["Analytical views"]
    end

    AIRFLOW["Apache Airflow DAG"]

    TMDB --> RAW
    OMDB --> RAW
    BOM --> RAW
    STATE -. resume progress .-> TMDB
    STATE -. resume progress .-> OMDB
    STATE -. resume progress .-> BOM
    USAGE -. quota tracking .-> OMDB
    RAW --> CLEAN
    CLEAN --> PARQUET
    CLEAN --> QUALITY
    PARQUET --> STAGING
    STAGING --> MERGE
    MERGE --> DWH
    MERGE --> AUDIT
    DWH --> VIEWS
    AIRFLOW -. orchestrates .-> RAW
    AIRFLOW -. orchestrates .-> CLEAN
    AIRFLOW -. orchestrates .-> MERGE
```

The active workflow is defined in `dags/reelscope_etl_dag.py` and is named **`reelscope_end_to_end_etl`**.

## Pipeline Workflow

The DAG runs seven tasks in a sequential dependency chain:

```text
preflight_extract
       |
       v
extract_tmdb
       |
       v
extract_omdb
       |
       v
extract_bom
       |
       v
transform_silver
       |
       v
load_sqlserver_gold
       |
       v
data_quality_audit
```

| Order | Task ID | Responsibility |
|---:|---|---|
| 1 | `preflight_extract` | Checks the required source credentials and verifies SQL Server connectivity using a read-only `SELECT 1`. |
| 2 | `extract_tmdb` | Discovers candidate movies and retrieves their TMDb details. |
| 3 | `extract_omdb` | Enriches the movie records with OMDb metadata and ratings. |
| 4 | `extract_bom` | Collects available Box Office Mojo information for IMDb IDs found in the TMDb detail output. |
| 5 | `transform_silver` | Submits the Spark transformation and creates the Silver Parquet datasets and quality report. |
| 6 | `load_sqlserver_gold` | Loads the canonical Silver Parquet datasets into SQL Server staging and warehouse tables. |
| 7 | `data_quality_audit` | Runs the post-load warehouse verification checks. |

### DAG configuration

- **DAG ID:** `reelscope_end_to_end_etl`
- **Schedule:** every three days (`timedelta(days=3)`)
- **Start date:** December 1, 2026, at 08:00 UTC
- **Catchup:** disabled
- **Maximum active runs:** `1`
- **Default retries:** `2`, with a three-minute delay
- **Run date:** Airflow's logical date, rendered through `{{ ds }}` in `YYYY-MM-DD` format

The logical run date is passed to the extraction tasks and the dated Silver snapshot. This keeps the partition date tied to the Airflow run rather than to the time at which an individual task happens to execute.

## Data Sources

Each source contributes a different part of the movie record.

| Source | Collection method | Main contribution |
|---|---|---|
| **TMDb** | API | Movie discovery, TMDb and IMDb identifiers, titles, release details, genres, production companies, cast and crew, popularity, ratings, and vote counts. |
| **OMDb** | API | IMDb-oriented metadata, IMDb rating, Metascore, Rotten Tomatoes score, rated classification, and award information. |
| **Box Office Mojo** | Web extraction | Available box-office figures and release/distributor information. |

### Matching records across sources

The sources use different identifiers. ReelScope uses the **IMDb ID** as the shared movie key when joining records from TMDb, OMDb, and Box Office Mojo. The TMDb ID is retained separately as a source attribute.

Not every movie is represented in every source. The transformation uses TMDb records as the base movie population and enriches them with matching OMDb and Box Office Mojo data where available. Missing enrichment is not automatically treated as a missing movie.

## Medallion Data Layers

### Bronze — Raw extraction

The extractors save source responses as JSON files in date-partitioned folders. Checkpoint and API-usage state are maintained separately.

```text
data/
├── raw/
│   └── YYYY-MM-DD/
│       ├── tmdb_movie_ids_*.json
│       ├── tmdb_detailed_movies_*.json
│       ├── omdb_movies_*.json
│       └── bom_movies_*.json
└── checkpoints/
    ├── extraction_state.json
    └── omdb_daily_usage.json
```

The exact output filenames include source-specific naming and the run date.

### Silver — Cleaned and transformed data

Apache Spark reads the available raw datasets, standardizes fields, resolves duplicates, combines matching records, derives analytical measures, and checks data integrity.

The transformation creates nine Parquet datasets:

| Dataset | Purpose |
|---|---|
| `fact_movies` | Movie-level attributes, ratings, awards, financial values, and derived measures. |
| `dim_date` | Release-date attributes for time-based analysis. |
| `dim_distributor` | Distributor lookup data. |
| `dim_genre` | Genre lookup data. |
| `dim_production_company` | Production-company lookup data. |
| `dim_person` | Cast and crew person attributes. |
| `bridge_movie_genre` | Movie-to-genre relationships. |
| `bridge_movie_company` | Movie-to-production-company relationships. |
| `bridge_movie_cast_crew` | Movie-to-person relationships and role information. |

The transformation writes canonical files to `data/processed/`. When a run date is provided, it also writes a dated snapshot to `data/processed/<run-date>/`.

A `silver_quality_report.json` file records the Silver integrity checks.

### Gold — SQL Server warehouse

The Gold layer is stored in the SQL Server database **`ReelScope_DW`**. The loader reads the canonical Silver Parquet files, stages the data, validates values, and merges the records into the dimensional warehouse.

The database schema is defined in `sql/create_dwh_schema.sql`.

## Data Warehouse

The warehouse follows a **Star Schema** centered on `dbo.fact_movies`. Dimension tables hold descriptive attributes, while bridge tables represent many-to-many relationships.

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

### Warehouse tables

| Table | Role |
|---|---|
| `dbo.fact_movies` | Central movie fact table, keyed by `imdb_id`. |
| `dbo.dim_date` | Release-date attributes. |
| `dbo.dim_distributor` | Distributor attributes. |
| `dbo.dim_genre` | Genre attributes. |
| `dbo.dim_production_company` | Production-company attributes. |
| `dbo.dim_person` | Cast and crew person attributes. |
| `dbo.bridge_movie_genre` | Movie-to-genre relationships. |
| `dbo.bridge_movie_company` | Movie-to-production-company relationships. |
| `dbo.bridge_movie_cast_crew` | Movie-to-person relationships, including roles. |
| `dbo.etl_load_audit` | Per-run, per-table load counts and status. |

The DDL also defines four analytical views:

| View | Intended use |
|---|---|
| `dbo.vw_financial_by_year` | Financial performance grouped by release year. |
| `dbo.vw_genre_performance` | Movie counts and financial measures by genre. |
| `dbo.vw_distributor_summary` | Movie counts and financial measures by distributor. |
| `dbo.vw_oscar_impact` | Financial measures grouped by Oscar-win status. |

## Engineering Highlights

### Incremental extraction and recovery

- Completed source IDs are stored in `data/checkpoints/extraction_state.json`, allowing later runs to skip work that has already been completed.
- Extraction output is persisted before the corresponding IDs are added to the shared checkpoint.
- JSON files are written through temporary files and atomic replacement to reduce the risk of partially written outputs.
- File locks protect shared checkpoint and OMDb usage updates from concurrent writes.

### API handling and request control

- TMDb requests use a shared, thread-safe request-start limiter. Transient HTTP and network failures are retried, and `Retry-After` is respected when supplied.
- OMDb supports multiple API keys through `OMDB_API_KEYS`; daily usage is tracked by UTC date in `data/checkpoints/omdb_daily_usage.json`.
- Box Office Mojo requests are sequential and paced with randomized delays. Confirmed missing pages are handled separately from temporary challenge or throttling responses.

### Spark transformation and data quality

- The transformation defines explicit output schemas for all nine Silver datasets, including empty datasets.
- Deduplication uses deterministic ordering.
- Derived fields include `profit`, `roi_percentage`, `consensus_rating`, `budget_tier`, `domestic_share_pct`, `international_share_pct`, and `has_oscar_win`.
- Integrity checks cover primary-key uniqueness, bridge composite keys, fact/dimension relationships, bridge relationships, and the Unknown (`-1`) member in each dimension.

### SQL Server loading and audit

- Silver records are loaded into `stg.*` staging tables before being merged into `dbo.*` warehouse tables.
- The loader validates target string lengths and data-type compatibility before merging.
- Dimensions are loaded before the fact and bridge tables to respect foreign-key dependencies.
- Null-safe change detection distinguishes inserted and updated records.
- Per-table outcomes are recorded in `dbo.etl_load_audit`, and the final DAG task verifies the warehouse after loading.

## Technology Stack

| Technology | Role |
|---|---|
| **Python 3.11** | Extraction scripts, pipeline utilities, and SQL Server loading. |
| **TMDb API** | Movie discovery and metadata. |
| **OMDb API** | Ratings, awards, and additional movie metadata. |
| **Box Office Mojo** | Box-office and release information. |
| **Requests** | HTTP requests to source services. |
| **BeautifulSoup / lxml** | HTML parsing for Box Office Mojo pages. |
| **Apache Spark 3.5.3** | Silver-layer processing and transformation. |
| **PyArrow / Parquet** | Typed, columnar Silver datasets. |
| **Apache Airflow 2.10.4** | Workflow orchestration and task management. |
| **SQL Server Express** | Gold data warehouse. |
| **SQLAlchemy / pyodbc** | SQL Server connectivity and database operations. |
| **Docker / Docker Compose** | Containerized runtime environment. |
| **PostgreSQL 15** | Airflow metadata database. |

## Repository Structure

```text
ReelScope/
├── dags/
│   └── reelscope_etl_dag.py
├── data/
│   ├── checkpoints/
│   ├── raw/
│   └── processed/
├── sql/
│   ├── create_dwh_schema.sql
│   └── erdplus.png
├── src/
│   ├── extract/
│   │   ├── tmdb_extractor.py
│   │   ├── omdb_extractor.py
│   │   └── bom_extractor.py
│   ├── transform/
│   │   └── clean_and_transform.py
│   ├── load/
│   │   ├── load_to_sqlserver.py
│   │   └── load_to_gold.py
│   └── utils/
│       ├── config.py
│       ├── extraction_state.py
│       └── pipeline_guard.py
├── Dockerfile.airflow
├── Dockerfile.spark
├── docker-compose.yaml
├── requirements.txt
├── .env.example
├── README.md
└── PROJECT_DOCUMENTATION.md
```

The active Airflow DAG uses `src/load/load_to_sqlserver.py` for the Gold load. `src/load/load_to_gold.py` is present in the repository but is not part of the active DAG workflow.

## Setup and Configuration

### Prerequisites

- Docker Desktop with Docker Compose.
- SQL Server Express configured to accept TCP/IP connections from the Docker environment.
- TMDb API credentials.
- OMDb API key or keys.
- A SQL Server ODBC driver compatible with the host and container configuration.

### Configure environment variables

Create a local `.env` file from the supplied template:

**Windows PowerShell**

```powershell
Copy-Item .env.example .env
```

**macOS / Linux**

```bash
cp .env.example .env
```

Update the placeholders in `.env` with your own values. Do not commit `.env` or share credentials in screenshots, logs, or documentation.

Important settings:

| Variable | Purpose |
|---|---|
| `TMDB_API_KEY` | TMDb API authentication. |
| `OMDB_API_KEYS` | Comma-separated OMDb API keys. The extractor also accepts the legacy `OMDB_API_KEY` name. |
| `TMDB_MAX_MOVIES` | TMDb discovery target; default is `2000`. |
| `REQUEST_TIMEOUT` | HTTP request timeout in seconds; default is `15`. |
| `SQLSERVER_HOST` | SQL Server hostname for local execution. |
| `SQLSERVER_PORT` | SQL Server TCP port, if using a host and port rather than a named instance. |
| `SQLSERVER_DATABASE` | Warehouse database name; normally `ReelScope_DW`. |
| `SQLSERVER_TRUSTED_CONNECTION` | Authentication mode for local SQL Server connections. |
| `SQLSERVER_ODBC_DRIVER` | ODBC driver selection; `auto` checks for supported installed drivers. |
| `SQLSERVER_DOCKER_HOST` | Host address used by Airflow containers to reach SQL Server; default is `host.docker.internal`. |
| `SQLSERVER_DOCKER_TRUSTED_CONNECTION` | Authentication mode for the container-to-SQL Server connection. |
| `SQLSERVER_USER` / `SQLSERVER_PASSWORD` | SQL authentication credentials when required by the Dockerized Airflow connection. |
| `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | Airflow UI administrator credentials. |
| `AIRFLOW_DB_USER` / `AIRFLOW_DB_PASSWORD` | PostgreSQL credentials used by Airflow. |
| `AIRFLOW_DB_NAME` | Airflow metadata database name. |
| `LOG_LEVEL` | Application logging level; default is `INFO`. |

For the Dockerized Airflow connection, SQL Server must be reachable from inside the containers. The sample Compose configuration uses `host.docker.internal`. Configure SQL authentication for this connection by supplying `SQLSERVER_USER` and `SQLSERVER_PASSWORD` and setting `SQLSERVER_DOCKER_TRUSTED_CONNECTION=false`.

### Prepare the SQL Server warehouse

The warehouse DDL is maintained in:

```text
sql/create_dwh_schema.sql
```

The SQL Server loader uses the checked-in schema script during setup when the database objects need to be created. It can also be executed through SQL Server Management Studio using a login with the required database and schema permissions.

## Run the Pipeline

### Start the Docker services

From the project root, after configuring `.env` and SQL Server connectivity:

```bash
docker compose up -d --build
```

The Compose stack starts the Airflow webserver, scheduler and initialization service, PostgreSQL metadata database, and Spark master and worker.

- **Airflow UI:** `http://localhost:8080`
- **Spark Master UI:** `http://localhost:8081`

### Trigger a run in Airflow

1. Open the Airflow UI.
2. Find the `reelscope_end_to_end_etl` DAG.
3. Confirm that the required credentials and SQL Server connection are configured.
4. Trigger the DAG when you intend to run the pipeline.
5. Follow task progress in the Graph or Grid view.
6. Review the logs for `data_quality_audit` after the load completes.

The DAG has `catchup=False`, so it does not automatically create runs for every historical schedule interval.

### Optional extractor dry runs

The extractors provide a `--dry-run` option to count eligible candidates without making source requests or writing extraction results and checkpoints.

Inside the Airflow container, from `/opt/airflow`, the extractors can be invoked in module mode:

```bash
docker compose exec airflow-scheduler python -m src.extract.tmdb_extractor --dry-run --run-date 2026-12-07
docker compose exec airflow-scheduler python -m src.extract.omdb_extractor --dry-run --run-date 2026-12-07
docker compose exec airflow-scheduler python -m src.extract.bom_extractor --dry-run --run-date 2026-12-07
```

Use a date appropriate to the partition you intend to inspect. A dry run is a planning check, not a complete end-to-end pipeline execution.

## Outputs

| Output | Location |
|---|---|
| Raw source records | `data/raw/<run-date>/` |
| Shared extraction checkpoint | `data/checkpoints/extraction_state.json` |
| OMDb daily usage state | `data/checkpoints/omdb_daily_usage.json` |
| Silver Parquet datasets | `data/processed/*.parquet` |
| Dated Silver snapshot | `data/processed/<run-date>/` |
| Silver quality report | `data/processed/silver_quality_report.json` |
| SQL Server warehouse | `ReelScope_DW` |
| Table-level load audit | `dbo.etl_load_audit` |
| Analytical views | `dbo.vw_financial_by_year`, `dbo.vw_genre_performance`, `dbo.vw_distributor_summary`, `dbo.vw_oscar_impact` |

## Documentation

- **[Project Description](PROJECT_DESCRIPTION.md)** — a concise introduction to ReelScope, its purpose, and its value.
- **[Project Documentation](PROJECT_DOCUMENTATION.md)** — detailed architecture, pipeline stages, data model, configuration, and operating notes.

## Author

Developed by **Youssef Alaa** (`YoussefAlaa83`) as a project for the **Digital Egypt Pioneers Initiative (DEPI) — Round 5, Microsoft Data Engineering Track**.

---

*ReelScope — Connecting the story behind a movie with the numbers behind its performance.*
