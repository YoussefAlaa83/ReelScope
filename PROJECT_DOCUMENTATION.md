# ReelScope — Project Documentation

> **See Beyond the Screen**  
> An end-to-end data engineering pipeline for connecting movie metadata, ratings, awards, and box-office performance.

**Project:** ReelScope  
**Author:** Youssef Alaa  
**Program:** Digital Egypt Pioneers Initiative (DEPI) — Round 5, Microsoft Data Engineering Track  
**Data warehouse:** `ReelScope_DW`  
**Primary workflow:** `reelscope_end_to_end_etl`

---

## Contents

1. [Project Overview](#1-project-overview)
2. [Objectives and Analytical Use Cases](#2-objectives-and-analytical-use-cases)
3. [Data Sources](#3-data-sources)
4. [Architecture](#4-architecture)
5. [Pipeline Workflow](#5-pipeline-workflow)
6. [Bronze Layer — Data Extraction](#6-bronze-layer--data-extraction)
7. [Silver Layer — Transformation and Data Quality](#7-silver-layer--transformation-and-data-quality)
8. [Gold Layer — SQL Server Data Warehouse](#8-gold-layer--sql-server-data-warehouse)
9. [Orchestration and Infrastructure](#9-orchestration-and-infrastructure)
10. [Reliability and Engineering Considerations](#10-reliability-and-engineering-considerations)
11. [Technology Stack](#11-technology-stack)
12. [Repository Structure](#12-repository-structure)
13. [Setup and Configuration](#13-setup-and-configuration)
14. [Running the Pipeline](#14-running-the-pipeline)
15. [Outputs and Deliverables](#15-outputs-and-deliverables)
16. [Current Scope and Notes](#16-current-scope-and-notes)

---

## 1. Project Overview

Movie information is spread across services that focus on different aspects of the industry. A movie catalog may provide its title, release date, genres, and production details, while rating platforms focus on audience and critic opinions. Box-office sources, in turn, provide financial figures such as domestic and worldwide revenue.

ReelScope brings these separate perspectives together. It extracts movie data from **TMDb**, enriches it with information from **OMDb**, and collects box-office records from **Box Office Mojo**. The datasets are connected through IMDb identifiers and processed into a consistent analytical model.

The pipeline follows a **Medallion Architecture**:

- **Bronze:** Source data is stored as date-partitioned JSON files, with extraction checkpoints maintained separately.
- **Silver:** Apache Spark cleans, standardizes, joins, and validates the source data before exporting nine Parquet datasets.
- **Gold:** The Silver datasets are loaded into a SQL Server data warehouse organized around a Star Schema.

Apache Airflow coordinates the workflow, while Docker Compose provides the runtime environment for Airflow, PostgreSQL, and the Spark cluster.

The result is a structured movie dataset that can be queried to explore financial performance alongside ratings, awards, genres, distributors, production companies, and cast and crew information.

## 2. Objectives and Analytical Use Cases

The project was designed around the following objectives:

- Collect movie information from multiple independent sources.
- Connect records that use different source-specific identifiers.
- Preserve extracted data so processing can be resumed after interruptions.
- Standardize and validate data before it reaches the warehouse.
- Organize the final data into a dimensional model suitable for SQL analysis and BI reporting.
- Make the pipeline repeatable through workflow orchestration.

The resulting warehouse can support questions such as:

- How do movie budgets, worldwide revenue, profit, and ROI vary by release year?
- Which genres are associated with higher revenue or return on investment?
- How do distributors compare in terms of movie count and financial performance?
- How do audience and critic ratings relate to box-office results?
- Is there a relationship between Oscar wins and a movie's financial performance?
- Which production companies and people are associated with a particular movie?

These are analytical questions the data model is designed to support; the project does not assume that correlation alone proves causation.

## 3. Data Sources

ReelScope uses three sources, each contributing a different part of the movie record.

| Source | Collection method | Main contribution |
|---|---|---|
| **TMDb** | API | Movie discovery, titles, TMDb identifiers, IMDb identifiers, release information, genres, production companies, cast and crew, popularity, ratings, and vote counts. |
| **OMDb** | API | IMDb-oriented metadata, ratings, Metascore, Rotten Tomatoes score, rated classification, and award information. |
| **Box Office Mojo** | Web extraction | Box-office information, including available domestic, international, worldwide, and opening-weekend figures, along with distributor and release details. |

### Record matching

The sources do not share one universal primary key:

- TMDb provides its own numeric movie ID and an IMDb ID when available.
- OMDb identifies titles through IMDb IDs.
- Box Office Mojo records are collected using IMDb IDs.

ReelScope uses the **IMDb ID as the common movie identifier** when combining source records. The original TMDb ID is retained as a separate attribute rather than being treated as interchangeable with the IMDb ID.

Source coverage is not always complete. A movie may have a TMDb record without a corresponding OMDb rating or Box Office Mojo result. The transformation therefore preserves the TMDb-driven movie set and enriches it with available matching information instead of requiring every source to contain every movie.

Records without a usable common IMDb identifier cannot be reliably matched across all three sources and must be handled according to the transformation and warehouse key requirements.

## 4. Architecture

The pipeline is divided into three data layers, with orchestration and infrastructure supporting the movement between them.

```mermaid
flowchart TD
    subgraph Sources["External Data Sources"]
        TMDB["TMDb API"]
        OMDB["OMDb API"]
        BOM["Box Office Mojo"]
    end

    subgraph Bronze["Bronze Layer - Local JSON"]
        RAW["Raw date-partitioned JSON"]
        CHECKPOINTS["Extraction checkpoints"]
    end

    subgraph Silver["Silver Layer - Apache Spark"]
        TRANSFORM["Clean, standardize and combine"]
        PARQUET["Nine Parquet datasets"]
        QUALITY["Silver quality report"]
    end

    subgraph Gold["Gold Layer - SQL Server"]
        STAGING["Staging tables"]
        LOAD["Validated incremental MERGE"]
        WAREHOUSE["Dimensional warehouse"]
        VIEWS["Analytical views"]
        AUDIT["ETL load audit"]
    end

    AIRFLOW["Apache Airflow - Docker"]

    TMDB --> RAW
    OMDB --> RAW
    BOM --> RAW

    CHECKPOINTS -.-> TMDB
    CHECKPOINTS -.-> OMDB
    CHECKPOINTS -.-> BOM

    RAW --> TRANSFORM
    TRANSFORM --> PARQUET
    TRANSFORM --> QUALITY
    PARQUET --> STAGING
    STAGING --> LOAD
    LOAD --> WAREHOUSE
    LOAD --> AUDIT
    WAREHOUSE --> VIEWS

    AIRFLOW -. orchestrates .-> RAW
    AIRFLOW -. orchestrates .-> TRANSFORM
    AIRFLOW -. orchestrates .-> LOAD
```

### Layer responsibilities

| Layer | Responsibility | Main outputs |
|---|---|---|
| **Bronze** | Capture source responses and maintain extraction progress. | `data/raw/<run-date>/*.json`, `data/checkpoints/` |
| **Silver** | Clean, normalize, deduplicate, combine, derive analytical fields, and validate relationships. | `data/processed/*.parquet`, `silver_quality_report.json` |
| **Gold** | Stage, type-check, and incrementally merge the data into dimensional warehouse tables. | SQL Server `stg.*`, `dbo.*`, audit records, and analytical views |

The SQL Server warehouse is named `ReelScope_DW`. SQL Server is hosted separately from the Docker Compose services; the Airflow containers connect to it through the configured host and port.

## 5. Pipeline Workflow

The active Airflow DAG is named `reelscope_end_to_end_etl`. It contains seven tasks connected in a sequential dependency chain:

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
| 1 | `preflight_extract` | Checks required source credentials and verifies SQL Server connectivity with a read-only `SELECT 1`. |
| 2 | `extract_tmdb` | Discovers candidate movies and retrieves their TMDb details. |
| 3 | `extract_omdb` | Enriches the candidate movies with OMDb metadata and ratings. |
| 4 | `extract_bom` | Collects available Box Office Mojo information for IMDb IDs obtained from TMDb detail data. |
| 5 | `transform_silver` | Runs the Spark transformation and creates the Silver Parquet datasets and quality report. |
| 6 | `load_sqlserver_gold` | Loads the canonical Silver Parquet datasets into SQL Server staging and Gold tables. |
| 7 | `data_quality_audit` | Runs the post-load warehouse verification checks. |

The dependency chain ensures that each stage starts only after the preceding task succeeds. The extractors and loader have task-level execution timeouts configured in the DAG. The default task settings include two retries with a three-minute delay.

The DAG uses `{{ ds }}` as its `--run-date` value for extraction and the dated Silver snapshot. This is Airflow's logical date formatted as `YYYY-MM-DD`, not necessarily the wall-clock date on which a task happens to execute.

## 6. Bronze Layer — Data Extraction

The extraction modules are located in `src/extract/`.

### 6.1 TMDb extraction

`tmdb_extractor.py` performs two related operations:

1. **Discovery:** Searches TMDb using multiple discovery strategies to build a candidate movie ID set.
2. **Detail enrichment:** Retrieves detailed records for the discovered movies.

The extractor uses a shared request-rate limiter and concurrent detail requests. Transient HTTP and network failures are retried, while non-retryable API errors are surfaced rather than repeatedly requested. The request logic also handles the `Retry-After` response header when the service asks the client to wait.

The configured target is controlled by `TMDB_MAX_MOVIES` (default: `2000`). Successfully retrieved detail records are persisted in batches before their IDs are added to the shared checkpoint. This ordering helps an interrupted run resume without marking an unsaved detail record as completed.

### 6.2 OMDb extraction

`omdb_extractor.py` uses IMDb IDs from the TMDb detail output to request additional movie information from OMDb.

The extractor supports multiple API keys through `OMDB_API_KEYS`, with a legacy `OMDB_API_KEY` fallback. Key selection and daily usage tracking are designed to avoid exceeding the configured per-key request allowance. Usage information is stored in `data/checkpoints/omdb_daily_usage.json`; raw API keys are not written into that usage file.

Successful records and confirmed not-found outcomes are handled separately. Transient failures are not treated as proof that a movie does not exist.

### 6.3 Box Office Mojo extraction

`bom_extractor.py` collects available box-office information for IMDb IDs obtained from the TMDb detail records.

Requests are processed sequentially with a configured User-Agent and randomized delays. The extractor parses the title page and can follow a release-details page when additional information is needed. A confirmed missing page is distinguished from a blocked, challenged, or throttled response so that temporary access problems are not incorrectly recorded as missing movies.

### 6.4 Bronze storage and checkpoints

Raw extraction results are stored in date-partitioned folders:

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

The shared extraction-state utilities provide the `--run-date` and `--dry-run` command-line options, validate date values, and manage completed IDs. JSON state and output files are written through temporary files and atomic replacement. File locking protects shared checkpoint and quota updates across processes.

A dry run counts eligible candidates without making source requests or writing extraction results and checkpoints.

## 7. Silver Layer — Transformation and Data Quality

The transformation is implemented in `src/transform/clean_and_transform.py` and executed with Apache Spark.

### 7.1 Input processing

The transformation reads the available TMDb, OMDb, and Box Office Mojo JSON data from the local raw-data area. It combines records using normalized IMDb IDs and applies deterministic deduplication so that repeated source records do not produce uncontrolled duplicate entities.

The TMDb movie records provide the base movie population. OMDb and Box Office Mojo data are joined where matching records are available, allowing incomplete source coverage to remain represented without discarding the movie.

### 7.2 Cleaning and standardization

The Silver transformation handles tasks such as:

- Normalizing movie identifiers and relevant text fields.
- Converting dates and numeric values into consistent types.
- Parsing rating and award information into analytical fields.
- Handling missing, invalid, and nonpositive financial or runtime values.
- Deduplicating source records and dimension entities deterministically.
- Building date, genre, distributor, production-company, and person dimensions.
- Creating bridge datasets for movie-to-genre, movie-to-company, and movie-to-cast/crew relationships.

### 7.3 Derived measures

The fact dataset includes calculated fields that make common analysis easier.

| Field | Meaning |
|---|---|
| `profit` | Worldwide revenue minus budget, when both required values are available and valid. |
| `roi_percentage` | Return on investment calculated from profit and budget, when the required values are valid. |
| `budget_tier` | A category derived from the movie budget. |
| `domestic_share_pct` | Domestic revenue as a percentage of worldwide revenue, when calculable. |
| `international_share_pct` | International revenue as a percentage of worldwide revenue, when calculable. |
| `consensus_rating` | Combined rating measure derived from the available OMDb IMDb rating and TMDb rating. |
| `has_oscar_win` | Indicator derived from the parsed Oscar-win count. |

Missing values are kept unknown where a reliable calculation cannot be made; they are not treated as real zero values simply to force a calculation.

### 7.4 Silver output datasets

The transformation produces nine Parquet datasets:

| Dataset | Purpose |
|---|---|
| `fact_movies` | Movie-level attributes, ratings, awards, financial values, and derived measures. |
| `dim_date` | Release-date attributes used for time-based analysis. |
| `dim_distributor` | Distributor lookup data. |
| `dim_genre` | Genre lookup data. |
| `dim_production_company` | Production-company lookup data. |
| `dim_person` | Cast and crew person attributes. |
| `bridge_movie_genre` | Movie-to-genre relationships. |
| `bridge_movie_company` | Movie-to-production-company relationships. |
| `bridge_movie_cast_crew` | Movie-to-person relationships, including role information. |

Canonical outputs are written under `data/processed/`. When a run date is supplied, a dated snapshot is also written under `data/processed/<run-date>/`.

### 7.5 Data quality checks

Before publishing the Silver outputs, the transformation checks key integrity and relationships, including:

- Primary-key uniqueness and null key values.
- Composite-key uniqueness in bridge datasets.
- Fact-to-dimension relationships.
- Bridge-to-fact and bridge-to-dimension relationships.
- The presence of exactly one `-1` Unknown member in each of the five dimensions.

The transformation uses explicit output schemas, including for empty bridge datasets, so that the Parquet structure does not depend on whether a particular run happens to contain rows for every table.

A `silver_quality_report.json` report is written with the processed data. The canonical report is published after the Parquet outputs have been successfully written.

## 8. Gold Layer — SQL Server Data Warehouse

The Gold layer is stored in the SQL Server database **`ReelScope_DW`**. Its schema is defined in `sql/create_dwh_schema.sql`.

The loader, `src/load/load_to_sqlserver.py`, reads the canonical Parquet datasets from `data/processed/`, stages the rows, validates them, and merges them into the typed warehouse tables.

### 8.1 Dimensional model

The warehouse follows a Star Schema centered on `dbo.fact_movies`.

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_MOVIES : release_date
    DIM_DISTRIBUTOR ||--o{ FACT_MOVIES : distributor

    FACT_MOVIES ||--o{ BRIDGE_MOVIE_GENRE : classified_as
    DIM_GENRE ||--o{ BRIDGE_MOVIE_GENRE : includes

    FACT_MOVIES ||--o{ BRIDGE_MOVIE_COMPANY : produced_by
    DIM_PRODUCTION_COMPANY ||--o{ BRIDGE_MOVIE_COMPANY : credited

    FACT_MOVIES ||--o{ BRIDGE_MOVIE_CAST_CREW : features
    DIM_PERSON ||--o{ BRIDGE_MOVIE_CAST_CREW : participates

    DIM_DATE {
        BIGINT date_key PK
        DATE full_date
        INT year
        INT quarter
        INT month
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
        NVARCHAR known_for_department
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

The diagram illustrates the main dimensional relationships. The actual SQL Server column definitions, data types, constraints, and indexes are maintained in `sql/create_dwh_schema.sql`.

### 8.2 Warehouse tables

| Table | Role |
|---|---|
| `dbo.fact_movies` | Central movie fact table, keyed by `imdb_id`. Contains movie attributes, ratings, awards, financial measures, and foreign keys to date and distributor. |
| `dbo.dim_date` | Calendar attributes for release-date analysis. |
| `dbo.dim_distributor` | Distributor descriptive attributes. |
| `dbo.dim_genre` | Genre descriptive attributes. |
| `dbo.dim_production_company` | Production-company descriptive attributes. |
| `dbo.dim_person` | Person attributes for cast and crew. |
| `dbo.bridge_movie_genre` | Resolves the many-to-many relationship between movies and genres. |
| `dbo.bridge_movie_company` | Resolves the many-to-many relationship between movies and production companies. |
| `dbo.bridge_movie_cast_crew` | Connects movies to people and records their roles. |
| `dbo.etl_load_audit` | Stores per-run, per-table load counts and status. |

The bridge tables use composite primary keys to prevent duplicate relationships. Foreign keys enforce the relationships between facts, dimensions, and bridges.

### 8.3 Staging and incremental loading

The loader uses a staging-to-Gold process:

1. Read a Silver Parquet dataset.
2. Load its rows into the corresponding `stg.*` table.
3. Validate key values, target string lengths, and compatibility with target data types.
4. Merge valid rows into the corresponding `dbo.*` table.
5. Record the table-level outcome in `dbo.etl_load_audit`.

Staging tables use nullable `NVARCHAR(4000)` columns. This provides a consistent landing structure before values are converted to their final SQL Server types.

The loader processes dimensions before the fact table and bridge tables to respect foreign-key dependencies. Its merge logic inserts new records and updates changed records. Change detection uses null-safe comparisons, and the loader records inserted and updated row counts.

Each table is processed in its own transaction. The complete multi-table load is therefore not one all-or-nothing transaction. A failed table is rolled back independently and its failure is recorded when possible.

The load is designed for repeatable upserts. It does not automatically delete Gold records simply because they are absent from a later Silver output.

### 8.4 Analytical views

The warehouse defines four views for common reporting requirements:

| View | Intended analysis |
|---|---|
| `dbo.vw_financial_by_year` | Movie counts, revenue, budget, profit, and average ROI by release year. |
| `dbo.vw_genre_performance` | Movie counts and financial performance by genre. |
| `dbo.vw_distributor_summary` | Movie counts and financial performance by distributor. |
| `dbo.vw_oscar_impact` | Financial measures grouped by Oscar-win status. |

These views provide ready-to-query summaries while keeping the underlying dimensional tables available for more detailed analysis.

## 9. Orchestration and Infrastructure

### Apache Airflow

Airflow manages task dependencies, execution order, retries, and task-level timeouts. The DAG is configured with:

- DAG ID: `reelscope_end_to_end_etl`
- Schedule: Every three days (`timedelta(days=3)`)
- `catchup=False`
- `max_active_runs=1`
- Two default retries with a three-minute retry delay
- UTC start date configured in the DAG

The preflight task checks the required TMDb and OMDb credentials and confirms that SQL Server is reachable before extraction begins. The final task runs the Gold warehouse verification after loading.

### Docker Compose services

The Compose configuration defines the runtime services below:

| Service | Purpose |
|---|---|
| `airflow-webserver` | Airflow user interface. |
| `airflow-scheduler` | Schedules DAG runs and executes tasks through LocalExecutor. |
| `airflow-init` | Initializes Airflow metadata and creates the configured administrator when needed. |
| `postgres-airflow` | Stores Airflow metadata. |
| `spark-master` | Coordinates Spark application execution. |
| `spark-worker` | Provides Spark worker resources. |

The Spark transformation is submitted to the Spark master container by the Airflow task. The SQL Server database is external to the Compose stack and is reached using the configured host, port, and authentication settings.

## 10. Reliability and Engineering Considerations

Several implementation choices are intended to make long-running extraction and loading work easier to recover and operate.

### Incremental extraction

Completed source IDs are stored in a shared extraction checkpoint. On a later run, already completed work can be skipped instead of requesting the same records again unnecessarily.

### Retry handling and rate control

The TMDb extractor applies a shared request-start limiter and retries transient failures. OMDb key usage is tracked by UTC day. Box Office Mojo requests are sequential and paced, with temporary access failures distinguished from confirmed missing pages.

### Safe file persistence

JSON state and extraction outputs are written to unique temporary files and then committed using atomic replacement. Shared state updates are protected with file locks. This reduces the risk of partially written files or concurrent updates overwriting each other's progress.

### Deterministic transformation

Spark deduplication uses explicit ordering so that repeated source records are resolved consistently. Explicit schemas keep the Silver output structure stable, including when a dataset contains no rows.

### Warehouse validation and audit

The Gold loader validates data before merging it into typed tables. Per-table audit records capture staged, inserted, and updated row counts along with the load status. The final audit task checks the latest load and verifies key warehouse integrity conditions.

### Credential handling

API keys and database credentials are supplied through environment configuration. Keep real values in the local `.env` file, do not commit that file, and use `.env.example` only as a template. Do not include credentials in screenshots, logs, or project documentation.

## 11. Technology Stack

| Technology | Role in ReelScope |
|---|---|
| **Python** | Extraction scripts, pipeline utilities, transformation support, and SQL Server loading. |
| **TMDb API** | Movie discovery and movie metadata. |
| **OMDb API** | Ratings, awards, and additional IMDb-oriented metadata. |
| **Box Office Mojo** | Box-office and release information. |
| **Requests / BeautifulSoup / lxml** | HTTP requests and HTML parsing for source collection. |
| **Pandas** | Data handling support in the Python environment. |
| **Apache Spark 3.5.3** | Distributed data processing and Silver transformation. |
| **PyArrow / Parquet** | Explicitly typed columnar Silver outputs. |
| **Apache Airflow 2.10.4** | Workflow orchestration and task management. |
| **SQL Server Express** | Relational Gold data warehouse. |
| **SQLAlchemy / pyodbc** | SQL Server connectivity and database operations. |
| **Docker / Docker Compose** | Containerized execution environment. |
| **PostgreSQL 15** | Airflow metadata database. |

## 12. Repository Structure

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

`src/load/load_to_sqlserver.py` is the loader used by the active Airflow DAG. Other repository modules should not be assumed to be part of the active workflow unless they are referenced by that DAG.

## 13. Setup and Configuration

### Prerequisites

- Docker Desktop with Docker Compose.
- SQL Server Express configured to accept TCP/IP connections from the Docker environment.
- A SQL Server ODBC driver compatible with the host and container configuration.
- TMDb API credentials.
- OMDb API key or keys.
- Git and a terminal for working with the repository.

### Environment file

Create a local `.env` file from `.env.example`:

```bash
cp .env.example .env
```

On Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

Set the required credentials and review the SQL Server connection values. Do not commit `.env`.

Important configuration variables include:

| Variable | Purpose |
|---|---|
| `TMDB_API_KEY` | TMDb API authentication. |
| `OMDB_API_KEYS` | Comma-separated OMDb API keys. |
| `OMDB_API_KEY` | Legacy single-key fallback accepted by the extractor. |
| `TMDB_MAX_MOVIES` | TMDb discovery target; defaults to `2000`. |
| `REQUEST_TIMEOUT` | HTTP request timeout. |
| `SQLSERVER_HOST` | SQL Server host for local execution. |
| `SQLSERVER_PORT` | SQL Server TCP port. |
| `SQLSERVER_DATABASE` | Warehouse database name; normally `ReelScope_DW`. |
| `SQLSERVER_TRUSTED_CONNECTION` | Local trusted-authentication setting. |
| `SQLSERVER_DOCKER_HOST` | Host address used by Airflow containers to reach SQL Server. |
| `SQLSERVER_DOCKER_TRUSTED_CONNECTION` | Authentication mode for the container-to-SQL Server connection. |
| `SQLSERVER_USER` / `SQLSERVER_PASSWORD` | SQL authentication credentials when required. |
| `SQLSERVER_ODBC_DRIVER` | ODBC driver selection; `auto` enables configured driver detection. |
| `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | Airflow UI administrator credentials. |
| `AIRFLOW_DB_USER` / `AIRFLOW_DB_PASSWORD` | Airflow metadata database credentials. |
| `AIRFLOW_DB_NAME` | Airflow metadata database name. |
| `LOG_LEVEL` | Application logging level. |

For the Dockerized Airflow connection, configure the host address and port that the container can reach. The sample Compose configuration uses `host.docker.internal` as the default host address. Use SQL authentication in the container unless the environment has been explicitly configured for another supported mode.

### SQL Server preparation

The warehouse DDL is maintained in:

```text
sql/create_dwh_schema.sql
```

The loader uses this schema setup to create the database objects when required. It can also be executed from SQL Server Management Studio by a login with the permissions needed to create the database, schema, tables, and views.

## 14. Running the Pipeline

### Start the services

From the repository root, after configuring `.env` and SQL Server connectivity:

```bash
docker compose up -d --build
```

The main user interfaces are:

- Airflow: `http://localhost:8080`
- Spark Master UI: `http://localhost:8081`

### Run through Airflow

1. Open the Airflow UI.
2. Locate the `reelscope_end_to_end_etl` DAG.
3. Confirm that the environment and SQL Server connection are configured.
4. Trigger the DAG when a run is intended.
5. Follow the task states in the Graph or Grid view.
6. Review the final `data_quality_audit` task and its logs.

The DAG is configured with `catchup=False`; historical scheduled runs are not automatically backfilled.

### Optional standalone dry runs

The extractors support dry-run mode to count eligible candidates without making source requests or writing extraction results:

```bash
python src/extract/tmdb_extractor.py --dry-run --run-date 2026-12-07
python src/extract/omdb_extractor.py --dry-run --run-date 2026-12-07
python src/extract/bom_extractor.py --dry-run --run-date 2026-12-07
```

Use a date appropriate to the intended partition. A dry run is a planning check; it is not a substitute for a complete end-to-end pipeline execution.

### Standalone transformation and loading

The transformation can be run locally against available raw data:

```bash
python src/transform/clean_and_transform.py --local-only --run-date 2026-12-07
```

The SQL Server loader reads the canonical Parquet files in `data/processed/`:

```bash
python src/load/load_to_sqlserver.py
```

The loader does not take a `--run-date` argument. Ensure that the canonical Silver files correspond to the data you intend to load.

## 15. Outputs and Deliverables

A successful pipeline run produces or updates the following artifacts:

| Output | Location |
|---|---|
| Raw TMDb, OMDb, and Box Office Mojo data | `data/raw/<run-date>/` |
| Extraction progress | `data/checkpoints/extraction_state.json` |
| OMDb daily usage state | `data/checkpoints/omdb_daily_usage.json` |
| Silver Parquet datasets | `data/processed/*.parquet` |
| Dated Silver snapshot | `data/processed/<run-date>/` |
| Silver quality report | `data/processed/silver_quality_report.json` |
| SQL Server warehouse | `ReelScope_DW` |
| Table-level load audit | `dbo.etl_load_audit` |
| Analytical SQL views | `dbo.vw_financial_by_year`, `dbo.vw_genre_performance`, `dbo.vw_distributor_summary`, `dbo.vw_oscar_impact` |

Together, these outputs provide traceable raw inputs, reusable transformed datasets, and a relational warehouse for downstream querying and reporting.

## 16. Current Scope and Notes

- ReelScope currently focuses on movie metadata, ratings, awards, and box-office information from the three configured sources.
- Source availability and completeness can vary. Missing enrichment from one provider does not necessarily mean that a movie is excluded from the Silver movie population.
- Financial values and ratings reflect the values available from their respective sources and should be interpreted with their source coverage and reporting conventions in mind.
- The active Airflow workflow loads the SQL Server Gold warehouse through `load_to_sqlserver.py`.
- The project includes a separate `load_to_gold.py` module, but it is not called by the active DAG described in this document.
- The SQL Server warehouse is outside the Docker Compose stack; its network and authentication settings must be configured separately.
- The project is an analytical data platform. It organizes and prepares data for analysis; it does not claim that the observed relationships between ratings, awards, and revenue establish causal effects.

---

**ReelScope**  
*Connecting the story behind a movie with the numbers behind its performance.*
