# ReelScope — End-to-End Movie Box Office & Metadata Data Pipeline

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.10.4-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Azure Data Lake Gen2](https://img.shields.io/badge/Azure-Data_Lake_Gen2-0078D4?logo=microsoftazure&logoColor=white)](https://learn.microsoft.com/azure/storage/blobs/data-lake-storage-introduction)
[![Azure Databricks](https://img.shields.io/badge/Azure-Databricks-FF3621?logo=databricks&logoColor=white)](https://azure.microsoft.com/products/databricks)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-Table_Format-00ADD8)](https://delta.io/)
[![Power BI](https://img.shields.io/badge/Power_BI-Analytics-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)

ReelScope is a movie data pipeline that collects metadata, ratings, and box-office data from TMDb, OMDb, and Box Office Mojo (BOM), stages and transforms it with Apache Spark, and incrementally loads a Delta Lake dimensional model. Airflow runs the extraction and Spark stages in Docker and invokes the Gold load as a Databricks job. The repository also contains an optional SQL Server loader and a SQL Server schema script.

## Architecture Overview

```mermaid
flowchart LR
    TMDb[TMDb API] --> AF
    OMDb[OMDb API] --> AF
    BOM[Box Office Mojo scraping] --> AF
    subgraph Docker[Docker Compose]
      AF[Apache Airflow DAG]
      Spark[Apache Spark 3.5.3]
      AF -->|docker exec / spark-submit| Spark
    end
    AF -->|partitioned raw files| Bronze[(ADLS Gen2 Bronze<br/>or local data/raw)]
    Bronze --> Spark
    Spark -->|Parquet tables| Silver[(ADLS Gen2 Silver<br/>or local data/processed)]
    Silver -->|Databricks job: Delta MERGE| Gold[(Delta tables<br/>reelscope_gold)]
    Gold --> BI[Power BI<br/>Analytics & Reporting]
```

The Medallion layout separates data by refinement. **Bronze** stores source-shaped JSON partitions; **Silver** parses, cleans, joins, validates, and projects those records into typed Parquet tables; **Gold** incrementally merges the nine dimensional tables into Delta tables in the `reelscope_gold` schema. Bronze and Silver have local storage paths for development and Azure Data Lake Storage Gen2 paths for the configured pipeline. Gold is created by `src/load/load_to_gold.py` in a Spark environment with Delta support (the DAG invokes Databricks).

## Key Engineering Features

- **Incremental extraction with durable checkpoints:** `src/utils/extraction_state.py` stores source IDs in `data/checkpoints/extraction_state.json`, writes state atomically, and partitions raw outputs by run date. Existing source IDs and durable outputs are used to resume work. OMDb request quota reservations are tracked separately in `omdb_daily_usage.json`.
- **Resilient source requests:** extractors use request timeouts, retry handling for transient/HTTP failures, TMDb pacing, and OMDb key rotation and quota controls. The Airflow DAG retries tasks twice with a three-minute delay; its default task execution timeout is one hour, with longer extraction-specific timeouts.
- **Silver quality and schema contract:** `clean_and_transform.py` normalizes IDs and numeric/date fields, resolves duplicate movie records, combines source records on `imdb_id`, enforces explicit Spark types, and checks duplicate/null movie keys and bridge-to-fact integrity before writing. `data/processed/silver_quality_report.json` records row counts, join match rates, and assertion status for the checked-in run.
- **Delta Lake upserts:** `load_to_gold.py` validates table keys and source quality, aligns only supported type changes, adds `dw_created_at` / `dw_updated_at` audit columns, and uses Delta `MERGE` for inserts and changed rows. Each table is its own transaction; the complete nine-table load is not atomic, and source deletes are not propagated.
- **Star/Galaxy modeling:** the movie fact is joined to date and distributor dimensions; genre, company, and cast/crew many-to-many relationships use bridge tables.
- **Local and Azure storage paths:** extraction can retain local raw partitions and upload Bronze blobs; Spark reads Bronze and writes Silver Parquet in ADLS Gen2 when configured. Azure access uses the connection string for blob helper operations and the account key for Spark ABFS access.

## Data Warehouse Schema (`reelscope_gold`)

The Gold loader creates these tables in `GOLD_SCHEMA_NAME` (default `reelscope_gold`). The model uses source identifiers as merge keys; `imdb_id` identifies movie facts and movie-side bridge records, while `tmdb_id` is retained as the TMDb source ID in `fact_movies`.

| Table | Grain / merge key | Purpose |
| --- | --- | --- |
| `fact_movies` | One row per movie; `imdb_id` | Movie attributes and measures: budget, domestic/international/worldwide revenue, profit, ROI, runtime, TMDb/IMDb ratings and votes, Metascore, Rotten Tomatoes score, and award fields. Includes `tmdb_id`, date and distributor keys. |
| `dim_date` | One row per release date; `date_key` | Calendar attributes (`full_date`, year, quarter, month, month name, decade). |
| `dim_distributor` | One row per distributor; `distributor_key` | Distributor label referenced by the movie fact. |
| `dim_genre` | One row per TMDb genre; `genre_id` | Genre identifier and name. |
| `dim_person` | One row per TMDb person; `person_id` | Person name and descriptive attributes. |
| `dim_production_company` | One row per TMDb production company; `company_id` | Company name and origin country. |
| `bridge_movie_cast_crew` | Movie-person-role association; (`imdb_id`, `person_id`, `role`) | Cast and director associations, with character and billing order when available. The Silver build includes the top five billed actors and directors. |
| `bridge_movie_company` | Movie-company association; (`imdb_id`, `company_id`) | Connects movies with production companies. |
| `bridge_movie_genre` | Movie-genre association; (`imdb_id`, `genre_id`) | Connects movies with genres. |

The IDs shown are the Gold loader's Delta merge keys (natural/source keys), not declared SQL primary-key constraints. Gold tables are Delta tables; `sql/create_dwh_schema.sql` instead defines the separate SQL Server warehouse and should not be mistaken for the Databricks DDL.

```mermaid
erDiagram
    dim_date ||--o{ fact_movies : release_date
    dim_distributor ||--o{ fact_movies : distributor
    fact_movies ||--o{ bridge_movie_genre : has
    dim_genre ||--o{ bridge_movie_genre : classifies
    fact_movies ||--o{ bridge_movie_company : produced_by
    dim_production_company ||--o{ bridge_movie_company : includes
    fact_movies ||--o{ bridge_movie_cast_crew : features
    dim_person ||--o{ bridge_movie_cast_crew : participates

    fact_movies {
        string imdb_id PK
        long tmdb_id
        long release_date_key FK
        long distributor_key FK
        long budget
        long worldwide_revenue
        long profit
        double roi_percentage
        double tmdb_rating
        double imdb_rating
    }
    dim_date {
        long date_key PK
        date full_date
    }
    dim_distributor {
        long distributor_key PK
        string distributor_name
    }
    dim_genre {
        long genre_id PK
        string genre_name
    }
    dim_person {
        long person_id PK
        string person_name
    }
    dim_production_company {
        long company_id PK
        string company_name
    }
    bridge_movie_genre {
        string imdb_id FK
        long genre_id FK
    }
    bridge_movie_company {
        string imdb_id FK
        long company_id FK
    }
    bridge_movie_cast_crew {
        string imdb_id FK
        long person_id FK
        string role
    }
```

## Project Structure

```text
ReelScope/
├── dags/
│   └── reelscope_etl_dag.py       # Airflow orchestration: preflight, extraction, Spark, Databricks Gold job
├── src/
│   ├── extract/                   # TMDb, OMDb, and BOM extraction modules
│   ├── transform/                 # Spark Silver cleaning, joins, validation, and Parquet output
│   ├── load/                      # Delta Gold CDC loader and optional SQL Server loader
│   └── utils/                     # Configuration, extraction state, and Azure Blob helpers
├── sql/
│   └── create_dwh_schema.sql      # SQL Server dimensional warehouse DDL
├── data/
│   ├── raw/                       # Local date-partitioned raw extraction cache
│   ├── processed/                 # Local Spark outputs and Silver quality report
│   └── checkpoints/               # Local extraction ID and OMDb quota state (gitignored)
├── powerbi/                       # Power BI data model and interactive reporting workspace
├── assets/                        # Architecture visuals, DAG execution screenshots, and dashboard previews
├── plugins/                       # Airflow plugin directory; currently no project plugin files
├── Dockerfile.airflow             # Airflow image with project dependencies and Docker CLI
├── Dockerfile.spark               # Spark 3.5.3 image with ABFS dependencies
├── docker-compose.yaml            # Airflow, PostgreSQL metadata DB, and Spark services
├── requirements.txt               # Python project dependencies
└── .env.example                   # Environment variable template
```

## Getting Started & Local Setup

### Prerequisites

- Docker Desktop with Docker Compose and permission for the Airflow container to access the Docker socket (the DAG runs Spark with `docker exec`).
- Python 3.11 for running project modules locally; the Airflow image is based on Python 3.11.
- TMDb and OMDb API keys.
- Azure Storage / ADLS Gen2 account and credentials for the Azure-backed stages.
- An Azure Databricks workspace, a configured Databricks job for `src/load/load_to_gold.py`, and an Airflow connection named `databricks_default` to trigger the final DAG stage.
- Power BI Desktop for exploring the data model and interactive reports.

### Setup

1. Clone the repository and enter its directory:

   ```bash
   git clone <repository-url>
   cd ReelScope
   ```

2. Create the Compose environment file and set credentials:

   ```bash
   cp .env.example .env
   ```

   Set these variables from `.env.example`:

   | Variable | Required for | Notes |
   | --- | --- | --- |
   | `TMDB_API_KEY` | TMDb extraction | Replace the example placeholder. |
   | `OMDB_API_KEYS` | OMDb extraction | Comma-separated keys; the extractor rotates keys. |
   | `AZURE_STORAGE_CONNECTION_STRING` | DAG preflight and Azure Blob uploads/downloads | The DAG preflight requires it, even though the helper supports local-only operation outside Airflow. |
   | `AZURE_STORAGE_ACCOUNT_NAME` | Spark ABFS access and Silver/Gold paths | Set this to your Azure Storage account name. |
   | `AZURE_STORAGE_ACCOUNT_KEY` | Spark ABFS access | Required by the Spark transform for ADLS access. |
   | `AZURE_CONTAINER_BRONZE` | Bronze storage | Defaults to `bronze`. |
   | `AZURE_CONTAINER_SILVER` | Silver storage and Gold input | Defaults to `silver`. |
   | `AZURE_CONTAINER_GOLD` | Gold storage location | Defaults to `gold`. |
   | `DATABRICKS_GOLD_JOB_ID` | DAG preflight / Gold task | Positive numeric Databricks job ID. **Not present in `.env.example`; add it to `.env`.** |

   Optional variables in the template are `DB_SERVER`, `DB_NAME`, `DB_DRIVER`, `DB_USER`, `DB_PASSWORD`, `DB_TRUSTED_CONNECTION` (for the separate SQL Server loader), `LOG_LEVEL`, `TMDB_MAX_MOVIES`, and `REQUEST_TIMEOUT`. `TMDB_MIN_REQUEST_INTERVAL_SECONDS` is also read by the TMDb extractor and defaults to `0.25`, but is not listed in `.env.example`. Airflow's metadata database defaults to `airflow` / `airflow` / `airflow` through Compose substitutions; the Airflow init service creates an `admin` user with password `admin`. Change these defaults before exposing the stack beyond local development.

   Configure the Airflow connection `databricks_default` in Airflow with credentials and endpoint for your workspace. It is not supplied by Compose or `.env.example`. The DAG also passes the job ID from `DATABRICKS_GOLD_JOB_ID`.

3. Build and start the services:

   ```bash
   docker compose up -d --build
   docker compose ps
   ```

   Compose uses `docker-compose.yaml`. Airflow is available at `http://localhost:8080` and the Spark master UI at `http://localhost:8081`. Sign in to Airflow with the local init credentials above, then configure `databricks_default`.

4. Trigger the DAG from the Airflow UI by enabling and selecting `reelscope_end_to_end_etl`, then choosing **Trigger DAG**. Its task order is preflight → TMDb → OMDb → BOM → Spark Silver → Databricks Gold CDC. The schedule in the DAG is `0 8 */3 * *` (every third day at 08:00 in Airflow's configured timezone); catchup is disabled and only one active run is allowed.

   The DAG run uses logical date `{{ ds }}` for extractor partitions. Individual extractor scripts also support `--run-date YYYY-MM-DD` and `--dry-run`; for example:

   ```bash
   python src/extract/tmdb_extractor.py --run-date 2026-12-03 --dry-run
   ```

   The DAG's final task invokes an existing Databricks job rather than executing `load_to_gold.py` inside the local Spark Compose service. Configure that Databricks job to run the loader in a Delta-enabled environment with access to the Silver and Gold containers.

5. Stop the local stack when finished:

   ```bash
   docker compose down
   ```

   Compose persists Airflow metadata and the Spark Ivy cache in named volumes. Add `-v` only when you intend to remove those persistent volumes.

## Data Quality & Verification

The checked-in `data/processed/silver_quality_report.json` was generated on **2026-12-03 UTC**. It records 4,625 rows in each source set and in `fact_movies`, 100% pairwise join match rates, and `integrity_assertions: passed`. This report describes that run artifact; it is not a guarantee that every future extraction will return the same counts.

The following Databricks/Spark SQL checks can be run against the Gold schema after a successful load. They reproduce the reported fact count and check for duplicate/null movie identifiers and orphan rows in all three bridges:

```sql
SELECT COUNT(*) AS fact_rows,
       COUNT(DISTINCT imdb_id) AS unique_movies,
       SUM(CASE WHEN imdb_id IS NULL THEN 1 ELSE 0 END) AS null_imdb_ids
FROM reelscope_gold.fact_movies;
-- Expected for the checked-in report: fact_rows = unique_movies = 4625, null_imdb_ids = 0

SELECT imdb_id, COUNT(*) AS row_count
FROM reelscope_gold.fact_movies
GROUP BY imdb_id
HAVING imdb_id IS NULL OR COUNT(*) > 1;
-- Expected: no rows

SELECT 'bridge_movie_genre' AS bridge, COUNT(*) AS orphan_rows
FROM reelscope_gold.bridge_movie_genre b
LEFT ANTI JOIN reelscope_gold.fact_movies f ON b.imdb_id = f.imdb_id
UNION ALL
SELECT 'bridge_movie_company', COUNT(*)
FROM reelscope_gold.bridge_movie_company b
LEFT ANTI JOIN reelscope_gold.fact_movies f ON b.imdb_id = f.imdb_id
UNION ALL
SELECT 'bridge_movie_cast_crew', COUNT(*)
FROM reelscope_gold.bridge_movie_cast_crew b
LEFT ANTI JOIN reelscope_gold.fact_movies f ON b.imdb_id = f.imdb_id;
-- Expected: orphan_rows = 0 for every bridge
```

The transformation additionally validates bridge dimension references and duplicate bridge keys before writing Silver. The Gold loader validates its configured merge keys before each table merge. `sql/create_dwh_schema.sql` is for SQL Server; run these checks in a SQL dialect/environment compatible with the actual target rather than assuming that SQL Server DDL creates the Databricks Gold tables.

## Dashboard & Analytics Preview

![Airflow DAG run](assets/airflow_dag.png)

![Databricks Gold verification](assets/databricks_gold_verification.png)

![Power BI overview](assets/powerbi_overview.png)

The Gold fact projection supports analysis of **Revenue** (domestic, international, worldwide, and opening weekend), **Budget**, **Net Profit** (`profit`), **ROI** (`roi_percentage`), and **IMDb vs. TMDb ratings** (`imdb_rating` and `tmdb_rating`). These measures can be explored across release dates, distributors, genres, production companies, and cast and crew through the dimensional model.

## Author

**Youssef Alaa** — Data Engineer | Data Science Student at Helwan National University, DEPI Round 5 Data Engineering Track

- [GitHub](https://github.com/YoussefAlaa83)
- [Portfolio](https://youssef-alaa-data-engine-8rumuv8.gamma.site)
