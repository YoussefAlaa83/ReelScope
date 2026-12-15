
from pathlib import Path
import json

import pandas as pd
import streamlit as st


# ---------------------------------------------------------------------
# Project paths
# ---------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"


# ---------------------------------------------------------------------
# Dataset configuration
# ---------------------------------------------------------------------

DATASET_FILES = {
    "fact_movies": "fact_movies.parquet",
    "dim_date": "dim_date.parquet",
    "dim_distributor": "dim_distributor.parquet",
    "dim_genre": "dim_genre.parquet",
    "dim_person": "dim_person.parquet",
    "dim_production_company": "dim_production_company.parquet",
    "bridge_movie_genre": "bridge_movie_genre.parquet",
    "bridge_movie_company": "bridge_movie_company.parquet",
    "bridge_movie_cast_crew": "bridge_movie_cast_crew.parquet",
}

QUALITY_REPORT_FILE = "silver_quality_report.json"


# ---------------------------------------------------------------------
# Required schema
# ---------------------------------------------------------------------

REQUIRED_COLUMNS = {
    "fact_movies": {
        "imdb_id",
        "title",
        "release_date_key",
        "distributor_key",
        "budget",
        "worldwide_revenue",
        "profit",
        "roi_percentage",
        "oscar_wins",
        "has_oscar_win",
    },
    "dim_date": {
        "date_key",
        "full_date",
        "year",
        "month",
        "decade",
    },
    "dim_distributor": {
        "distributor_key",
        "distributor_name",
    },
    "dim_genre": {
        "genre_id",
        "genre_name",
    },
    "dim_person": {
        "person_id",
        "person_name",
        "known_for_department",
    },
    "dim_production_company": {
        "company_id",
        "company_name",
        "origin_country",
    },
    "bridge_movie_genre": {
        "imdb_id",
        "genre_id",
    },
    "bridge_movie_company": {
        "imdb_id",
        "company_id",
    },
    "bridge_movie_cast_crew": {
        "imdb_id",
        "person_id",
        "role",
        "character_name",
        "billing_order",
    },
}


# ---------------------------------------------------------------------
# Load individual datasets
# ---------------------------------------------------------------------

@st.cache_data(show_spinner=False)
def load_parquet(filename: str) -> pd.DataFrame:
    """
    Load a Parquet dataset from the project's data directory.
    """
    file_path = DATA_DIR / filename

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Required dataset was not found: {file_path}"
        )

    return pd.read_parquet(file_path)


@st.cache_data(show_spinner=False)
def load_quality_report() -> dict:
    """
    Load the Silver data quality report.
    """
    file_path = DATA_DIR / QUALITY_REPORT_FILE

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Quality report was not found: {file_path}"
        )

    with file_path.open("r", encoding="utf-8") as file:
        return json.load(file)


# ---------------------------------------------------------------------
# Validate dataset schemas
# ---------------------------------------------------------------------

def validate_dataset_schema(
    dataset_name: str,
    dataframe: pd.DataFrame,
) -> None:
    """
    Validate the required columns of a dataset.
    """
    required_columns = REQUIRED_COLUMNS[dataset_name]

    missing_columns = required_columns - set(dataframe.columns)

    if missing_columns:
        missing = ", ".join(sorted(missing_columns))

        raise ValueError(
            f"Invalid schema in {dataset_name}. "
            f"Missing columns: {missing}"
        )


# ---------------------------------------------------------------------
# Load and validate all datasets
# ---------------------------------------------------------------------

@st.cache_data(show_spinner="Loading ReelScope datasets...")
def load_all_data() -> dict:
    """
    Load all Silver datasets and validate their required schemas.
    """
    datasets = {}

    for dataset_name, filename in DATASET_FILES.items():
        dataframe = load_parquet(filename)

        validate_dataset_schema(
            dataset_name,
            dataframe,
        )

        datasets[dataset_name] = dataframe

    datasets["quality_report"] = load_quality_report()

    return datasets
