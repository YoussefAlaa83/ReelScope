
from pathlib import Path

import math

import streamlit as st
import pandas as pd
import plotly.express as px

from utils.data_loader import load_all_data


def format_kpi_value(value, *, suffix="", exact_suffix=None, decimals=0):
    """Return a compact KPI display and a tooltip with its exact value."""
    if value is None or pd.isna(value):
        return "N/A", "Value unavailable; it is not treated as zero."

    exact_number = format(value, ",")
    full_suffix = suffix if exact_suffix is None else exact_suffix
    exact_text = f"Exact value: {exact_number}{full_suffix}"
    numeric_value = float(value)
    if not math.isfinite(numeric_value):
        return f"{exact_number}{suffix}", exact_text

    scales = ((1_000_000_000_000, "T"), (1_000_000_000, "B"), (1_000_000, "M"), (1_000, "K"))
    scale = ""
    divisor = 1.0
    for index, (threshold, label) in enumerate(scales):
        if abs(numeric_value) >= threshold:
            divisor, scale = float(threshold), label
            scaled_magnitude = abs(numeric_value) / divisor
            if scaled_magnitude >= 999.95 and index > 0:
                next_threshold, scale = scales[index - 1]
                divisor = float(next_threshold)
            break
    if scale:
        display = f"{numeric_value / divisor:,.1f}{scale}{suffix}"
    else:
        display = f"{value:,.{decimals}f}{suffix}"
    return display, exact_text


def paginate_table_rows(frame, key_prefix, default_size=25):
    """Return a presentation-only page slice while keeping every row accessible."""
    total_rows = len(frame)
    if total_rows == 0:
        st.caption("No rows to display.")
        return frame.iloc[0:0]

    page_size = st.selectbox(
        "Rows per page", [10, 25, 50, 100],
        index=[10, 25, 50, 100].index(default_size),
        key=f"{key_prefix}_page_size",
    )
    page_count = max(1, math.ceil(total_rows / page_size))
    page_key = f"{key_prefix}_page_number"
    if st.session_state.get(page_key, 1) > page_count:
        st.session_state[page_key] = page_count
    page_number = st.number_input(
        "Page", min_value=1, max_value=page_count, value=1, step=1,
        key=page_key,
    )
    start = (int(page_number) - 1) * page_size
    end = min(start + page_size, total_rows)
    st.caption(f"Showing rows {start + 1:,}–{end:,} of {total_rows:,}.")
    return frame.iloc[start:end]


# =========================================
# 1. Application Configuration
# =========================================

st.set_page_config(
    page_title="ReelScope | Movie Analytics",
    page_icon="🎬",
    layout="wide",
    initial_sidebar_state="expanded",
)

# =========================================
# 2. Load Global Styles
# =========================================

BASE_DIR = Path(__file__).resolve().parent
CSS_FILE = BASE_DIR / "assets" / "style.css"


def load_css():
    """Load the application's custom CSS."""
    if CSS_FILE.exists():
        with open(CSS_FILE, encoding="utf-8") as file:
            st.markdown(
                f"<style>{file.read()}</style>",
                unsafe_allow_html=True,
            )


load_css()


# =========================================
# 3. Load Project Data
# =========================================

try:
    data = load_all_data()

except Exception as error:
    st.error("Unable to load ReelScope datasets.")
    st.exception(error)
    st.stop()


# =========================================
# 4. Sidebar Branding & Navigation
# =========================================

with st.sidebar:

    st.markdown(
        """
        <div class="brand-title">
            🎬 Reel<span class="brand-accent">Scope</span>
        </div>
        <div class="brand-subtitle">
            MOVIE INDUSTRY ANALYTICS
        </div>
        """,
        unsafe_allow_html=True,
    )

    st.divider()

    st.markdown("### Navigation")

    selected_page = st.radio(
        "Select a page",
        [
            "Executive Overview",
            "Financial Performance",
            "Genre Intelligence",
            "Distributor Intelligence",
            "Ratings & Awards",
            "Data Quality",
            "Movie Explorer",
        ],
        label_visibility="collapsed",
    )

    st.divider()

    st.caption("DATA ENGINEERING PROJECT")
    st.caption("DEPI | 2026")


# =========================================
# 5. Page Header
# =========================================


PAGE_DESCRIPTIONS = {
    "Executive Overview": (
        "A high-level view of the global movie industry, "
        "covering releases, genres, and overall performance."
    ),
    "Financial Performance": (
        "Explore box office revenue, budgets, profitability, "
        "and financial trends across the movie industry."
    ),
    "Genre Intelligence": (
        "Discover how movie genres perform through revenue, "
        "profitability, popularity, and release trends."
    ),
    "Distributor Intelligence": (
        "Analyze distributor portfolios, market presence, "
        "and box office performance."
    ),
    "Ratings & Awards": (
        "Explore audience ratings, award-winning movies, "
        "and the relationship between ratings and recognition."
    ),
    "Data Quality": (
        "Monitor source coverage, data integration, "
        "table statistics, and pipeline integrity."
    ),
    "Movie Explorer": (
        "Search and explore the movie catalog with detailed "
        "financial, production, ratings, and cast information."
    ),
}

st.markdown(
    '<div class="section-caption">REELSCOPE ANALYTICS PLATFORM</div>',
    unsafe_allow_html=True,
)

st.title(selected_page)

st.markdown(
    PAGE_DESCRIPTIONS.get(selected_page, ""),
    help="ReelScope Movie Industry Analytics",
)

st.divider()




# =========================================
# 6. Executive Overview
# =========================================

if selected_page == "Executive Overview":

    fact = data["fact_movies"]
    dim_genre = data["dim_genre"]
    dim_date = data["dim_date"]
    bridge_genre = data["bridge_movie_genre"]

    # Work from one record per non-empty IMDb identifier. These local copies
    # keep the cached loader results unchanged while protecting KPIs from
    # duplicate movie rows.
    movies = fact.loc[
        fact["imdb_id"].notna()
        & fact["imdb_id"].astype(str).str.strip().ne("")
    ].drop_duplicates(subset=["imdb_id"]).copy()
    total_movies = len(movies)

    numeric_columns = [
        "imdb_rating",
        "tmdb_rating",
        "imdb_votes",
        "budget",
        "worldwide_revenue",
        "domestic_revenue",
        "international_revenue",
        "profit",
        "roi_percentage",
        "metascore",
        "rotten_tomatoes_score",
    ]
    for column in numeric_columns:
        movies[column] = pd.to_numeric(movies[column], errors="coerce")
        movies[column] = movies[column].replace(
            [float("inf"), float("-inf")],
            float("nan"),
        )

    date_lookup = dim_date[["date_key", "year"]].copy()
    date_lookup["date_key"] = pd.to_numeric(
        date_lookup["date_key"],
        errors="coerce",
    )
    date_lookup["year"] = pd.to_numeric(
        date_lookup["year"],
        errors="coerce",
    )
    date_lookup = date_lookup.drop_duplicates(subset=["date_key"])

    movie_dates = movies[
        ["imdb_id", "release_date_key"]
    ].merge(
        date_lookup,
        left_on="release_date_key",
        right_on="date_key",
        how="left",
        validate="many_to_one",
    )
    movie_dates["year"] = pd.to_numeric(
        movie_dates["year"],
        errors="coerce",
    )
    movie_dates = movie_dates.loc[
        movie_dates["release_date_key"].notna()
        & movie_dates["release_date_key"].ne(-1)
        & movie_dates["year"].notna()
        & movie_dates["year"].gt(0)
    ]

    valid_imdb = movies["imdb_rating"].between(0, 10)
    valid_tmdb = movies["tmdb_rating"].between(0, 10)
    valid_worldwide = movies["worldwide_revenue"].gt(0)
    valid_budget = movies["budget"].gt(0)

    imdb_values = movies.loc[valid_imdb, "imdb_rating"]
    tmdb_values = movies.loc[valid_tmdb, "tmdb_rating"]
    worldwide_count = int(valid_worldwide.sum())
    budget_count = int(valid_budget.sum())

    st.header("Executive Snapshot")
    st.caption(
        "A concise view of the movie records and analytical coverage "
        "currently available in ReelScope."
    )

    kpi_rows = [st.columns(3), st.columns(2)]
    with kpi_rows[0][0]:
        st.metric("Total Movies", f"{total_movies:,}")
        st.caption("Unique IMDb identifiers")
    with kpi_rows[0][1]:
        st.metric("Average IMDb Rating", f"{imdb_values.mean():.2f} / 10" if not imdb_values.empty else "N/A")
        st.caption(f"{len(imdb_values):,} valid ratings")
    with kpi_rows[0][2]:
        st.metric("Average TMDb Rating", f"{tmdb_values.mean():.2f} / 10" if not tmdb_values.empty else "N/A")
        st.caption(f"{len(tmdb_values):,} valid ratings")
    with kpi_rows[1][0]:
        st.metric("Movies with Revenue", f"{worldwide_count:,}", f"{worldwide_count / total_movies:.1%} coverage" if total_movies else None)
        st.caption("Positive recorded worldwide revenue")
    with kpi_rows[1][1]:
        if not movie_dates.empty:
            first_year = int(movie_dates["year"].min())
            last_year = int(movie_dates["year"].max())
            year_range = f"{first_year:,}?{last_year:,}"
        else:
            year_range = "N/A"
        st.metric("Release Year Range", year_range)
        st.caption(f"{movie_dates['imdb_id'].nunique():,} dated movies")

    st.caption(
        f"Budget is available for {budget_count:,} movies "
        f"({budget_count / total_movies:.1%} of the dataset)."
        if total_movies else "No movie records are available."
    )
    st.divider()

    # -------------------------------------
    # A. Movie Releases Over Time
    # -------------------------------------

    st.header("Movie Releases Over Time")
    st.caption("Distinct movies by valid release year in this dataset.")

    yearly_releases = (
        movie_dates.groupby("year")["imdb_id"]
        .nunique()
        .reset_index(name="movie_count")
        .sort_values("year")
    )

    if not yearly_releases.empty:
        yearly_releases["year"] = yearly_releases["year"].astype(int)
        peak_year = yearly_releases.loc[
            yearly_releases["movie_count"].idxmax()
        ]

        fig_year = px.line(
            yearly_releases,
            x="year",
            y="movie_count",
            markers=True,
            labels={
                "year": "Release Year",
                "movie_count": "Movies in ReelScope",
            },
            template="plotly_dark",
            custom_data=["movie_count"],
        )
        fig_year.update_traces(
            line=dict(width=3),
            marker=dict(size=6),
            hovertemplate=(
                "Release year: %{x}<br>"
                "Movies in dataset: %{y:,}<extra></extra>"
            ),
        )
        fig_year.update_layout(
            height=380,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            margin=dict(l=20, r=20, t=20, b=20),
            xaxis_title="Release Year",
            yaxis_title="Distinct Movies",
        )
        st.plotly_chart(fig_year, width="stretch")
        st.caption(
            f"The largest represented release year is {int(peak_year['year']):,} "
            f"with {int(peak_year['movie_count']):,} movies. "
            "This describes ReelScope records only; recent years may be incomplete."
        )
    else:
        st.info("No valid release-year data is available.")

    st.divider()

    # -------------------------------------
    # B. Ratings Overview
    # -------------------------------------

    st.header("Ratings Overview")
    st.caption(
        "Rating sources use different scales and are summarized separately. "
        "Missing values are excluded, not treated as zero."
    )

    rating_metrics = [
        ("IMDb", "imdb_rating", 0, 10, "/ 10"),
        ("TMDb", "tmdb_rating", 0, 10, "/ 10"),
        ("Metascore", "metascore", 0, 100, "/ 100"),
        ("Rotten Tomatoes", "rotten_tomatoes_score", 0, 100, "/ 100"),
    ]
    rating_columns = st.columns(4)
    for column, (label, field, lower, upper, suffix) in zip(
        rating_columns,
        rating_metrics,
    ):
        values = movies[field].loc[movies[field].between(lower, upper)]
        with column:
            metric_label = "Avg Rotten Tomatoes" if label == "Rotten Tomatoes" else f"Average {label}"
            st.metric(
                metric_label,
                f"{values.mean():.1f} {suffix}"
                if not values.empty else "N/A",
                help="Average Rotten Tomatoes score, scale 0-100." if label == "Rotten Tomatoes" else None,
            )
            st.caption(f"{len(values):,} valid observations")

    rating_distributions = pd.concat(
        [
            movies.loc[valid_imdb, ["imdb_rating"]]
            .rename(columns={"imdb_rating": "rating"})
            .assign(source="IMDb"),
            movies.loc[valid_tmdb, ["tmdb_rating"]]
            .rename(columns={"tmdb_rating": "rating"})
            .assign(source="TMDb"),
        ],
        ignore_index=True,
    )

    if not rating_distributions.empty:
        fig_ratings = px.histogram(
            rating_distributions,
            x="rating",
            color="source",
            nbins=20,
            barmode="overlay",
            opacity=0.72,
            labels={
                "rating": "Rating (0–10)",
                "count": "Movies",
                "source": "Rating Source",
            },
            template="plotly_dark",
        )
        fig_ratings.update_layout(
            height=360,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            margin=dict(l=20, r=20, t=20, b=20),
            xaxis_title="Rating (0–10)",
            yaxis_title="Movies",
        )
        st.plotly_chart(fig_ratings, width="stretch")
    else:
        st.info("No valid IMDb or TMDb ratings are available to chart.")

    st.divider()

    # -------------------------------------
    # C. Genre Overview
    # -------------------------------------

    st.header("Genre Overview")
    st.caption("Top genres by distinct associated movies.")

    known_genres = dim_genre.loc[
        dim_genre["genre_id"].ne(-1)
        & dim_genre["genre_name"].notna()
        & dim_genre["genre_name"].astype(str).str.strip().ne("")
        & dim_genre["genre_name"].astype(str).str.strip().str.casefold().ne("unknown"),
        ["genre_id", "genre_name"],
    ]
    genre_links = bridge_genre[
        ["imdb_id", "genre_id"]
    ].drop_duplicates(subset=["imdb_id", "genre_id"])
    genre_analysis = genre_links.merge(
        known_genres,
        on="genre_id",
        how="inner",
        validate="many_to_one",
    )
    genre_analysis = genre_analysis.loc[
        genre_analysis["imdb_id"].isin(movies["imdb_id"])
    ]
    genre_counts = (
        genre_analysis.groupby("genre_name")["imdb_id"]
        .nunique()
        .reset_index(name="movie_count")
        .sort_values("movie_count", ascending=False)
        .head(10)
        .sort_values("movie_count", ascending=True)
    )

    if not genre_counts.empty:
        fig_genre = px.bar(
            genre_counts,
            x="movie_count",
            y="genre_name",
            orientation="h",
            text="movie_count",
            labels={
                "movie_count": "Distinct Movies",
                "genre_name": "Genre",
            },
            template="plotly_dark",
        )
        fig_genre.update_traces(
            textposition="outside",
            hovertemplate="%{y}<br>Movies: %{x:,}<extra></extra>",
        )
        fig_genre.update_layout(
            height=420,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            margin=dict(l=20, r=50, t=20, b=20),
            xaxis_title="Distinct Movies",
            yaxis_title=None,
        )
        st.plotly_chart(fig_genre, width="stretch")
        most_common = genre_counts.iloc[-1]
        st.caption(
            f"{most_common['genre_name']} is the most represented genre "
            f"({int(most_common['movie_count']):,} movies). Genre counts overlap "
            "because a movie may belong to multiple genres."
        )
    else:
        st.info("No known movie-genre relationships are available.")

    st.divider()

    # -------------------------------------
    # D. Box Office Highlights
    # -------------------------------------

    st.header("Box Office Highlights")
    st.caption(
        "Top movies by positive recorded worldwide revenue. Values are shown "
        "in recorded units; the consolidated dataset does not encode a verified "
        "common currency."
    )

    revenue_movies = movies.loc[
        movies["worldwide_revenue"].gt(0)
    ].copy()
    revenue_movies = revenue_movies.merge(
        date_lookup,
        left_on="release_date_key",
        right_on="date_key",
        how="left",
        validate="many_to_one",
    )
    revenue_movies["movie_label"] = (
        revenue_movies["title"].fillna("Untitled").astype(str)
        + " ("
        + revenue_movies["imdb_id"].astype(str)
        + ")"
    )
    top_revenue = revenue_movies.nlargest(10, "worldwide_revenue").sort_values(
        "worldwide_revenue",
        ascending=True,
    )

    if not top_revenue.empty:
        fig_revenue = px.bar(
            top_revenue,
            x="worldwide_revenue",
            y="movie_label",
            orientation="h",
            custom_data=[
                "imdb_id",
                "year",
                "imdb_rating",
                "tmdb_rating",
            ],
            labels={
                "worldwide_revenue": "Recorded Worldwide Revenue (units not specified)",
                "movie_label": "Movie",
            },
            template="plotly_dark",
        )
        fig_revenue.update_traces(
            hovertemplate=(
                "%{y}<br>"
                "Revenue: %{x:,.0f} recorded units<br>"
                "Release year: %{customdata[1]}<br>"
                "IMDb rating: %{customdata[2]}<br>"
                "TMDb rating: %{customdata[3]}"
                "<extra></extra>"
            ),
        )
        fig_revenue.update_layout(
            height=430,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            margin=dict(l=20, r=40, t=20, b=20),
            xaxis_title="Recorded Worldwide Revenue (units not specified)",
            yaxis_title=None,
        )
        st.plotly_chart(fig_revenue, width="stretch")
    else:
        st.info("No positive worldwide revenue records are available.")

    st.divider()

    # -------------------------------------
    # E. Financial Snapshot
    # -------------------------------------

    st.header("Financial Snapshot")
    st.caption(
        "Counts use positive available values. Missing amounts are excluded, "
        "not treated as zero. Profit and ROI are simplified revenue-to-budget "
        "measures, not net studio profitability."
    )

    valid_profit = movies["profit"].notna()
    valid_roi = movies["roi_percentage"].notna()
    financial_metrics = [
        ("Movies with Budget", int(valid_budget.sum())),
        ("Movies with Revenue", int(valid_worldwide.sum())),
        ("Movies with Profit", int(valid_profit.sum())),
        ("Movies with ROI", int(valid_roi.sum())),
    ]
    financial_columns = st.columns(4)
    for column, (label, count) in zip(financial_columns, financial_metrics):
        with column:
            st.metric(label, f"{count:,}")
            st.caption(f"{count / total_movies:.1%} of movies" if total_movies else "No movies")

    financial_pair = movies.loc[
        valid_budget & valid_worldwide,
        ["imdb_id", "title", "budget", "worldwide_revenue", "profit", "roi_percentage"],
    ].copy()
    if not financial_pair.empty:
        fig_financial = px.scatter(
            financial_pair,
            x="budget",
            y="worldwide_revenue",
            hover_name="title",
            custom_data=["imdb_id", "profit", "roi_percentage"],
            log_x=True,
            log_y=True,
            opacity=0.55,
            labels={
                "budget": "Recorded Budget (units not specified)",
                "worldwide_revenue": "Recorded Worldwide Revenue (units not specified)",
            },
            template="plotly_dark",
        )
        fig_financial.update_traces(
            hovertemplate=(
                "%{hovertext}<br>"
                "IMDb ID: %{customdata[0]}<br>"
                "Budget: %{x:,.0f} recorded units<br>"
                "Worldwide revenue: %{y:,.0f} recorded units<br>"
                "Profit: %{customdata[1]:,.0f}<br>"
                "ROI: %{customdata[2]:,.2f}%"
                "<extra></extra>"
            ),
        )
        fig_financial.update_layout(
            height=440,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            margin=dict(l=20, r=20, t=20, b=20),
            xaxis_title="Recorded Budget (log scale; units not specified)",
            yaxis_title="Recorded Worldwide Revenue (log scale; units not specified)",
        )
        st.plotly_chart(fig_financial, width="stretch")
        st.caption(
            f"The scatter includes all {len(financial_pair):,} movies with positive "
            "budget and positive recorded worldwide revenue; logarithmic axes keep "
            "large values visible without dropping observations. Revenue may come "
            "from BOM or fall back to TMDb, so cross-source comparisons require caution."
        )
    else:
        st.info("No movies have both positive budget and positive worldwide revenue.")

    st.divider()

    # -------------------------------------
    # F. Data Coverage Snapshot
    # -------------------------------------

    st.header("Data Coverage Snapshot")
    st.caption(
        "Coverage is the count of valid observations divided by unique movies. "
        "Missing award summaries are not interpreted as zero wins."
    )

    award_summary = movies["awards_summary"].astype("string").str.strip()
    coverage_checks = [
        ("IMDb rating", valid_imdb),
        ("TMDb rating", valid_tmdb),
        ("IMDb votes", movies["imdb_votes"].ge(0)),
        ("Budget", valid_budget),
        ("Worldwide revenue", valid_worldwide),
        ("Domestic revenue", movies["domestic_revenue"].gt(0)),
        ("Metascore", movies["metascore"].between(0, 100)),
        ("Rotten Tomatoes", movies["rotten_tomatoes_score"].between(0, 100)),
        (
            "Awards summary",
            award_summary.notna()
            & award_summary.ne("")
            & award_summary.str.casefold().ne("n/a"),
        ),
    ]
    coverage = pd.DataFrame(
        [
            {
                "Field": label,
                "Movies": int(mask.sum()),
                "Coverage (%)": (int(mask.sum()) / total_movies * 100)
                if total_movies else 0,
            }
            for label, mask in coverage_checks
        ]
    ).sort_values("Coverage (%)", ascending=True)

    fig_coverage = px.bar(
        coverage,
        x="Coverage (%)",
        y="Field",
        orientation="h",
        text="Coverage (%)",
        custom_data=["Movies"],
        labels={"Coverage (%)": "Movie Coverage (%)", "Field": "Data Field"},
        template="plotly_dark",
    )
    fig_coverage.update_traces(
        texttemplate="%{text:.1f}%",
        textposition="outside",
        hovertemplate=(
            "%{y}<br>Coverage: %{x:.1f}%<br>"
            "Movies: %{customdata[0]:,}<extra></extra>"
        ),
    )
    fig_coverage.update_layout(
        height=400,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=20, r=55, t=20, b=20),
        xaxis_title="Movies with Valid Data (%)",
        yaxis_title=None,
        xaxis_range=[0, 105],
    )
    st.plotly_chart(fig_coverage, width="stretch")



# =========================================
# 7. Financial Performance
# =========================================


elif selected_page == "Financial Performance":
    fact = data["fact_movies"]
    dim_date = data["dim_date"]
    dim_genre = data["dim_genre"]
    bridge_genre = data["bridge_movie_genre"]
    dim_distributor = data["dim_distributor"]

    st.caption("Explore recorded budgets, revenue, profit, and ROI for movies represented in ReelScope.")

    # Use a local unique-movie frame; cached loader data remains unchanged.
    money_fields = ["budget", "domestic_revenue", "international_revenue", "worldwide_revenue", "profit", "roi_percentage"]
    movies = fact.loc[fact["imdb_id"].notna() & fact["imdb_id"].astype(str).str.strip().ne("")].drop_duplicates("imdb_id").copy()
    for field in money_fields:
        movies[field] = pd.to_numeric(movies[field], errors="coerce").replace([float("inf"), float("-inf")], float("nan"))
    date_lookup = dim_date[["date_key", "year"]].copy()
    date_lookup["date_key"] = pd.to_numeric(date_lookup["date_key"], errors="coerce")
    date_lookup["year"] = pd.to_numeric(date_lookup["year"], errors="coerce")
    date_lookup = date_lookup.drop_duplicates("date_key")
    movies = movies.merge(date_lookup, left_on="release_date_key", right_on="date_key", how="left", validate="many_to_one").rename(columns={"year": "release_year"})
    movies["release_year"] = movies["release_year"].where(movies["release_date_key"].ne(-1) & movies["release_year"].gt(0))
    total_movies = movies["imdb_id"].nunique()
    years = movies["release_year"].dropna()

    genres = dim_genre.loc[
        dim_genre["genre_id"].ne(-1) & dim_genre["genre_name"].notna()
        & dim_genre["genre_name"].astype(str).str.strip().ne("")
        & dim_genre["genre_name"].astype(str).str.strip().str.casefold().ne("unknown"),
        ["genre_id", "genre_name"],
    ].drop_duplicates("genre_id")
    genre_links = bridge_genre[["imdb_id", "genre_id"]].drop_duplicates(["imdb_id", "genre_id"])
    genre_links = genre_links.merge(genres, on="genre_id", how="inner", validate="many_to_one")
    distributors = dim_distributor[["distributor_key", "distributor_name"]].drop_duplicates("distributor_key")
    distributors["distributor_name"] = distributors["distributor_name"].astype("string").str.strip()
    known_distributors = distributors.loc[
        distributors["distributor_key"].ne(-1) & distributors["distributor_name"].notna()
        & distributors["distributor_name"].str.casefold().ne("unknown") & distributors["distributor_name"].ne("")
    ].sort_values("distributor_name")

    # Page-local filters operate on movie ID sets to avoid many-to-many row multiplication.
    st.header("Filters")
    st.caption("Filters combine across year, genre, and distributor. Multiple selected genres use an any-selected match; the full year range retains movies with unknown release dates.")
    filter_cols = st.columns([1.2, 1, 1.3])
    if not years.empty and years.min() < years.max():
        year_min, year_max = int(years.min()), int(years.max())
        with filter_cols[0]:
            year_range = st.slider("Release year range", year_min, year_max, (year_min, year_max), key="financial_release_year_range", help="Inclusive release years. Keeping the full range also retains movies with unknown release years.")
    else:
        year_range = None
        with filter_cols[0]:
            st.caption(f"Release year: {int(years.iloc[0])}" if not years.empty else "No valid release years")
    genre_options = sorted(genres["genre_name"].dropna().unique().tolist())
    with filter_cols[1]:
        selected_genres = st.multiselect("Genre", genre_options, key="financial_genres", placeholder="All genres", help="Movies assigned to any selected genre are included; this criterion combines with the year and distributor filters.")
    distributor_options = known_distributors["distributor_name"].drop_duplicates().tolist()
    with filter_cols[2]:
        selected_distributor = st.selectbox("Distributor", ["All distributors", *distributor_options], key="financial_distributor", help="Select one named distributor. Unknown distributor records are excluded from this selector.")
    selected_ids = set(movies["imdb_id"])
    if year_range is not None and year_range != (year_min, year_max):
        selected_ids &= set(movies.loc[movies["release_year"].between(*year_range), "imdb_id"])
    if selected_genres:
        chosen_genre_ids = set(genres.loc[genres["genre_name"].isin(selected_genres), "genre_id"])
        selected_ids &= set(genre_links.loc[genre_links["genre_id"].isin(chosen_genre_ids), "imdb_id"])
    if selected_distributor != "All distributors":
        chosen_keys = set(known_distributors.loc[known_distributors["distributor_name"].eq(selected_distributor), "distributor_key"])
        selected_ids &= set(movies.loc[movies["distributor_key"].isin(chosen_keys), "imdb_id"])
    financial = movies.loc[movies["imdb_id"].isin(selected_ids)].copy()
    n_movies = financial["imdb_id"].nunique()
    st.caption(f"Showing {n_movies:,} of {total_movies:,} unique movies. Restore the full year range and clear genre and distributor selections to restore the full dataset.")
    st.caption("Amounts are recorded financial units; currency and inflation basis are unverified. Worldwide revenue uses BOM when available and TMDb revenue as fallback. Financial sums are descriptive source values, not currency-normalized portfolio totals.")

    valid_budget = financial["budget"].gt(0)
    valid_world = financial["worldwide_revenue"].gt(0)
    valid_domestic = financial["domestic_revenue"].gt(0)
    valid_international = financial["international_revenue"].gt(0)
    eligible = valid_budget & valid_world
    valid_profit = eligible & financial["profit"].notna()
    valid_roi = eligible & financial["roi_percentage"].notna()
    budgets = financial.loc[valid_budget, "budget"]
    revenues = financial.loc[valid_world, "worldwide_revenue"]
    profits = financial.loc[valid_profit, "profit"]
    rois = financial.loc[valid_roi, "roi_percentage"]

    # A. KPI summary; each denominator is the filtered unique movie population.
    st.header("Financial Summary")
    budget_total_value, budget_total_help = format_kpi_value(budgets.sum() if not budgets.empty else None, exact_suffix=" recorded financial units")
    revenue_total_value, revenue_total_help = format_kpi_value(revenues.sum() if not revenues.empty else None, exact_suffix=" recorded financial units")
    median_roi_value, median_roi_help = format_kpi_value(rois.median() if not rois.empty else None, suffix="%", exact_suffix="%", decimals=1)
    kpi_rows = [st.columns(4), st.columns(2), st.columns(2)]
    kpis = [
        ("Movies in View", f"{n_movies:,}", "Unique IMDb identifiers", None),
        ("Movies with Budget", f"{int(valid_budget.sum()):,}", f"{valid_budget.sum()/n_movies:.1%} of view" if n_movies else "No movies", None),
        ("Worldwide revenue movies", f"{int(valid_world.sum()):,}", f"{valid_world.sum()/n_movies:.1%} of view" if n_movies else "No movies", None),
        ("Movies with Profit / ROI", f"{int((valid_profit & valid_roi).sum()):,}", "Positive budget and revenue; stored measures present", None),
        ("Total Recorded Budget", budget_total_value, f"{len(budgets):,} positive observations; recorded units", budget_total_help),
        ("Total Recorded Worldwide Revenue", revenue_total_value, f"{len(revenues):,} positive observations; recorded units", revenue_total_help),
        ("Median Recorded ROI", median_roi_value, f"{len(rois):,} eligible observations; median, not mean", median_roi_help),
        ("Revenue Above Recorded Budget", f"{int((eligible & financial['worldwide_revenue'].gt(financial['budget'])).sum()):,}", "Positive budget and revenue required", None),
    ]
    for i, (label, value, note, tooltip) in enumerate(kpis):
        row_index = 0 if i < 4 else 1 if i < 6 else 2
        column_index = i if i < 4 else i - 4 if i < 6 else i - 6
        with kpi_rows[row_index][column_index]:
            st.metric(label, value, help=tooltip)
            st.caption(note)
    st.caption("Revenue above recorded budget is not proof of studio profitability. Recorded Profit is Revenue minus Budget and excludes marketing, distribution, exhibitor shares, financing, and other costs.")
    st.divider()

    # B. Positive financial values count as available; nulls and nonpositive values are unavailable.
    st.header("Financial Coverage")
    coverage_specs = [("Budget", valid_budget), ("Worldwide revenue", valid_world), ("Domestic revenue", valid_domestic), ("International revenue", valid_international), ("Recorded profit", valid_profit), ("Recorded ROI", valid_roi)]
    coverage = pd.DataFrame([{
        "Field": label, "Valid observations": int(mask.sum()),
        "Missing / unavailable": int(n_movies - mask.sum()),
        "Coverage (%)": float(mask.sum() / n_movies * 100) if n_movies else 0.0,
    } for label, mask in coverage_specs])
    fig_coverage = px.bar(coverage.sort_values("Coverage (%)"), x="Coverage (%)", y="Field", orientation="h", text="Coverage (%)", custom_data=["Valid observations", "Missing / unavailable"], template="plotly_dark")
    fig_coverage.update_traces(texttemplate="%{text:.1f}%", textposition="outside", hovertemplate="%{y}<br>Coverage: %{x:.1f}%<br>Valid: %{customdata[0]:,}<br>Unavailable: %{customdata[1]:,}<extra></extra>")
    fig_coverage.update_layout(height=360, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=55, t=20, b=20), xaxis_range=[0, 105], xaxis_title="Coverage of unique movies (%)", yaxis_title=None)
    st.plotly_chart(fig_coverage, width="stretch")
    st.caption("Profit and ROI coverage requires positive budget and worldwide revenue plus the corresponding stored Silver measure.")
    st.divider()

    # C. Positive-input scatter. The diagonal marks revenue equals budget only.
    st.header("Budget vs Worldwide Revenue")
    scatter_data = financial.loc[eligible, ["imdb_id", "title", "release_year", "budget", "worldwide_revenue", "profit", "roi_percentage"]].copy()
    if not scatter_data.empty:
        scatter_data["Revenue comparison"] = scatter_data["worldwide_revenue"].gt(scatter_data["budget"]).map({True: "Revenue above budget", False: "Revenue at or below budget"})
        scatter_data["Release year"] = scatter_data["release_year"].map(lambda value: str(int(value)) if pd.notna(value) else "Unknown")
        fig_scatter = px.scatter(scatter_data, x="budget", y="worldwide_revenue", color="Revenue comparison", hover_name="title", custom_data=["imdb_id", "Release year", "profit", "roi_percentage"], log_x=True, log_y=True, opacity=0.42, template="plotly_dark", labels={"budget": "Recorded Budget (financial units)", "worldwide_revenue": "Recorded Worldwide Revenue (financial units)"})
        equal_min = min(scatter_data["budget"].min(), scatter_data["worldwide_revenue"].min())
        equal_max = max(scatter_data["budget"].max(), scatter_data["worldwide_revenue"].max())
        fig_scatter.add_shape(type="line", x0=equal_min, y0=equal_min, x1=equal_max, y1=equal_max, line=dict(color="white", width=1, dash="dash"))
        fig_scatter.update_traces(hovertemplate="%{hovertext}<br>IMDb ID: %{customdata[0]}<br>Release year: %{customdata[1]}<br>Budget: %{x:,.0f} recorded units<br>Worldwide revenue: %{y:,.0f} recorded units<br>Recorded profit: %{customdata[2]:,.0f}<br>ROI: %{customdata[3]:,.2f}%<extra></extra>")
        fig_scatter.update_layout(height=520, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=20, b=20), xaxis_title="Recorded Budget (log scale; financial units)", yaxis_title="Recorded Worldwide Revenue (log scale; financial units)")
        st.plotly_chart(fig_scatter, width="stretch")
        st.caption(f"Each point is one of {len(scatter_data):,} filtered movies with positive budget and revenue. The diagonal means revenue equals budget, not studio break-even. Revenue may be BOM or TMDb fallback; units are unverified.")
    else:
        st.info("No filtered movies have both positive budget and worldwide revenue.")
    st.divider()

    # D. Profit uses the existing Silver measure and valid financial inputs.
    st.header("Recorded Profit Analysis")
    if not profits.empty:
        median_profit_value, median_profit_help = format_kpi_value(profits.median(), exact_suffix=" recorded financial units")
        mean_profit_value, mean_profit_help = format_kpi_value(profits.mean(), exact_suffix=" recorded financial units")
        profit_positive = int(profits.gt(0).sum())
        profit_negative = int(profits.lt(0).sum())
        profit_zero = int(profits.eq(0).sum())
        profit_counts = [format_kpi_value(value)[0] for value in [profit_positive, profit_negative, profit_zero]]
        profit_stats = [
            ("Valid observations", f"{len(profits):,}", None),
            ("Median profit", median_profit_value, median_profit_help),
            ("Mean profit", mean_profit_value, mean_profit_help),
            ("Profit outcomes", " / ".join(profit_counts), f"Order: positive / negative / zero. Exact counts: {profit_positive:,} / {profit_negative:,} / {profit_zero:,}."),
        ]
        for col, (label, value, tooltip) in zip(st.columns(4), profit_stats):
            with col:
                st.metric(label, value, help=tooltip)
        fig_profit = px.histogram(pd.DataFrame({"Recorded Profit": profits}), x="Recorded Profit", nbins=60, log_y=True, template="plotly_dark")
        fig_profit.update_layout(height=400, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=20, b=20), xaxis_title="Recorded Profit (Revenue - Budget; financial units)", yaxis_title="Movies per bin (log scale)")
        st.plotly_chart(fig_profit, width="stretch")
        st.caption(f"Recorded profit ranges from {profits.min():,.0f} to {profits.max():,.0f} units. A negative value means recorded revenue is below recorded budget, not a confirmed studio loss.")
    else:
        st.info("No filtered movies have a valid stored profit measure.")
    st.divider()

    # E. All ROI statistics use every valid stored Silver ROI, including extremes.
    st.header("Recorded ROI Analysis")
    if not rois.empty:
        q1, q3 = rois.quantile([0.25, 0.75])
        roi_mean_value, roi_mean_help = format_kpi_value(rois.mean(), suffix="%", exact_suffix="%", decimals=1)
        roi_median_value, roi_median_help = format_kpi_value(rois.median(), suffix="%", exact_suffix="%", decimals=1)
        q1_value, _ = format_kpi_value(q1, suffix="%", exact_suffix="%", decimals=1)
        q3_value, _ = format_kpi_value(q3, suffix="%", exact_suffix="%", decimals=1)
        roi_min_value, roi_min_help = format_kpi_value(rois.min(), suffix="%", exact_suffix="%", decimals=1)
        roi_max_value, roi_max_help = format_kpi_value(rois.max(), suffix="%", exact_suffix="%", decimals=1)
        roi_positive = int(rois.gt(0).sum())
        roi_negative = int(rois.lt(0).sum())
        roi_zero = int(rois.eq(0).sum())
        roi_sign_display = " / ".join(format_kpi_value(v)[0] for v in [roi_positive, roi_negative, roi_zero])
        roi_sign_help = f"Positive: {roi_positive:,} ({rois.gt(0).mean():.1%}); negative: {roi_negative:,} ({rois.lt(0).mean():.1%}); zero: {roi_zero:,} ({rois.eq(0).mean():.1%}). Order matches the label."
        roi_thresholds = [int(rois.gt(value).sum()) for value in [100, 1000, 100000]]
        roi_threshold_display = " / ".join(format_kpi_value(v)[0] for v in roi_thresholds)
        roi_threshold_help = f"Movies above 100%: {roi_thresholds[0]:,}; above 1,000%: {roi_thresholds[1]:,}; above 100,000%: {roi_thresholds[2]:,}."
        roi_stats = [
            ("Valid observations", f"{len(rois):,}", None),
            ("Mean ROI", roi_mean_value, roi_mean_help),
            ("Median ROI", roi_median_value, roi_median_help),
            ("ROI Q1 / Q3", f"{q1_value} / {q3_value}", f"Q1 exact: {q1:,}%; Q3 exact: {q3:,}%"),
            ("Minimum ROI", roi_min_value, roi_min_help),
            ("Maximum ROI", roi_max_value, roi_max_help),
            ("ROI sign counts", roi_sign_display, roi_sign_help),
            ("ROI threshold counts", roi_threshold_display, roi_threshold_help),
        ]
        roi_rows = [st.columns(4), st.columns(4)]
        for i, (label, value, tooltip) in enumerate(roi_stats):
            with roi_rows[i // 4][i % 4]:
                st.metric(label, value, help=tooltip)
        chart_max = float(rois.quantile(0.99))
        outside = int(rois.gt(chart_max).sum())
        if chart_max > rois.min():
            fig_roi = px.histogram(pd.DataFrame({"ROI (%)": rois}), x="ROI (%)", nbins=50, range_x=[float(rois.min()), chart_max], log_y=True, template="plotly_dark")
            fig_roi.update_layout(height=400, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=20, b=20), bargap=0.08, xaxis_title="Recorded ROI (%) - visualization range through Q99", yaxis_title="Movies per bin (log scale)")
            st.plotly_chart(fig_roi, width="stretch")
            st.caption(f"Histogram range ends at Q99 ({chart_max:,.1f}%); {outside:,} higher observations are outside the displayed bins. All statistics include them. Positive ROI means recorded revenue exceeds budget; negative ROI means it is below budget. Neither establishes net studio profitability.")
        low_budget_roi = valid_roi & financial["budget"].lt(10_000_000)
        st.metric("Low-budget ROI movies", f"{int(low_budget_roi.sum()):,}", help="Silver ETL Low budget tier: budget below 10,000,000 recorded units. These movies remain included in all ROI statistics.")
        st.caption("The threshold follows the Silver transformation's Low budget-tier definition. These records remain included in all ROI statistics; very small budgets can produce extreme percentages.")
    else:
        st.info("No filtered movies have a valid stored ROI measure.")
    st.divider()

    # F. Independent rankings use recorded revenue and recorded profit, not ROI.
    st.header("Recorded Revenue and Profit Rankings")
    revenue_top = financial.loc[valid_world].nlargest(10, "worldwide_revenue")
    profit_top = financial.loc[valid_profit & financial["profit"].gt(0)].nlargest(10, "profit")
    rank_columns = ["title", "release_year", "worldwide_revenue", "budget", "profit", "roi_percentage"]
    rank_rename = {"title": "Movie", "release_year": "Release year", "worldwide_revenue": "Recorded worldwide revenue (units)", "budget": "Recorded budget (units)", "profit": "Recorded profit (units)", "roi_percentage": "Recorded ROI (%)"}
    number_formats = {"Recorded worldwide revenue (units)": "{:,.0f}", "Recorded budget (units)": "{:,.0f}", "Recorded profit (units)": "{:,.0f}", "Recorded ROI (%)": "{:,.1f}%", "Release year": "{:.0f}"}
    rank_tabs = st.tabs(["Top 10 by recorded revenue", "Top 10 by recorded profit"])
    for tab, frame, empty_message in [(rank_tabs[0], revenue_top, "No positive revenue in this view."), (rank_tabs[1], profit_top, "No positive recorded profit in this view.")]:
        with tab:
            if frame.empty:
                st.info(empty_message)
            else:
                display = frame[rank_columns].rename(columns=rank_rename)
                st.dataframe(display.style.format(number_formats, na_rep="-"), width="stretch", hide_index=True)
    st.caption("Revenue and profit rankings use one row per movie. Financial amounts are unverified recorded units.")
    st.divider()

    # G. Yearly medians use valid observations per field; unknown dates are excluded.
    st.header("Financial Performance by Release Year")
    yearly = financial.loc[financial["release_year"].notna(), ["imdb_id", "release_year", "budget", "worldwide_revenue", "profit", "roi_percentage"]].copy()
    yearly["budget_valid"] = yearly["budget"].where(yearly["budget"].gt(0))
    yearly["revenue_valid"] = yearly["worldwide_revenue"].where(yearly["worldwide_revenue"].gt(0))
    yearly["profit_valid"] = yearly["profit"].where(yearly["budget"].gt(0) & yearly["worldwide_revenue"].gt(0))
    yearly["roi_valid"] = yearly["roi_percentage"].where(yearly["budget"].gt(0) & yearly["worldwide_revenue"].gt(0))
    if not yearly.empty:
        annual = yearly.groupby("release_year", as_index=False).agg(movies=("imdb_id", "nunique"), budget_n=("budget_valid", "count"), revenue_n=("revenue_valid", "count"), profit_n=("profit_valid", "count"), roi_n=("roi_valid", "count"), median_budget=("budget_valid", "median"), median_revenue=("revenue_valid", "median"), median_profit=("profit_valid", "median"), median_roi=("roi_valid", "median")).sort_values("release_year")
        annual["release_year"] = annual["release_year"].astype(int)
        time_columns = st.columns(2)
        for container, metric, count, title, axis in [(time_columns[0], "median_revenue", "revenue_n", "Median Recorded Worldwide Revenue by Year", "Median revenue (recorded units)"), (time_columns[1], "median_roi", "roi_n", "Median Recorded ROI by Year", "Median ROI (%)")]:
            with container:
                chart_rows = annual.loc[annual[metric].notna()]
                if chart_rows.empty:
                    st.info(f"No {title.lower()} values in this view.")
                else:
                    fig_year = px.line(chart_rows, x="release_year", y=metric, markers=True, custom_data=[count, "movies"], title=title, template="plotly_dark")
                    fig_year.update_traces(hovertemplate="Year: %{x}<br>Median: %{y:,.1f}<br>Observations: %{customdata[0]:,}<br>Movies in year: %{customdata[1]:,}<extra></extra>")
                    fig_year.update_layout(height=390, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=15, r=15, t=55, b=20), xaxis_title="Release year", yaxis_title=axis)
                    st.plotly_chart(fig_year, width="stretch")
        annual_table_tabs = st.tabs(["Budget", "Worldwide revenue", "Recorded profit", "ROI"])
        annual_table_specs = [
            (["release_year", "movies", "budget_n", "median_budget"], {"release_year": "Release year", "movies": "Movies", "budget_n": "Budget n", "median_budget": "Median budget (units)"}, {"Median budget (units)": "{:,.0f}"}),
            (["release_year", "movies", "revenue_n", "median_revenue"], {"release_year": "Release year", "movies": "Movies", "revenue_n": "Revenue n", "median_revenue": "Median revenue (units)"}, {"Median revenue (units)": "{:,.0f}"}),
            (["release_year", "movies", "profit_n", "median_profit"], {"release_year": "Release year", "movies": "Movies", "profit_n": "Profit n", "median_profit": "Median profit (units)"}, {"Median profit (units)": "{:,.0f}"}),
            (["release_year", "movies", "roi_n", "median_roi"], {"release_year": "Release year", "movies": "Movies", "roi_n": "ROI n", "median_roi": "Median ROI (%)"}, {"Median ROI (%)": "{:,.1f}%"}),
        ]
        for tab, (columns, labels, formats) in zip(annual_table_tabs, annual_table_specs):
            with tab:
                annual_display = annual[columns].rename(columns=labels)
                st.dataframe(annual_display.style.format(formats, na_rep="-"), width="stretch", hide_index=True)
        st.caption("Unknown dates are excluded. Each measure has its own observation count; yearly records do not represent the whole film industry.")
    else:
        st.info("No valid release dates are available in this view.")
    st.divider()

    # H. Distinct movie-genre pairs; counts and medians are per genre (overlapping groups).
    st.header("Financial Performance by Genre")
    genre_data = genre_links.loc[genre_links["imdb_id"].isin(financial["imdb_id"])].merge(financial[["imdb_id", "budget", "worldwide_revenue", "profit", "roi_percentage"]], on="imdb_id", how="inner", validate="many_to_one")
    if not genre_data.empty:
        genre_data["profit_valid"] = genre_data["profit"].where(genre_data["budget"].gt(0) & genre_data["worldwide_revenue"].gt(0))
        genre_data["roi_valid"] = genre_data["roi_percentage"].where(genre_data["budget"].gt(0) & genre_data["worldwide_revenue"].gt(0))
        genre_summary = genre_data.groupby("genre_name", as_index=False).agg(movies=("imdb_id", "nunique"), revenue_n=("worldwide_revenue", lambda s: int(s.gt(0).sum())), median_revenue=("worldwide_revenue", lambda s: s.where(s.gt(0)).median()), median_budget=("budget", lambda s: s.where(s.gt(0)).median()), median_profit=("profit_valid", "median"), median_roi=("roi_valid", "median"), positive_profit_n=("profit_valid", lambda s: int(s.gt(0).sum()))).sort_values("median_revenue", ascending=False)
        st.caption("Movies can belong to multiple genres but are counted once within each genre. The revenue chart requires at least 20 valid revenue observations; the table retains smaller groups with counts.")
        genre_chart = genre_summary.loc[genre_summary["revenue_n"].ge(20)].head(15).sort_values("median_revenue")
        if not genre_chart.empty:
            fig_genre = px.bar(genre_chart, x="median_revenue", y="genre_name", orientation="h", custom_data=["revenue_n", "movies"], title="Genre Median Recorded Revenue (minimum 20 revenue observations)", template="plotly_dark")
            fig_genre.update_traces(hovertemplate="%{y}<br>Median: %{x:,.0f} units<br>Revenue n: %{customdata[0]:,}<br>Genre movies: %{customdata[1]:,}<extra></extra>")
            fig_genre.update_layout(height=430, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=55, b=20), xaxis_title="Median recorded worldwide revenue (units)", yaxis_title=None)
            st.plotly_chart(fig_genre, width="stretch")
        else:
            st.info("No genre has 20 valid revenue observations in this view.")
        genre_display = genre_summary.rename(columns={"genre_name": "Genre", "movies": "Movies", "revenue_n": "Revenue n", "median_revenue": "Median revenue (units)", "median_budget": "Median budget (units)", "median_profit": "Median recorded profit (units)", "median_roi": "Median ROI (%)", "positive_profit_n": "Positive profit n"})
        st.dataframe(genre_display.style.format({"Median revenue (units)": "{:,.0f}", "Median budget (units)": "{:,.0f}", "Median recorded profit (units)": "{:,.0f}", "Median ROI (%)": "{:,.1f}%"}, na_rep="-"), width="stretch", hide_index=True)
    else:
        st.info("No known movie-genre relationships in this view.")
    st.divider()

    # I. Distributor groups exclude Unknown and are ranked only at n >= 5.
    st.header("Financial Performance by Distributor")
    distributor_data = financial.merge(distributors, on="distributor_key", how="left", validate="many_to_one")
    distributor_data = distributor_data.loc[distributor_data["distributor_key"].ne(-1) & distributor_data["distributor_name"].notna() & distributor_data["distributor_name"].str.casefold().ne("unknown")].copy()
    if not distributor_data.empty:
        distributor_data["profit_valid"] = distributor_data["profit"].where(distributor_data["budget"].gt(0) & distributor_data["worldwide_revenue"].gt(0))
        distributor_data["roi_valid"] = distributor_data["roi_percentage"].where(distributor_data["budget"].gt(0) & distributor_data["worldwide_revenue"].gt(0))
        dist_summary = distributor_data.groupby("distributor_name", as_index=False).agg(movies=("imdb_id", "nunique"), revenue_n=("worldwide_revenue", lambda s: int(s.gt(0).sum())), median_revenue=("worldwide_revenue", lambda s: s.where(s.gt(0)).median()), median_budget=("budget", lambda s: s.where(s.gt(0)).median()), median_profit=("profit_valid", "median"), median_roi=("roi_valid", "median"))
        dist_chart = dist_summary.loc[dist_summary["revenue_n"].ge(5)].nlargest(15, "median_revenue").sort_values("median_revenue")
        st.caption("Unknown distributors are excluded. The ranking requires at least five valid-revenue movies per distributor. Results are descriptive and do not imply distributor causation.")
        if not dist_chart.empty:
            fig_dist = px.bar(dist_chart, x="median_revenue", y="distributor_name", orientation="h", custom_data=["revenue_n", "movies"], title="Top Distributors by Median Recorded Revenue (minimum 5 observations)", template="plotly_dark")
            fig_dist.update_traces(hovertemplate="%{y}<br>Median: %{x:,.0f} units<br>Revenue n: %{customdata[0]:,}<br>Movies associated: %{customdata[1]:,}<extra></extra>")
            fig_dist.update_layout(height=470, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=55, b=20), xaxis_title="Median recorded worldwide revenue (units)", yaxis_title=None)
            st.plotly_chart(fig_dist, width="stretch")
        else:
            st.info("No distributor has five movies with positive recorded revenue in this view.")
        dist_display = dist_summary.sort_values("revenue_n", ascending=False).rename(columns={"distributor_name": "Distributor", "movies": "Movies", "revenue_n": "Revenue n", "median_revenue": "Median revenue (units)", "median_budget": "Median budget (units)", "median_profit": "Median recorded profit (units)", "median_roi": "Median ROI (%)"})
        st.caption("All distributors in the filtered known-distributor population are available; rows are ordered by valid revenue observations.")
        dist_display_page = paginate_table_rows(dist_display, "financial_distributor_table")
        st.dataframe(dist_display_page.style.format({"Median revenue (units)": "{:,.0f}", "Median budget (units)": "{:,.0f}", "Median recorded profit (units)": "{:,.0f}", "Median ROI (%)": "{:,.1f}%"}, na_rep="-"), width="stretch", hide_index=True)
    else:
        st.info("No known distributor associations in this view.")
    st.divider()

    # J. Domestic and international values are presented separately.
    st.header("Domestic and International Revenue")
    st.caption("Fields are summarized separately because source coverage and provenance may differ. No domestic share or additive relationship with worldwide revenue is implied.")
    domestic_values = financial.loc[valid_domestic, "domestic_revenue"]
    international_values = financial.loc[valid_international, "international_revenue"]
    market_cols = st.columns(2)
    for column, name, values in [(market_cols[0], "Domestic", domestic_values), (market_cols[1], "International", international_values)]:
        with column:
            st.metric(f"{name} observations", f"{len(values):,}")
            median_value, median_help = format_kpi_value(values.median() if not values.empty else None, exact_suffix=" recorded financial units")
            st.metric(f"Median {name.lower()} revenue", median_value, help=median_help)
            if not values.empty:
                fig_market = px.histogram(pd.DataFrame({"Revenue (units)": values}), x="Revenue (units)", nbins=40, log_x=True, title=f"{name} Revenue Distribution (log scale)", template="plotly_dark")
                fig_market.update_layout(height=350, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=15, r=15, t=45, b=20), xaxis_title=f"Recorded {name.lower()} revenue (units; log scale)", yaxis_title="Movies")
                st.plotly_chart(fig_market, width="stretch")
    st.caption("Domestic and international revenue are not treated as guaranteed components of worldwide revenue, and no share percentages are calculated.")


# =========================================
# 8. Genre Intelligence
# =========================================

elif selected_page == "Genre Intelligence":
    fact = data["fact_movies"]
    dim_genre = data["dim_genre"]
    bridge_genre = data["bridge_movie_genre"]
    dim_date = data["dim_date"]

    st.caption("Compare genre representation, ratings, recorded financial measures, release patterns, and genre combinations in the available ReelScope movie data.")

    # Work on one fact row per IMDb ID; leave cached loader frames untouched.
    movies = fact.loc[fact["imdb_id"].notna() & fact["imdb_id"].astype(str).str.strip().ne("")].drop_duplicates("imdb_id").copy()
    numeric_fields = ["imdb_rating", "tmdb_rating", "metascore", "rotten_tomatoes_score", "imdb_votes", "budget", "worldwide_revenue", "profit", "roi_percentage"]
    for field in numeric_fields:
        movies[field] = pd.to_numeric(movies[field], errors="coerce").replace([float("inf"), float("-inf")], float("nan"))
    date_lookup = dim_date[["date_key", "year"]].copy()
    date_lookup["date_key"] = pd.to_numeric(date_lookup["date_key"], errors="coerce")
    date_lookup["year"] = pd.to_numeric(date_lookup["year"], errors="coerce")
    date_lookup = date_lookup.drop_duplicates("date_key")
    movies = movies.merge(date_lookup, left_on="release_date_key", right_on="date_key", how="left", validate="many_to_one").rename(columns={"year": "release_year"})
    movies["release_year"] = movies["release_year"].where(movies["release_date_key"].ne(-1) & movies["release_year"].gt(0))

    known_genres = dim_genre.loc[
        dim_genre["genre_id"].ne(-1) & dim_genre["genre_name"].notna()
        & dim_genre["genre_name"].astype(str).str.strip().ne("")
        & dim_genre["genre_name"].astype(str).str.strip().str.casefold().ne("unknown"),
        ["genre_id", "genre_name"],
    ].drop_duplicates("genre_id")
    genre_pairs_all = bridge_genre[["imdb_id", "genre_id"]].drop_duplicates(["imdb_id", "genre_id"])
    genre_pairs_all = genre_pairs_all.merge(known_genres, on="genre_id", how="inner", validate="many_to_one")
    genre_pairs_all = genre_pairs_all.loc[genre_pairs_all["imdb_id"].isin(movies["imdb_id"])]
    genre_names = sorted(known_genres["genre_name"].dropna().unique().tolist())
    min_rating_n = 30

    # The year filter scopes all analyses. A full range retains undated movies in
    # profiles and counts; release-year trend charts always exclude unknown dates.
    all_years = movies["release_year"].dropna()
    st.header("Filters")
    st.caption("The year range scopes the page population. Genre selection narrows comparison categories; the trend and profile selectors below are independent genre selections.")
    filter_cols = st.columns([1.2, 1.2, 1])
    if not all_years.empty and all_years.min() < all_years.max():
        year_min, year_max = int(all_years.min()), int(all_years.max())
        with filter_cols[0]:
            year_range = st.slider("Release year range", year_min, year_max, (year_min, year_max), key="genre_release_year_range", help="Inclusive release years. Keeping the full range retains movies with unknown release dates in the page population.")
    else:
        year_range = None
        with filter_cols[0]:
            st.caption(f"Release year: {int(all_years.iloc[0])}" if not all_years.empty else "No valid release years")
    with filter_cols[1]:
        selected_comparison_genres = st.multiselect("Genres for comparisons", genre_names, key="genre_comparison_selection", placeholder="All known genres", help="Filters comparison and category views to movies in any selected genre. The trend and profile selectors are separate.")
    if year_range is not None and year_range != (year_min, year_max):
        scoped_movies = movies.loc[movies["release_year"].between(*year_range)].copy()
    else:
        scoped_movies = movies
    scoped_ids = set(scoped_movies["imdb_id"])
    scoped_pairs = genre_pairs_all.loc[genre_pairs_all["imdb_id"].isin(scoped_ids)].copy()
    classified_movie_count = scoped_pairs["imdb_id"].nunique()
    scoped_movie_count = scoped_movies["imdb_id"].nunique()
    compare_names = selected_comparison_genres or genre_names
    compare_pairs = scoped_pairs.loc[scoped_pairs["genre_name"].isin(compare_names)].copy()
    st.caption(f"{scoped_movie_count:,} unique movies in the year-filtered population; {classified_movie_count:,} have at least one known genre. Genre comparisons use {len(compare_names):,} selected genre(s). Genre selection filters category views; the profile selector below is independent.")

    # One movie-genre row is the analysis grain. Repeated bridge links are removed.
    analysis_columns = ["imdb_id", "genre_id", "genre_name"]
    genre_movies = scoped_pairs[analysis_columns].merge(
        scoped_movies[["imdb_id", "title", "release_year", *numeric_fields]],
        on="imdb_id", how="inner", validate="many_to_one",
    )
    rating_ranges = {
        "imdb_rating": (0, 10), "tmdb_rating": (0, 10),
        "metascore": (0, 100), "rotten_tomatoes_score": (0, 100),
    }
    for field, (low, high) in rating_ranges.items():
        genre_movies[f"{field}_valid"] = genre_movies[field].where(genre_movies[field].between(low, high))
    genre_movies["budget_valid"] = genre_movies["budget"].where(genre_movies["budget"].gt(0))
    genre_movies["revenue_valid"] = genre_movies["worldwide_revenue"].where(genre_movies["worldwide_revenue"].gt(0))
    financial_eligible = genre_movies["budget"].gt(0) & genre_movies["worldwide_revenue"].gt(0)
    genre_movies["profit_valid"] = genre_movies["profit"].where(financial_eligible)
    genre_movies["roi_valid"] = genre_movies["roi_percentage"].where(financial_eligible)
    genre_movies["positive_profit"] = genre_movies["profit_valid"].gt(0)

    def summarize_genres(frame):
        if frame.empty:
            return pd.DataFrame()
        aggregations = {
            "movies": ("imdb_id", "nunique"),
            "budget_n": ("budget_valid", "count"),
            "revenue_n": ("revenue_valid", "count"),
            "profit_n": ("profit_valid", "count"),
            "roi_n": ("roi_valid", "count"),
            "positive_profit_n": ("positive_profit", "sum"),
            "median_budget": ("budget_valid", "median"),
            "median_revenue": ("revenue_valid", "median"),
            "median_profit": ("profit_valid", "median"),
            "median_roi": ("roi_valid", "median"),
        }
        for field in rating_ranges:
            aggregations[f"{field}_n"] = (f"{field}_valid", "count")
            aggregations[f"{field}_median"] = (f"{field}_valid", "median")
            aggregations[f"{field}_mean"] = (f"{field}_valid", "mean")
        return frame.groupby(["genre_id", "genre_name"], as_index=False).agg(**aggregations)

    genre_summary_all = summarize_genres(genre_movies)
    genre_summary = genre_summary_all.loc[genre_summary_all["genre_name"].isin(compare_names)].copy() if not genre_summary_all.empty else genre_summary_all

    # A. Summary measures are based on unique movie/genre pairs in the selected year population.
    st.header("Genre Landscape")
    total_known_genres = len(known_genres)
    relationship_count = len(scoped_pairs)
    most_common = genre_summary_all.sort_values("movies", ascending=False).head(1) if not genre_summary_all.empty else pd.DataFrame()
    rated_candidates = genre_summary_all.loc[genre_summary_all.get("imdb_rating_n", pd.Series(dtype=float)).ge(min_rating_n)].sort_values("imdb_rating_median", ascending=False) if not genre_summary_all.empty else pd.DataFrame()
    revenue_candidates = genre_summary_all.loc[genre_summary_all.get("revenue_n", pd.Series(dtype=float)).ge(20)].sort_values("median_revenue", ascending=False) if not genre_summary_all.empty else pd.DataFrame()
    kpi_rows = [st.columns(3), st.columns(3)]
    common_name = str(most_common.iloc[0]["genre_name"]) if not most_common.empty else "N/A"
    common_note = (
        f"{int(most_common.iloc[0]['movies']):,} movies; "
        f"{most_common.iloc[0]['movies'] / classified_movie_count:.1%} of genre-classified movies"
        if not most_common.empty and classified_movie_count else "No classified movies"
    )
    rated_name = str(rated_candidates.iloc[0]["genre_name"]) if not rated_candidates.empty else "N/A"
    rated_note = (
        f"Median IMDb {rated_candidates.iloc[0]['imdb_rating_median']:.2f}/10; "
        f"n={int(rated_candidates.iloc[0]['imdb_rating_n']):,}"
        if not rated_candidates.empty else f"Requires at least {min_rating_n} valid ratings"
    )
    revenue_name = str(revenue_candidates.iloc[0]["genre_name"]) if not revenue_candidates.empty else "N/A"
    revenue_note = (
        f"Median {revenue_candidates.iloc[0]['median_revenue']:,.0f} recorded units; "
        f"n={int(revenue_candidates.iloc[0]['revenue_n']):,}"
        if not revenue_candidates.empty else "Requires at least 20 positive revenue records"
    )
    summary_kpis = [
        ("Known genres", f"{total_known_genres:,}", "Unknown excluded"),
        ("Movies classified", f"{classified_movie_count:,}", "Unique movies with at least one known genre"),
        ("Movie-genre pairs", f"{relationship_count:,}", "Distinct relationships; not movie count"),
        ("Most common genre", common_name, common_note),
        ("Top median IMDb rating", rated_name, rated_note),
        ("Top median revenue genre", revenue_name, revenue_note),
    ]
    for i, (label, value, note) in enumerate(summary_kpis):
        with kpi_rows[i // 3][i % 3]:
            st.metric(label, value)
            st.caption(note)
    st.caption("Genre percentages use classified unique movies as denominator and overlap because a movie can have multiple genres. All summaries describe the filtered ReelScope dataset, not industry-wide production.")

    # B. Genre popularity; percentages intentionally overlap.
    st.header("Genre Popularity and Distribution")
    if not genre_summary.empty:
        popularity = genre_summary.sort_values("movies", ascending=True).copy()
        popularity["classified_share"] = popularity["movies"] / classified_movie_count * 100 if classified_movie_count else 0
        fig_popularity = px.bar(popularity, x="movies", y="genre_name", orientation="h", text="movies", custom_data=["classified_share"], labels={"movies": "Unique movies assigned to genre", "genre_name": "Genre"}, template="plotly_dark")
        fig_popularity.update_traces(textposition="outside", hovertemplate="%{y}<br>Unique movies: %{x:,}<br>Share of genre-classified movies: %{customdata[0]:.1f}%<extra></extra>")
        fig_popularity.update_layout(height=max(430, 30 * len(popularity)), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=55, t=20, b=20), xaxis_title="Unique movies", yaxis_title=None)
        st.plotly_chart(fig_popularity, width="stretch")
        leading = popularity.iloc[-1]
        st.caption(f"{leading['genre_name']} is the most common selected genre, with {int(leading['movies']):,} unique movies. Percentages use {classified_movie_count:,} movies with any known genre; they may sum above 100% because genre membership overlaps.")
    else:
        st.info("No known movie-genre relationships are available for this year and genre selection.")
    st.divider()

    # C. Ratings stay on their source scales. Valid counts accompany every median.
    st.header("Audience and Critics Ratings by Genre")
    rating_labels = {"imdb_rating": "IMDb (0-10)", "tmdb_rating": "TMDb (0-10)", "metascore": "Metascore (0-100)", "rotten_tomatoes_score": "Rotten Tomatoes (0-100)"}
    if not genre_summary.empty:
        audience_cols = st.columns(2)
        for container, field, label in [(audience_cols[0], "imdb_rating", "IMDb"), (audience_cols[1], "tmdb_rating", "TMDb")]:
            with container:
                rows = genre_summary.loc[genre_summary[f"{field}_n"].ge(min_rating_n)].sort_values(f"{field}_median")
                if rows.empty:
                    st.info(f"No genre has {min_rating_n} valid {label} ratings in this view.")
                else:
                    fig_rating = px.bar(rows, x=f"{field}_median", y="genre_name", orientation="h", custom_data=[f"{field}_n"], title=f"Median {label} Rating by Genre (minimum n={min_rating_n})", template="plotly_dark")
                    fig_rating.update_traces(hovertemplate="%{y}<br>Median rating: %{x:.2f}<br>Valid observations: %{customdata[0]:,}<extra></extra>")
                    fig_rating.update_layout(height=430, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=15, r=15, t=55, b=20), xaxis_title=f"Median rating ({label}; 0-10)", yaxis_title=None)
                    st.plotly_chart(fig_rating, width="stretch")
        st.caption(f"Audience rating rankings require at least {min_rating_n} valid observations. The comparison table below also shows critic ratings on their separate 0-100 scales and retains smaller samples.")
        rating_table_tabs = st.tabs(list(rating_labels.values()))
        for tab, (field, label) in zip(rating_table_tabs, rating_labels.items()):
            with tab:
                provider_table = pd.DataFrame({
                    "Genre": genre_summary["genre_name"],
                    "Genre movies": genre_summary["movies"],
                    "Median rating": genre_summary[f"{field}_median"],
                    "Mean rating": genre_summary[f"{field}_mean"],
                    "Valid observations": genre_summary[f"{field}_n"],
                })
                st.dataframe(provider_table.style.format({"Median rating": "{:.2f}", "Mean rating": "{:.2f}"}, na_rep="-"), width="stretch", hide_index=True)

        # Distribution explorer defaults to the most represented comparison genres.
        source_field = st.selectbox("Rating source for distribution", list(rating_labels), format_func=lambda value: rating_labels[value], key="genre_rating_source", help="Selects the provider and score scale used by the genre box plot below.")
        source_low, source_high = rating_ranges[source_field]
        top_for_box = genre_summary.nlargest(min(10, len(genre_summary)), "movies")["genre_name"].tolist()
        rating_box = genre_movies.loc[
            genre_movies["genre_name"].isin(top_for_box)
            & genre_movies[source_field].between(source_low, source_high),
            ["genre_name", source_field],
        ]
        if not rating_box.empty:
            fig_box = px.box(rating_box, x="genre_name", y=source_field, points="outliers", labels={"genre_name": "Genre", source_field: rating_labels[source_field]}, title=f"{rating_labels[source_field]} Distribution (top represented genres)", template="plotly_dark")
            fig_box.update_layout(height=450, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=55, b=20), xaxis_title="Genre", yaxis_title=rating_labels[source_field])
            st.plotly_chart(fig_box, width="stretch")
            st.caption("Box plot shows the selected rating distribution for up to 10 most represented comparison genres; valid observation counts are in the table above. Ratings are not combined across providers.")
        else:
            st.info("No valid ratings for this source in the selected genre and year population.")
    else:
        st.info("No genre-level rating observations are available in this view.")
    st.divider()

    # D. Financial comparisons use positive amounts and stored derived measures.
    st.header("Financial Characteristics by Genre")
    st.caption("Amounts use recorded financial units; currency and inflation basis are not established. Worldwide revenue is BOM when available with TMDb fallback. Profit and ROI are simplified revenue-to-budget measures, not net studio profitability.")
    if not genre_summary.empty:
        revenue_rows = genre_summary.loc[genre_summary["revenue_n"].gt(0)].sort_values("median_revenue")
        roi_rows = genre_summary.loc[genre_summary["roi_n"].gt(0)].sort_values("median_roi")
        fin_cols = st.columns(2)
        for container, rows, measure, sample, title, axis in [
            (fin_cols[0], revenue_rows, "median_revenue", "revenue_n", "Median Recorded Worldwide Revenue", "Recorded Financial Units"),
            (fin_cols[1], roi_rows, "median_roi", "roi_n", "Median Recorded ROI", "ROI (%)"),
        ]:
            with container:
                if rows.empty:
                    st.info(f"No {title.lower()} observations in this view.")
                else:
                    fig_fin = px.bar(rows, x=measure, y="genre_name", orientation="h", custom_data=[sample, "movies"], title=f"{title} by Genre", template="plotly_dark")
                    fig_fin.update_traces(hovertemplate="%{y}<br>Median: %{x:,.2f}<br>Valid observations: %{customdata[0]:,}<br>Movies in genre: %{customdata[1]:,}<extra></extra>")
                    fig_fin.update_layout(height=max(390, 26 * len(rows)), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=15, r=25, t=55, b=20), xaxis_title=axis, yaxis_title=None)
                    st.plotly_chart(fig_fin, width="stretch")
        financial_display = genre_summary[["genre_name", "movies", "budget_n", "median_budget", "revenue_n", "median_revenue", "profit_n", "median_profit", "roi_n", "median_roi", "positive_profit_n"]].rename(columns={
            "genre_name": "Genre", "movies": "Movies", "budget_n": "Budget n", "median_budget": "Median budget (Recorded Financial Units)",
            "revenue_n": "Revenue n", "median_revenue": "Median worldwide revenue (Recorded Financial Units)",
            "profit_n": "Profit n", "median_profit": "Median recorded profit (Recorded Financial Units)",
            "roi_n": "ROI n", "median_roi": "Median ROI (%)", "positive_profit_n": "Positive recorded profit n",
        })
        financial_table_tabs = st.tabs(["Budget", "Worldwide revenue", "Recorded profit", "ROI"])
        financial_table_specs = [
            (["Genre", "Movies", "Budget n", "Median budget (Recorded Financial Units)"], {"Median budget (Recorded Financial Units)": "{:,.0f}"}),
            (["Genre", "Movies", "Revenue n", "Median worldwide revenue (Recorded Financial Units)"], {"Median worldwide revenue (Recorded Financial Units)": "{:,.0f}"}),
            (["Genre", "Movies", "Profit n", "Median recorded profit (Recorded Financial Units)", "Positive recorded profit n"], {"Median recorded profit (Recorded Financial Units)": "{:,.0f}"}),
            (["Genre", "Movies", "ROI n", "Median ROI (%)"], {"Median ROI (%)": "{:,.1f}%"}),
        ]
        for tab, (columns, formats) in zip(financial_table_tabs, financial_table_specs):
            with tab:
                st.dataframe(financial_display[columns].style.format(formats, na_rep="-"), width="stretch", hide_index=True)
        st.caption("All valid observations are used in medians; no ROI or financial outliers are removed. Counts identify each measure's population; small genre samples should be interpreted cautiously.")
    else:
        st.info("No financial observations are available for the selected genres.")
    st.divider()

    # E. Release-year trends use the date dimension and unique movie counts.
    st.header("Genre Trends Over Time")
    trend_defaults = genre_summary_all.nlargest(min(6, len(genre_summary_all)), "movies")["genre_name"].tolist() if not genre_summary_all.empty else []
    trend_genres = st.multiselect("Genres to show in trend chart", genre_names, default=trend_defaults, key="genre_trend_selection", placeholder="Select genres", help="Controls this trend chart only; it is independent of the comparison-genre filter above.")
    share_mode = st.checkbox("Show share of unique movies in each release year", value=False, key="genre_trend_share", help="Denominator is all unique movies with valid release years in the filtered year population. Genre shares can overlap.")
    dated_scope = scoped_movies.loc[scoped_movies["release_year"].notna(), ["imdb_id", "release_year"]].drop_duplicates("imdb_id")
    if trend_genres and not dated_scope.empty:
        trend_links = scoped_pairs.loc[scoped_pairs["genre_name"].isin(trend_genres), ["imdb_id", "genre_name"]].drop_duplicates(["imdb_id", "genre_name"])
        trend_data = trend_links.merge(dated_scope, on="imdb_id", how="inner", validate="many_to_one")
        trend_counts = trend_data.groupby(["release_year", "genre_name"], as_index=False).agg(movie_count=("imdb_id", "nunique"))
        trend_counts["release_year"] = trend_counts["release_year"].astype(int)
        if share_mode:
            year_denominators = dated_scope.groupby("release_year")["imdb_id"].nunique().rename("year_movies")
            trend_counts = trend_counts.join(year_denominators, on="release_year")
            trend_counts["genre_share"] = trend_counts["movie_count"] / trend_counts["year_movies"] * 100
            trend_y, trend_label = "genre_share", "Share of unique movies in release year (%)"
        else:
            trend_y, trend_label = "movie_count", "Distinct movies assigned to genre"
        fig_trend = px.line(trend_counts, x="release_year", y=trend_y, color="genre_name", markers=True, custom_data=["movie_count"], labels={"release_year": "Release year", "genre_name": "Genre", trend_y: trend_label}, template="plotly_dark")
        fig_trend.update_traces(hovertemplate="Year: %{x}<br>Genre: %{fullData.name}<br>" + ("Share: %{y:.1f}%" if share_mode else "Movies: %{y:,}") + "<br>Unique movies in genre: %{customdata[0]:,}<extra></extra>")
        fig_trend.update_layout(height=470, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=20, b=20), yaxis_title=trend_label)
        st.plotly_chart(fig_trend, width="stretch")
        st.caption("Release years come from dim_date; unknown date keys are excluded. Counts reflect this dataset, not total film-industry production. Shares use all unique movies with a valid release year in the filtered population as denominator; genres overlap and shares can exceed 100% in total.")
    elif not trend_genres:
        st.info("Select at least one genre to display its release-year trend.")
    else:
        st.info("No valid release years are available for the current year-filtered population, so the trend cannot be plotted.")
    st.divider()

    # F. Each unordered pair is formed once for each movie.
    st.header("Genre Combinations")
    combo_source = scoped_pairs.loc[scoped_pairs["genre_name"].isin(compare_names), ["imdb_id", "genre_name"]].drop_duplicates(["imdb_id", "genre_name"])
    combo_join = combo_source.merge(combo_source, on="imdb_id", suffixes=("_left", "_right"), how="inner")
    combo_join = combo_join.loc[combo_join["genre_name_left"].lt(combo_join["genre_name_right"])]
    if not combo_join.empty:
        combinations = combo_join.groupby(["genre_name_left", "genre_name_right"], as_index=False).agg(movie_count=("imdb_id", "nunique"))
        combinations["Genre combination"] = combinations["genre_name_left"] + " + " + combinations["genre_name_right"]
        combinations = combinations.nlargest(15, "movie_count").sort_values("movie_count")
        fig_combos = px.bar(combinations, x="movie_count", y="Genre combination", orientation="h", text="movie_count", labels={"movie_count": "Unique movies containing both genres"}, template="plotly_dark")
        fig_combos.update_traces(textposition="outside", hovertemplate="%{y}<br>Movies with both genres: %{x:,}<extra></extra>")
        fig_combos.update_layout(height=max(420, 30 * len(combinations)), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=50, t=20, b=20), xaxis_title="Unique movies", yaxis_title=None)
        st.plotly_chart(fig_combos, width="stretch")
        st.caption("A co-occurrence means both known genres are assigned to the same movie. Pairs are unordered, deduplicated, and exclude Unknown.")
    else:
        st.info("No co-occurring known genre pairs are available for the current comparison selection.")
    st.divider()

    # G. Profile selector is independent of comparison genre selection.
    st.header("Genre Explorer")
    profile_genre = st.selectbox("Genre profile", genre_names, key="genre_profile_selection", help="Profiles one genre within the selected year population; independent of comparison-genre and trend selections.") if genre_names else None
    if profile_genre is not None:
        profile = genre_movies.loc[genre_movies["genre_name"].eq(profile_genre)].copy()
        profile_count = profile["imdb_id"].nunique()
        genre_share = profile_count / classified_movie_count * 100 if classified_movie_count else 0
        profile_rating_count = int(profile["imdb_rating_valid"].notna().sum())
        profile_financial_count = int((profile["budget_valid"].notna() & profile["revenue_valid"].notna()).sum())
        st.caption(f"{profile_genre}: {profile_count:,} unique movies ({genre_share:.1f}% of the {classified_movie_count:,} genre-classified movies in the current year population; memberships overlap).")
        profile_metrics = [
            ("IMDb median", "imdb_rating_valid", "/ 10", "imdb_rating_n"),
            ("TMDb median", "tmdb_rating_valid", "/ 10", "tmdb_rating_n"),
            ("Metascore median", "metascore_valid", "/ 100", "metascore_n"),
            ("Median RT score", "rotten_tomatoes_score_valid", "/ 100", "rotten_tomatoes_score_n"),
            ("Median budget", "budget_valid", " recorded units", "budget_n"),
            ("Median revenue", "revenue_valid", " recorded units", "revenue_n"),
            ("Median profit", "profit_valid", " recorded units", "profit_n"),
            ("Median ROI", "roi_valid", "%", "roi_n"),
        ]
        profile_grid = [st.columns(4), st.columns(4)]
        if not profile.empty:
            for i, (label, field, suffix, count_field) in enumerate(profile_metrics):
                values = profile[field].dropna()
                median_value = values.median() if not values.empty else None
                if field in ["budget_valid", "revenue_valid", "profit_valid"]:
                    value, tooltip = format_kpi_value(median_value, exact_suffix=" recorded financial units")
                elif field == "roi_valid":
                    value, tooltip = format_kpi_value(median_value, suffix="%", exact_suffix="%", decimals=1)
                else:
                    value, tooltip = format_kpi_value(median_value, suffix=suffix, exact_suffix=suffix, decimals=2)
                with profile_grid[i // 4][i % 4]:
                    st.metric(label, value, help=tooltip)
                    st.caption(f"{int(values.count()):,} observations")
        st.caption(f"Movies with valid IMDb ratings: {profile_rating_count:,}. Movies with both positive budget and worldwide revenue: {profile_financial_count:,}.")
        sort_mode = st.radio("Movie examples", ["Top recorded revenue", "Top IMDb rating (at least 100 IMDb votes)"], horizontal=True, key="genre_profile_movie_sort")
        if sort_mode == "Top recorded revenue":
            examples = profile.loc[profile["worldwide_revenue"].gt(0)].nlargest(15, "worldwide_revenue")
            ranking_label = "Top 15 movies in this genre by positive recorded worldwide revenue"
        else:
            examples = profile.loc[profile["imdb_rating"].between(0, 10) & profile["imdb_votes"].ge(100)].nlargest(15, "imdb_rating")
            ranking_label = "Top 15 by IMDb rating among movies with at least 100 IMDb votes"
        st.caption(ranking_label)
        example_columns = ["title", "release_year", "imdb_rating", "tmdb_rating", "imdb_votes", "worldwide_revenue", "budget", "profit", "roi_percentage"]
        examples = examples[example_columns].rename(columns={"title": "Movie", "release_year": "Release year", "imdb_rating": "IMDb rating (/10)", "tmdb_rating": "TMDb rating (/10)", "imdb_votes": "IMDb votes", "worldwide_revenue": "Worldwide revenue (Recorded Financial Units)", "budget": "Budget (Recorded Financial Units)", "profit": "Recorded profit (Recorded Financial Units)", "roi_percentage": "Recorded ROI (%)"})
        if examples.empty:
            st.info("No movies meet the selected ranking rule in this genre and year population.")
        else:
            st.dataframe(examples.style.format({"Release year": "{:.0f}", "IMDb rating (/10)": "{:.1f}", "TMDb rating (/10)": "{:.1f}", "IMDb votes": "{:,.0f}", "Worldwide revenue (Recorded Financial Units)": "{:,.0f}", "Budget (Recorded Financial Units)": "{:,.0f}", "Recorded profit (Recorded Financial Units)": "{:,.0f}", "Recorded ROI (%)": "{:,.1f}%"}, na_rep="-"), width="stretch", hide_index=True)
    else:
        st.info("No known genres are available to profile.")
    st.divider()

    # H. Data coverage uses unique movies assigned to each genre as denominator.
    st.header("Genre Data Coverage")
    coverage_source = genre_summary.copy()
    if not coverage_source.empty:
        coverage_display = pd.DataFrame({"Genre": coverage_source["genre_name"], "Movies in genre": coverage_source["movies"]})
        coverage_fields = [
            ("IMDb rating", "imdb_rating_n"), ("TMDb rating", "tmdb_rating_n"),
            ("Metascore", "metascore_n"), ("Rotten Tomatoes", "rotten_tomatoes_score_n"),
            ("Budget", "budget_n"), ("Worldwide revenue", "revenue_n"),
            ("Recorded profit", "profit_n"), ("Recorded ROI", "roi_n"),
        ]
        for label, count_field in coverage_fields:
            counts = coverage_source[count_field].fillna(0).astype(int)
            denominators = coverage_source["movies"].where(coverage_source["movies"].gt(0))
            percentages = counts.div(denominators).fillna(0) * 100
            coverage_display[label] = [f"{n:,} ({pct:.1f}%)" for n, pct in zip(counts, percentages)]
        st.dataframe(coverage_display, width="stretch", hide_index=True)
        st.caption("Each cell shows valid observations and coverage of unique movies assigned to that genre. Rating coverage uses the provider's valid scale; budget and revenue require positive values; profit and ROI require positive budget and worldwide revenue plus the stored measure. Comparison genre filters apply; Unknown is excluded.")
    else:
        st.info("No genre coverage data is available in this view.")


# =========================================
# 9. Distributor Intelligence
# =========================================

elif selected_page == "Distributor Intelligence":
    fact = data["fact_movies"]
    dim_distributor = data["dim_distributor"]
    dim_date = data["dim_date"]
    dim_genre = data["dim_genre"]
    bridge_genre = data["bridge_movie_genre"]

    st.caption("Explore distributor catalog scale, recorded financial performance, audience ratings, release trends, and genre specialization in ReelScope.")

    numeric_fields = ["budget", "worldwide_revenue", "profit", "roi_percentage", "imdb_rating", "tmdb_rating", "metascore", "rotten_tomatoes_score", "imdb_votes"]
    movies = fact.loc[fact["imdb_id"].notna() & fact["imdb_id"].astype(str).str.strip().ne("")].drop_duplicates("imdb_id").copy()
    for field in numeric_fields:
        movies[field] = pd.to_numeric(movies[field], errors="coerce").replace([float("inf"), float("-inf")], float("nan"))
    distributors = dim_distributor[["distributor_key", "distributor_name"]].drop_duplicates("distributor_key").copy()
    distributors["distributor_name"] = distributors["distributor_name"].astype("string").str.strip()
    movies = movies.merge(distributors, on="distributor_key", how="left", validate="many_to_one")
    movies["distributor_name"] = movies["distributor_name"].fillna("Unknown")
    movies["is_unknown_distributor"] = movies["distributor_key"].eq(-1) | movies["distributor_name"].str.casefold().eq("unknown")

    date_lookup = dim_date[["date_key", "year"]].copy()
    date_lookup["date_key"] = pd.to_numeric(date_lookup["date_key"], errors="coerce")
    date_lookup["year"] = pd.to_numeric(date_lookup["year"], errors="coerce")
    date_lookup = date_lookup.drop_duplicates("date_key")
    movies = movies.merge(date_lookup, left_on="release_date_key", right_on="date_key", how="left", validate="many_to_one").rename(columns={"year": "release_year"})
    movies["release_year"] = movies["release_year"].where(movies["release_date_key"].ne(-1) & movies["release_year"].gt(0))

    known_genres = dim_genre.loc[
        dim_genre["genre_id"].ne(-1) & dim_genre["genre_name"].notna()
        & dim_genre["genre_name"].astype(str).str.strip().ne("")
        & dim_genre["genre_name"].astype(str).str.strip().str.casefold().ne("unknown"),
        ["genre_id", "genre_name"],
    ].drop_duplicates("genre_id")
    genre_links = bridge_genre[["imdb_id", "genre_id"]].drop_duplicates(["imdb_id", "genre_id"])
    genre_links = genre_links.merge(known_genres, on="genre_id", how="inner", validate="many_to_one")
    genre_links = genre_links.loc[genre_links["imdb_id"].isin(movies["imdb_id"])]
    known_names = sorted(distributors.loc[
        distributors["distributor_key"].ne(-1) & distributors["distributor_name"].notna()
        & distributors["distributor_name"].str.casefold().ne("unknown") & distributors["distributor_name"].ne(""),
        "distributor_name",
    ].drop_duplicates().tolist())
    unknown_name = "Unknown"

    # Page-local year, distributor, and genre filters. Identifier sets preserve fact grain.
    st.header("Filters")
    st.caption("Year, selected distributors, and selected genres narrow the main comparison population. Multiple distributors or genres use any-selected matching; Unknown is selectable here for coverage analysis.")
    filter_cols = st.columns([1.2, 1.3, 1.2])
    valid_years = movies["release_year"].dropna()
    if not valid_years.empty and valid_years.min() < valid_years.max():
        year_min, year_max = int(valid_years.min()), int(valid_years.max())
        with filter_cols[0]:
            year_range = st.slider("Release year range", year_min, year_max, (year_min, year_max), key="distributor_release_year_range", help="Inclusive release years. The full range retains movies with unknown release dates.")
    else:
        year_range = None
        with filter_cols[0]:
            st.caption(f"Release year: {int(valid_years.iloc[0])}" if not valid_years.empty else "No valid release years")
    with filter_cols[1]:
        selected_distributors = st.multiselect("Distributors (include Unknown to inspect)", [*known_names, unknown_name], key="distributor_page_selection", placeholder="All distributors", help="Movies for any selected distributor are included. Unknown is a missing/unavailable category, not a company.")
    genre_names = sorted(known_genres["genre_name"].dropna().unique().tolist())
    with filter_cols[2]:
        selected_genres = st.multiselect("Genre", genre_names, key="distributor_genre_selection", placeholder="All genres", help="Movies assigned to any selected genre are included; this criterion combines with the year and distributor filters.")

    if year_range is not None and year_range != (year_min, year_max):
        year_scope = movies.loc[movies["release_year"].between(*year_range)]
    else:
        year_scope = movies
    selected_ids = set(year_scope["imdb_id"])
    if selected_distributors:
        selected_ids &= set(year_scope.loc[year_scope["distributor_name"].isin(selected_distributors), "imdb_id"])
    if selected_genres:
        genre_ids = set(known_genres.loc[known_genres["genre_name"].isin(selected_genres), "genre_id"])
        genre_movie_ids = set(genre_links.loc[genre_links["genre_id"].isin(genre_ids), "imdb_id"])
        selected_ids &= genre_movie_ids
    analysis_movies = year_scope.loc[year_scope["imdb_id"].isin(selected_ids)].copy()
    scoped_count = analysis_movies["imdb_id"].nunique()
    filtered_unknown_count = int(analysis_movies["is_unknown_distributor"].sum())
    st.caption(f"Showing {scoped_count:,} of {movies['imdb_id'].nunique():,} unique movies, including {filtered_unknown_count:,} with Unknown distributor. Multiple selected genres use an any-selected match. Clear selections and restore the full year range to return to the full catalog.")
    st.caption("Financial values are recorded units; currency and inflation basis are unverified. Worldwide revenue uses BOM when available with TMDb fallback. Profit and ROI are simplified movie-level comparisons, not distributor earnings or net studio profit.")

    # Valid populations are explicit; no missing monetary value is imputed.
    analysis_movies["budget_valid"] = analysis_movies["budget"].where(analysis_movies["budget"].gt(0))
    analysis_movies["revenue_valid"] = analysis_movies["worldwide_revenue"].where(analysis_movies["worldwide_revenue"].gt(0))
    eligible_inputs = analysis_movies["budget"].gt(0) & analysis_movies["worldwide_revenue"].gt(0)
    analysis_movies["profit_valid"] = analysis_movies["profit"].where(eligible_inputs)
    analysis_movies["roi_valid"] = analysis_movies["roi_percentage"].where(eligible_inputs)
    for field, low, high in [("imdb_rating", 0, 10), ("tmdb_rating", 0, 10), ("metascore", 0, 100), ("rotten_tomatoes_score", 0, 100)]:
        analysis_movies[f"{field}_valid"] = analysis_movies[field].where(analysis_movies[field].between(low, high))

    def summarize_distributors(frame):
        if frame.empty:
            return pd.DataFrame()
        aggregations = {
            "movies": ("imdb_id", "nunique"),
            "budget_n": ("budget_valid", "count"), "total_budget": ("budget_valid", lambda s: s.sum(min_count=1)),
            "median_budget": ("budget_valid", "median"), "mean_budget": ("budget_valid", "mean"),
            "revenue_n": ("revenue_valid", "count"), "total_revenue": ("revenue_valid", lambda s: s.sum(min_count=1)),
            "median_revenue": ("revenue_valid", "median"), "mean_revenue": ("revenue_valid", "mean"),
            "profit_n": ("profit_valid", "count"), "total_profit": ("profit_valid", lambda s: s.sum(min_count=1)),
            "median_profit": ("profit_valid", "median"), "mean_profit": ("profit_valid", "mean"),
            "positive_profit_n": ("profit_valid", lambda s: int(s.gt(0).sum())),
            "negative_profit_n": ("profit_valid", lambda s: int(s.lt(0).sum())),
            "zero_profit_n": ("profit_valid", lambda s: int(s.eq(0).sum())),
            "roi_n": ("roi_valid", "count"), "median_roi": ("roi_valid", "median"), "mean_roi": ("roi_valid", "mean"),
        }
        for field in ["imdb_rating", "tmdb_rating", "metascore", "rotten_tomatoes_score"]:
            aggregations[f"{field}_n"] = (f"{field}_valid", "count")
            aggregations[f"{field}_median"] = (f"{field}_valid", "median")
            aggregations[f"{field}_mean"] = (f"{field}_valid", "mean")
        return frame.groupby("distributor_name", as_index=False).agg(**aggregations)

    distributor_summary = summarize_distributors(analysis_movies)
    if not distributor_summary.empty:
        distributor_summary["revenue_coverage"] = distributor_summary["revenue_n"] / distributor_summary["movies"]
        distributor_summary["budget_coverage"] = distributor_summary["budget_n"] / distributor_summary["movies"]
        distributor_summary["roi_coverage"] = distributor_summary["roi_n"] / distributor_summary["movies"]
    known_summary = distributor_summary.loc[distributor_summary["distributor_name"].str.casefold().ne("unknown")].copy() if not distributor_summary.empty else distributor_summary
    all_catalog_count = movies["imdb_id"].nunique()
    all_unknown_count = int(movies["is_unknown_distributor"].sum())
    all_known_count = all_catalog_count - all_unknown_count
    full_named_counts = movies.loc[~movies["is_unknown_distributor"]].groupby("distributor_name")["imdb_id"].nunique().sort_values(ascending=False)
    full_named_leader = full_named_counts.index[0] if not full_named_counts.empty else "N/A"
    full_named_leader_count = int(full_named_counts.iloc[0]) if not full_named_counts.empty else 0
    filtered_known_count = scoped_count - filtered_unknown_count
    financial_threshold = 20
    rating_threshold = 30

    # A. Executive view. Unknown is visible in coverage but excluded from leaderboards.
    st.header("Distributor Landscape")
    total_known_distributors = int(distributors.loc[distributors["distributor_key"].ne(-1) & distributors["distributor_name"].str.casefold().ne("unknown"), "distributor_name"].nunique())
    catalog_leader = known_summary.nlargest(1, "movies") if not known_summary.empty else pd.DataFrame()
    revenue_leader = known_summary.loc[known_summary["revenue_n"].ge(financial_threshold)].nlargest(1, "median_revenue") if not known_summary.empty else pd.DataFrame()
    rating_leader = known_summary.loc[known_summary["imdb_rating_n"].ge(rating_threshold)].nlargest(1, "imdb_rating_median") if not known_summary.empty else pd.DataFrame()
    enough_financial = int(known_summary["revenue_n"].ge(financial_threshold).sum()) if not known_summary.empty else 0
    overview_rows = [st.columns(3), st.columns(3), st.columns(2)]
    cards = [
        ("Known distributors", f"{total_known_distributors:,}", "Dimension members; Unknown excluded"),
        ("Known-assigned movies", f"{filtered_known_count:,}", f"of {scoped_count:,} movies in current view"),
        ("Unknown distributor", f"{all_unknown_count:,}", f"{all_unknown_count / all_catalog_count:.1%} of full catalog" if all_catalog_count else "No movies"),
        ("Largest named catalog", str(catalog_leader.iloc[0]["distributor_name"]) if not catalog_leader.empty else "N/A", f"{int(catalog_leader.iloc[0]['movies']):,} movies in current view" if not catalog_leader.empty else "No known distributor movies"),
        ("Top median revenue", str(revenue_leader.iloc[0]["distributor_name"]) if not revenue_leader.empty else "N/A", f"{revenue_leader.iloc[0]['median_revenue']:,.0f} units; n={int(revenue_leader.iloc[0]['revenue_n']):,}" if not revenue_leader.empty else f"Requires {financial_threshold} valid revenue records"),
        ("Top median IMDb", str(rating_leader.iloc[0]["distributor_name"]) if not rating_leader.empty else "N/A", f"{rating_leader.iloc[0]['imdb_rating_median']:.2f}/10; n={int(rating_leader.iloc[0]['imdb_rating_n']):,}" if not rating_leader.empty else f"Requires {rating_threshold} valid ratings"),
        ("Distributors with financial data", f"{enough_financial:,}", f"At least {financial_threshold} positive worldwide revenue observations"),
        ("Movies in view", f"{scoped_count:,}", "Unique IMDb identifiers"),
    ]
    for i, (label, value, note) in enumerate(cards):
        row_index = 0 if i < 3 else 1 if i < 6 else 2
        column_index = i if i < 3 else i - 3 if i < 6 else i - 6
        with overview_rows[row_index][column_index]:
            st.metric(label, value, help=f"Full value: {value}" if label in ["Largest named catalog", "Top median revenue", "Top median IMDb"] else None)
            st.caption(note)
    st.caption(f"Unknown is the largest distributor category in the full catalog ({all_unknown_count:,} movies); the largest named distributor is {full_named_leader} ({full_named_leader_count:,} movies). Unknown is retained for completeness reporting and is not treated as a real company.")

    # B. Catalog size among named distributors; percentages use known-assigned movies.
    st.header("Distributor Catalogs")
    if not known_summary.empty:
        catalog = known_summary.nlargest(15, "movies").sort_values("movies")
        known_scope_denominator = int(known_summary["movies"].sum())
        catalog["known_catalog_share"] = catalog["movies"] / known_scope_denominator * 100 if known_scope_denominator else 0
        fig_catalog = px.bar(catalog, x="movies", y="distributor_name", orientation="h", text="movies", custom_data=["known_catalog_share"], title="Most Represented Named Distributors", template="plotly_dark")
        fig_catalog.update_traces(textposition="outside", hovertemplate="%{y}<br>Unique movies: %{x:,}<br>Share of movies with known distributor: %{customdata[0]:.1f}%<extra></extra>")
        fig_catalog.update_layout(height=max(430, 30 * len(catalog)), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=55, t=55, b=20), xaxis_title="Unique movies", yaxis_title=None)
        st.plotly_chart(fig_catalog, width="stretch")
        st.caption(f"Known-distributor share denominator: {known_scope_denominator:,} movies assigned to a named distributor in the current filtered view. Unknown is reported separately below.")
    else:
        st.info("No known distributor movies match the current filters.")
    st.divider()

    # C. Catalog-scale revenue and typical per-movie revenue answer different questions.
    st.header("Worldwide Revenue Performance")
    revenue_compare = known_summary.loc[known_summary["revenue_n"].ge(financial_threshold)].copy() if not known_summary.empty else pd.DataFrame()
    st.caption(f"Comparisons require at least {financial_threshold} movies with positive recorded worldwide revenue per distributor. Total revenue reflects catalog scale; median revenue reflects the typical movie in that distributor group.")
    if not revenue_compare.empty:
        revenue_cols = st.columns(2)
        for column, metric, title, axis in [
            (revenue_cols[0], "total_revenue", "Total Recorded Worldwide Revenue", "Total recorded financial units"),
            (revenue_cols[1], "median_revenue", "Median Recorded Revenue per Movie", "Median recorded financial units per movie"),
        ]:
            with column:
                rows = revenue_compare.nlargest(15, metric).sort_values(metric)
                fig_revenue = px.bar(rows, x=metric, y="distributor_name", orientation="h", custom_data=["revenue_n", "movies"], title=title, template="plotly_dark")
                fig_revenue.update_traces(hovertemplate="%{y}<br>Value: %{x:,.0f} recorded units<br>Movies with revenue: %{customdata[0]:,}<br>Catalog movies: %{customdata[1]:,}<extra></extra>")
                fig_revenue.update_layout(height=max(410, 27 * len(rows)), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=15, r=25, t=55, b=20), xaxis_title=axis, yaxis_title=None)
                st.plotly_chart(fig_revenue, width="stretch")
    else:
        st.info(f"No distributor has {financial_threshold} valid revenue observations in this view.")

    financial_metric_options = {
        "Median budget": ("median_budget", "budget_n", "Recorded financial units"),
        "Total recorded profit": ("total_profit", "profit_n", "Recorded financial units"),
        "Median recorded profit": ("median_profit", "profit_n", "Recorded financial units"),
        "Median ROI": ("median_roi", "roi_n", "Percent"),
    }
    metric_label = st.selectbox("Additional distributor comparison", list(financial_metric_options), key="distributor_financial_metric", help="Changes the metric shown in the distributor comparison chart immediately below.")
    selected_metric, sample_column, metric_unit = financial_metric_options[metric_label]
    metric_min_sample = financial_threshold
    metric_rows = known_summary.loc[known_summary[sample_column].ge(metric_min_sample) & known_summary[selected_metric].notna()].nlargest(15, selected_metric).sort_values(selected_metric) if not known_summary.empty else pd.DataFrame()
    metric_stat_label = "Total" if selected_metric.startswith("total_") else "Median"
    if not metric_rows.empty:
        fig_metric = px.bar(metric_rows, x=selected_metric, y="distributor_name", orientation="h", custom_data=[sample_column, "movies"], title=f"{metric_label} by Distributor", template="plotly_dark")
        fig_metric.update_traces(hovertemplate=f"%{{y}}<br>{metric_stat_label}: %{{x:,.2f}}<br>Valid observations: %{{customdata[0]:,}}<br>Movies in catalog: %{{customdata[1]:,}}<extra></extra>")
        fig_metric.update_layout(height=max(420, 27 * len(metric_rows)), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=30, t=55, b=20), xaxis_title=f"{metric_label} ({metric_unit})", yaxis_title=None)
        st.plotly_chart(fig_metric, width="stretch")
    else:
        st.info(f"No {metric_label.lower()} values meet the current sample rule.")

    table_columns = ["distributor_name", "movies", "revenue_n", "revenue_coverage", "total_revenue", "median_revenue", "mean_revenue", "budget_n", "budget_coverage", "total_budget", "median_budget", "mean_budget", "profit_n", "total_profit", "median_profit", "mean_profit", "positive_profit_n", "negative_profit_n", "zero_profit_n", "roi_n", "roi_coverage", "median_roi", "mean_roi"]
    if not known_summary.empty:
        table_view = known_summary[table_columns].sort_values("movies", ascending=False).rename(columns={
            "distributor_name": "Distributor", "movies": "Movies", "revenue_n": "Revenue n", "revenue_coverage": "Revenue coverage", "total_revenue": "Total revenue (Recorded Financial Units)", "median_revenue": "Median revenue (Recorded Financial Units)", "mean_revenue": "Mean revenue (Recorded Financial Units)",
            "budget_n": "Budget n", "budget_coverage": "Budget coverage", "total_budget": "Total budget (Recorded Financial Units)", "median_budget": "Median budget (Recorded Financial Units)", "mean_budget": "Mean budget (Recorded Financial Units)", "profit_n": "Profit n", "total_profit": "Total recorded profit (Recorded Financial Units)", "median_profit": "Median recorded profit (Recorded Financial Units)", "mean_profit": "Mean recorded profit (Recorded Financial Units)",
            "positive_profit_n": "Positive profit n", "negative_profit_n": "Negative profit n", "zero_profit_n": "Zero profit n", "roi_n": "ROI n", "roi_coverage": "ROI coverage", "median_roi": "Median ROI (%)", "mean_roi": "Mean ROI (%)",
        })
        st.caption("The distributor comparison is split into focused views to keep each metric group readable. All measures retain their observation counts and use the same catalog ordering.")
        table_view_page = paginate_table_rows(table_view, "distributor_comparison_table")
        distributor_table_tabs = st.tabs(["Revenue", "Budget", "Profit", "Profit outcomes", "ROI"])
        distributor_table_specs = [
            (["Distributor", "Movies", "Revenue n", "Revenue coverage", "Total revenue (Recorded Financial Units)", "Median revenue (Recorded Financial Units)", "Mean revenue (Recorded Financial Units)"], {"Revenue coverage": "{:.1%}", "Total revenue (Recorded Financial Units)": "{:,.0f}", "Median revenue (Recorded Financial Units)": "{:,.0f}", "Mean revenue (Recorded Financial Units)": "{:,.0f}"}),
            (["Distributor", "Movies", "Budget n", "Budget coverage", "Total budget (Recorded Financial Units)", "Median budget (Recorded Financial Units)", "Mean budget (Recorded Financial Units)"], {"Budget coverage": "{:.1%}", "Total budget (Recorded Financial Units)": "{:,.0f}", "Median budget (Recorded Financial Units)": "{:,.0f}", "Mean budget (Recorded Financial Units)": "{:,.0f}"}),
            (["Distributor", "Movies", "Profit n", "Total recorded profit (Recorded Financial Units)", "Median recorded profit (Recorded Financial Units)", "Mean recorded profit (Recorded Financial Units)"], {"Total recorded profit (Recorded Financial Units)": "{:,.0f}", "Median recorded profit (Recorded Financial Units)": "{:,.0f}", "Mean recorded profit (Recorded Financial Units)": "{:,.0f}"}),
            (["Distributor", "Movies", "Positive profit n", "Negative profit n", "Zero profit n"], {}),
            (["Distributor", "Movies", "ROI n", "ROI coverage", "Median ROI (%)", "Mean ROI (%)"], {"ROI coverage": "{:.1%}", "Median ROI (%)": "{:,.1f}%", "Mean ROI (%)": "{:,.1f}%"}),
        ]
        for tab, (columns, formats) in zip(distributor_table_tabs, distributor_table_specs):
            with tab:
                st.dataframe(table_view_page[columns].style.format(formats, na_rep="-"), width="stretch", hide_index=True)
    st.caption("Profit sums and medians use stored movie-level Revenue minus Budget where both inputs are positive. They are not distributor revenue or net studio profit. ROI is a median/mean of existing individual movie ROI values; no aggregate ROI is calculated.")
    st.divider()

    # D. Movie-level profit and ROI outcomes among known distributor portfolios.
    st.header("Recorded Profit and ROI")
    known_movies = analysis_movies.loc[~analysis_movies["is_unknown_distributor"]].copy()
    known_profit = known_movies.loc[known_movies["profit_valid"].notna(), "profit_valid"]
    known_roi = known_movies.loc[known_movies["roi_valid"].notna(), "roi_valid"]
    outcome_cols = st.columns(4)
    profit_pos_n, profit_neg_n, profit_zero_n = int(known_profit.gt(0).sum()), int(known_profit.lt(0).sum()), int(known_profit.eq(0).sum())
    median_roi_display, median_roi_exact = format_kpi_value(known_roi.median() if not known_roi.empty else None, suffix="%", exact_suffix="%", decimals=1)
    mean_roi_display, mean_roi_exact = format_kpi_value(known_roi.mean() if not known_roi.empty else None, suffix="%", exact_suffix="%", decimals=1)
    known_roi_positive, known_roi_negative = int(known_roi.gt(0).sum()), int(known_roi.lt(0).sum())
    outcome_cards = [
        ("Valid recorded profit", f"{len(known_profit):,}", "Requires positive budget and revenue", None),
        ("Profit outcomes", " / ".join(format_kpi_value(v)[0] for v in [profit_pos_n, profit_neg_n, profit_zero_n]), f"Order: positive / negative / zero. Exact counts: {profit_pos_n:,} / {profit_neg_n:,} / {profit_zero_n:,}.", None),
        ("Median / mean ROI", f"{median_roi_display} / {mean_roi_display}", f"Median {median_roi_exact}; mean {mean_roi_exact}; n={len(known_roi):,} eligible movies", None),
        ("ROI direction counts", f"{format_kpi_value(known_roi_positive)[0]} / {format_kpi_value(known_roi_negative)[0]}", f"Positive: {known_roi_positive:,}; negative: {known_roi_negative:,}; zero ROI may also occur.", None),
    ]
    for column, (label, value, note, tooltip) in zip(outcome_cols, outcome_cards):
        with column:
            st.metric(label, value, help=tooltip)
            st.caption(note)

    roi_default = known_summary.nlargest(min(6, len(known_summary)), "movies")["distributor_name"].tolist() if not known_summary.empty else []
    roi_dist_names = st.multiselect("Distributors for ROI distribution", known_summary["distributor_name"].tolist() if not known_summary.empty else [], default=roi_default, key="distributor_roi_distribution_selection", placeholder="Select distributors", help="Controls the ROI box plot below; it does not change the page-wide filtered population.")
    roi_plot_data = known_movies.loc[known_movies["distributor_name"].isin(roi_dist_names) & known_movies["roi_valid"].notna(), ["distributor_name", "roi_valid", "budget", "imdb_id"]].copy()
    if not roi_plot_data.empty:
        roi_max_display = float(roi_plot_data["roi_valid"].quantile(0.99))
        roi_min_display = float(roi_plot_data["roi_valid"].min())
        roi_above_display = int(roi_plot_data["roi_valid"].gt(roi_max_display).sum())
        if roi_max_display > roi_min_display:
            fig_roi = px.box(roi_plot_data, x="distributor_name", y="roi_valid", points="outliers", custom_data=["imdb_id", "budget"], title="Movie ROI Distribution by Selected Distributor", template="plotly_dark")
            fig_roi.update_traces(hovertemplate="%{x}<br>ROI: %{y:,.2f}%<br>IMDb ID: %{customdata[0]}<br>Budget: %{customdata[1]:,.0f} recorded units<extra></extra>")
            fig_roi.update_layout(height=470, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=55, b=20), yaxis_title="Recorded ROI (%) - visualization range through Q99", xaxis_title="Distributor")
            fig_roi.update_yaxes(range=[roi_min_display, roi_max_display])
            st.plotly_chart(fig_roi, width="stretch")
            st.caption(f"Box-plot axis ends at Q99 ({roi_max_display:,.1f}%); {roi_above_display:,} higher ROI observations are outside the displayed range. Full ROI values, including those extremes, are used in all statistics. Very small budgets can produce extreme ROI.")
        else:
            st.info("Selected distributors have no ROI range to plot.")
    else:
        st.info("Select at least one distributor with eligible ROI observations.")

    # Scatter selection is independent of the general distributor filter.
    st.header("Movie Budget vs Worldwide Revenue")
    scatter_default = known_summary.nlargest(min(6, len(known_summary)), "movies")["distributor_name"].tolist() if not known_summary.empty else []
    scatter_dist_names = st.multiselect("Distributors in movie comparison", known_summary["distributor_name"].tolist() if not known_summary.empty else [], default=scatter_default, key="distributor_budget_revenue_selection", placeholder="Select distributors", help="Controls only the movie-level budget-versus-revenue scatter plot below.")
    scatter_data = known_movies.loc[
        known_movies["distributor_name"].isin(scatter_dist_names)
        & known_movies["budget"].gt(0) & known_movies["worldwide_revenue"].gt(0),
        ["imdb_id", "title", "distributor_name", "release_year", "budget", "worldwide_revenue", "profit", "roi_percentage"],
    ].copy()
    if not scatter_data.empty:
        scatter_data["Revenue comparison"] = scatter_data["worldwide_revenue"].gt(scatter_data["budget"]).map({True: "Revenue above budget", False: "Revenue at or below budget"})
        scatter_data["Release year"] = scatter_data["release_year"].map(lambda value: str(int(value)) if pd.notna(value) else "Unknown")
        fig_scatter = px.scatter(scatter_data, x="budget", y="worldwide_revenue", color="distributor_name", symbol="Revenue comparison", hover_name="title", custom_data=["imdb_id", "Release year", "distributor_name", "profit", "roi_percentage"], log_x=True, log_y=True, opacity=0.48, template="plotly_dark")
        min_equal = min(scatter_data["budget"].min(), scatter_data["worldwide_revenue"].min())
        max_equal = max(scatter_data["budget"].max(), scatter_data["worldwide_revenue"].max())
        fig_scatter.add_shape(type="line", x0=min_equal, y0=min_equal, x1=max_equal, y1=max_equal, line=dict(color="white", width=1, dash="dash"))
        fig_scatter.update_traces(hovertemplate="%{hovertext}<br>Distributor: %{customdata[2]}<br>IMDb ID: %{customdata[0]}<br>Release year: %{customdata[1]}<br>Budget: %{x:,.0f} recorded units<br>Worldwide revenue: %{y:,.0f} recorded units<br>Profit: %{customdata[3]:,.0f}<br>ROI: %{customdata[4]:,.2f}%<extra></extra>")
        fig_scatter.update_layout(height=540, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=20, b=20), xaxis_title="Recorded budget (log scale; financial units)", yaxis_title="Recorded worldwide revenue (log scale; financial units)")
        st.plotly_chart(fig_scatter, width="stretch")
        st.caption(f"One point per movie; {len(scatter_data):,} movies with positive budget and revenue. The dashed line means revenue equals budget, not studio break-even. Values are not currency-normalized.")
    else:
        st.info("No selected distributors have movies with both positive budget and worldwide revenue.")
    st.divider()

    # E. Ratings remain separate by source and scale.
    st.header("Ratings and Audience Performance")
    rating_fields = [
        ("imdb_rating", "IMDb", 0, 10), ("tmdb_rating", "TMDb", 0, 10),
        ("metascore", "Metascore", 0, 100), ("rotten_tomatoes_score", "Rotten Tomatoes", 0, 100),
    ]
    if not known_summary.empty:
        rating_tabs = st.tabs(["IMDb", "TMDb", "Metascore", "Rotten Tomatoes"])
        for tab, (field, label, low, high) in zip(rating_tabs, rating_fields):
            with tab:
                count_field = f"{field}_n"
                median_field = f"{field}_median"
                ranked = known_summary.loc[known_summary[count_field].ge(rating_threshold)].nlargest(15, median_field).sort_values(median_field)
                if ranked.empty:
                    st.info(f"No distributor has {rating_threshold} valid {label} scores in this view.")
                else:
                    fig_rating = px.bar(ranked, x=median_field, y="distributor_name", orientation="h", custom_data=[count_field, "movies"], title=f"Top Distributors by Median {label} (minimum {rating_threshold} observations)", template="plotly_dark")
                    fig_rating.update_traces(hovertemplate="%{y}<br>Median: %{x:.2f}<br>Valid ratings: %{customdata[0]:,}<br>Movies in catalog: %{customdata[1]:,}<extra></extra>")
                    fig_rating.update_layout(height=max(420, 28 * len(ranked)), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=25, t=55, b=20), xaxis_title=f"Median {label} ({low}-{high})", yaxis_title=None)
                    st.plotly_chart(fig_rating, width="stretch")
        st.caption(f"Median is primary; rating leaderboards require at least {rating_threshold} valid observations. IMDb and TMDb are separate 0-10 scales; Metascore and Rotten Tomatoes are separate 0-100 measures. Distributor comparisons are descriptive, not causal.")
        rating_table_source = st.selectbox("Rating source for distributor detail table", [x[0] for x in rating_fields], format_func=lambda field: next(label for candidate, label, _, _ in rating_fields if candidate == field), key="distributor_rating_detail_source", help="Selects the rating metric and scale shown in the comparison table below.")
        rating_table_label = next(label for candidate, label, _, _ in rating_fields if candidate == rating_table_source)
        rating_table = known_summary[["distributor_name", "movies", f"{rating_table_source}_n", f"{rating_table_source}_median", f"{rating_table_source}_mean"]].copy()
        rating_table["Coverage"] = rating_table[f"{rating_table_source}_n"] / rating_table["movies"]
        rating_table = rating_table.rename(columns={"distributor_name": "Distributor", "movies": "Catalog movies", f"{rating_table_source}_n": "Valid observations", f"{rating_table_source}_median": f"Median {rating_table_label}", f"{rating_table_source}_mean": f"Mean {rating_table_label}"}).sort_values(f"Median {rating_table_label}", ascending=False)
        st.dataframe(rating_table.style.format({f"Median {rating_table_label}": "{:,.2f}", f"Mean {rating_table_label}": "{:,.2f}", "Coverage": "{:.1%}"}, na_rep="-"), width="stretch", hide_index=True)
        rating_dist_source = st.selectbox("Rating distribution source", [x[0] for x in rating_fields], format_func=lambda field: next(label for candidate, label, _, _ in rating_fields if candidate == field), key="distributor_rating_source", help="Selects the provider and score scale used in the rating distribution below.")
        rating_low, rating_high = next((low, high) for field, _, low, high in rating_fields if field == rating_dist_source)
        rating_dist_names = st.multiselect("Distributors for rating distributions", known_summary["distributor_name"].tolist(), default=known_summary.nlargest(min(6, len(known_summary)), "movies")["distributor_name"].tolist(), key="distributor_rating_distribution_selection", placeholder="Select distributors", help="Controls only the rating distribution chart below.")
        rating_rows = known_movies.loc[known_movies["distributor_name"].isin(rating_dist_names) & known_movies[rating_dist_source].between(rating_low, rating_high), ["distributor_name", rating_dist_source]]
        if not rating_rows.empty:
            fig_rating_box = px.box(rating_rows, x="distributor_name", y=rating_dist_source, points="outliers", title=f"{dict((f,l) for f,l,_,_ in rating_fields)[rating_dist_source]} Distribution by Distributor", template="plotly_dark")
            fig_rating_box.update_layout(height=450, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=55, b=20), xaxis_title="Distributor", yaxis_title=rating_dist_source)
            st.plotly_chart(fig_rating_box, width="stretch")
        else:
            st.info("No valid rating observations for the selected source and distributors.")
    else:
        st.info("No known distributor rating data is available in this filtered view.")
    st.divider()

    # F. Release-year patterns use release dates, not ETL timestamps.
    st.header("Distributor Performance Over Time")
    time_defaults = known_summary.nlargest(min(6, len(known_summary)), "movies")["distributor_name"].tolist() if not known_summary.empty else []
    time_names = st.multiselect("Distributors for time trends", known_summary["distributor_name"].tolist() if not known_summary.empty else [], default=time_defaults, key="distributor_time_selection", placeholder="Select distributors", help="Controls the release-year trend charts in this section; known distributors only.")
    dated = analysis_movies.loc[analysis_movies["release_year"].notna() & analysis_movies["distributor_name"].isin(time_names)].copy()
    if not dated.empty:
        annual = dated.groupby(["release_year", "distributor_name"], as_index=False).agg(
            movie_count=("imdb_id", "nunique"),
            revenue_n=("revenue_valid", "count"), median_revenue=("revenue_valid", "median"),
            roi_n=("roi_valid", "count"), median_roi=("roi_valid", "median"),
        ).sort_values(["distributor_name", "release_year"])
        annual["release_year"] = annual["release_year"].astype(int)
        annual["cumulative_catalog"] = annual.groupby("distributor_name")["movie_count"].cumsum()
        trend_columns = st.columns(2)
        for container, metric, title, axis, count_field in [
            (trend_columns[0], "movie_count", "Movies Released per Year", "Unique movies", None),
            (trend_columns[1], "median_revenue", "Median Recorded Worldwide Revenue by Year", "Median recorded financial units", "revenue_n"),
        ]:
            with container:
                rows = annual.loc[annual[metric].notna()]
                if rows.empty:
                    st.info(f"No {title.lower()} values in this view.")
                else:
                    custom = ["movie_count"] if count_field is None else [count_field, "movie_count"]
                    fig_trend = px.line(rows, x="release_year", y=metric, color="distributor_name", markers=True, custom_data=custom, title=title, template="plotly_dark")
                    hover_count = "Movies: %{customdata[0]:,}" if count_field is None else "Revenue observations: %{customdata[0]:,}<br>Movies released: %{customdata[1]:,}"
                    fig_trend.update_traces(hovertemplate="Year: %{x}<br>Distributor: %{fullData.name}<br>" + ("Movies: %{y:,}<br>" if count_field is None else "Median: %{y:,.0f} recorded units<br>") + hover_count + "<extra></extra>")
                    fig_trend.update_layout(height=430, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=15, r=15, t=55, b=20), xaxis_title="Release year", yaxis_title=axis)
                    st.plotly_chart(fig_trend, width="stretch")
        roi_annual = annual.loc[annual["median_roi"].notna()]
        if not roi_annual.empty:
            fig_roi_year = px.line(roi_annual, x="release_year", y="median_roi", color="distributor_name", markers=True, custom_data=["roi_n", "movie_count"], title="Median Recorded ROI by Release Year", template="plotly_dark")
            fig_roi_year.update_traces(hovertemplate="Year: %{x}<br>Median ROI: %{y:,.1f}%<br>Eligible ROI observations: %{customdata[0]:,}<br>Movies released: %{customdata[1]:,}<extra></extra>")
            fig_roi_year.update_layout(height=410, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=15, r=15, t=55, b=20), xaxis_title="Release year", yaxis_title="Median ROI (%)")
            st.plotly_chart(fig_roi_year, width="stretch")
        fig_growth = px.line(annual, x="release_year", y="cumulative_catalog", color="distributor_name", markers=True, title="Cumulative Catalog Records by Release Year", template="plotly_dark")
        fig_growth.update_layout(height=390, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=15, r=15, t=55, b=20), xaxis_title="Release year", yaxis_title="Cumulative distinct movies in selected year span")
        st.plotly_chart(fig_growth, width="stretch")
        st.caption("Unknown/invalid release dates are excluded. Yearly values describe the filtered ReelScope records only; differing financial and rating coverage is shown through observation counts.")
    elif not time_names:
        st.info("Select one or more known distributors to display release-year trends.")
    else:
        st.info("The selected distributors have no valid release-year records in the current page population.")
    st.divider()

    # G. Many-to-many genre links are deduplicated before distributor/genre grouping.
    st.header("Genre Specialization by Distributor")
    genre_movie_data = genre_links.loc[genre_links["imdb_id"].isin(analysis_movies["imdb_id"])].merge(
        analysis_movies[["imdb_id", "distributor_name", "budget_valid", "revenue_valid", "profit_valid", "roi_valid", "imdb_rating_valid"]],
        on="imdb_id", how="inner", validate="many_to_one",
    )
    known_genre_movie_data = genre_movie_data.loc[genre_movie_data["distributor_name"].str.casefold().ne("unknown")].copy()
    if not known_genre_movie_data.empty:
        heat_distributors = known_summary.nlargest(min(15, len(known_summary)), "movies")["distributor_name"].tolist()
        heat_data = known_genre_movie_data.loc[known_genre_movie_data["distributor_name"].isin(heat_distributors)]
        heat_counts = heat_data.groupby(["distributor_name", "genre_name"])["imdb_id"].nunique().unstack(fill_value=0)
        if not heat_counts.empty:
            fig_heat = px.imshow(heat_counts, aspect="auto", color_continuous_scale="Blues", labels={"x": "Genre", "y": "Distributor", "color": "Unique movies"}, title="Distributor vs Genre Catalog Counts (top 15 distributors)", template="plotly_dark")
            fig_heat.update_layout(height=max(500, 28 * len(heat_counts)), paper_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=55, b=110), xaxis_tickangle=-45)
            st.plotly_chart(fig_heat, width="stretch")

        focus_dist = st.selectbox("Distributor genre profile", known_summary["distributor_name"].tolist(), key="distributor_genre_profile", help="Selects one known distributor for the genre composition chart below.")
        focus_genres = known_genre_movie_data.loc[known_genre_movie_data["distributor_name"].eq(focus_dist)].groupby("genre_name")["imdb_id"].nunique().sort_values(ascending=False).rename("movies").reset_index()
        if not focus_genres.empty:
            catalog_n = int(analysis_movies.loc[analysis_movies["distributor_name"].eq(focus_dist), "imdb_id"].nunique())
            focus_genres["catalog_share"] = focus_genres["movies"] / catalog_n * 100 if catalog_n else 0
            fig_focus = px.bar(focus_genres.head(12).sort_values("movies"), x="movies", y="genre_name", orientation="h", text="movies", custom_data=["catalog_share"], title=f"Genre Composition: {focus_dist}", template="plotly_dark")
            fig_focus.update_traces(textposition="outside", hovertemplate="%{y}<br>Unique movies: %{x:,}<br>Share of distributor catalog: %{customdata[0]:.1f}%<extra></extra>")
            fig_focus.update_layout(height=420, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=55, t=55, b=20), xaxis_title="Unique movies assigned to genre", yaxis_title=None)
            st.plotly_chart(fig_focus, width="stretch")
            st.caption(f"Genre share denominator is {catalog_n:,} distinct movies for {focus_dist}; genre shares can total above 100% because movies can have multiple genres.")

        combo_summary = known_genre_movie_data.groupby(["distributor_name", "genre_name"], as_index=False).agg(
            movie_count=("imdb_id", "nunique"), revenue_n=("revenue_valid", "count"),
            median_revenue=("revenue_valid", "median"), imdb_n=("imdb_rating_valid", "count"),
            median_imdb=("imdb_rating_valid", "median"),
        )
        supported_combos = combo_summary.loc[combo_summary["revenue_n"].ge(10)].nlargest(15, "median_revenue").sort_values("median_revenue")
        if not supported_combos.empty:
            fig_combo = px.bar(supported_combos, x="median_revenue", y="genre_name", color="distributor_name", orientation="h", custom_data=["revenue_n", "movie_count", "median_imdb", "imdb_n"], title="Highest Median-Revenue Distributor/Genre Groups (minimum 10 revenue movies)", template="plotly_dark")
            fig_combo.update_traces(hovertemplate="Genre: %{y}<br>Distributor: %{fullData.name}<br>Median revenue: %{x:,.0f} recorded units<br>Revenue n: %{customdata[0]:,}<br>Group movies: %{customdata[1]:,}<br>Median IMDb: %{customdata[2]:.2f}; n=%{customdata[3]:,}<extra></extra>")
            fig_combo.update_layout(height=500, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=60, b=20), xaxis_title="Median recorded worldwide revenue (units)", yaxis_title="Genre")
            st.plotly_chart(fig_combo, width="stretch")
        st.caption("Each distributor/genre group counts a movie once. A movie can contribute to multiple genre groups; category values must not be summed into unique distributor revenue.")
    else:
        st.info("No known distributor/genre relationships match the current filters.")
    st.divider()

    # H. Independent known-distributor profile; year and genre filters still apply.
    st.header("Distributor Explorer")
    profile_pool = year_scope.copy()
    if selected_genres:
        profile_pool = profile_pool.loc[profile_pool["imdb_id"].isin(genre_movie_ids)]
    profile_options = sorted(profile_pool.loc[~profile_pool["is_unknown_distributor"], "distributor_name"].dropna().unique().tolist())
    if profile_options:
        profile_dist = st.selectbox("Known distributor profile", profile_options, key="distributor_explorer_selection")
        profile = profile_pool.loc[profile_pool["distributor_name"].eq(profile_dist)].copy()
        profile_ids = set(profile["imdb_id"])
        profile_genre_links = genre_links.loc[genre_links["imdb_id"].isin(profile_ids)]
        profile_genre_text = profile_genre_links.groupby("imdb_id")["genre_name"].agg(lambda values: ", ".join(sorted(set(values))))
        profile["genres"] = profile["imdb_id"].map(profile_genre_text)
        profile_years = profile["release_year"].dropna()
        profile_common_genres = profile_genre_links.groupby("genre_name")["imdb_id"].nunique().sort_values(ascending=False).head(3)
        genre_text = ", ".join(profile_common_genres.index.tolist()) if not profile_common_genres.empty else "No known genre links"
        profile_revenue = profile.loc[profile["worldwide_revenue"].gt(0), "worldwide_revenue"]
        profile_budget = profile.loc[profile["budget"].gt(0), "budget"]
        profile_eligible = profile["budget"].gt(0) & profile["worldwide_revenue"].gt(0)
        profile_profit = profile.loc[profile_eligible & profile["profit"].notna(), "profit"]
        profile_roi = profile.loc[profile_eligible & profile["roi_percentage"].notna(), "roi_percentage"]
        profile_denominator = int(profile_pool.loc[~profile_pool["is_unknown_distributor"], "imdb_id"].nunique())
        st.caption(f"{profile_dist}: {profile['imdb_id'].nunique():,} movies in the year/genre-filtered known-distributor population; {profile['imdb_id'].nunique()/profile_denominator:.1%} of that population. The distributor filter above does not change this independent profile selector.")
        overview_cols = st.columns(4)
        overview_values = [("Movies", f"{profile['imdb_id'].nunique():,}"), ("Release years", f"{int(profile_years.min())} - {int(profile_years.max())}" if not profile_years.empty else "N/A"), ("Most common genres", genre_text), ("Valid budget / revenue", f"{len(profile_budget):,} / {len(profile_revenue):,}")]
        for column, (label, value) in zip(overview_cols, overview_values):
            with column:
                st.metric(label, value)
        financial_metrics = [("Median budget", profile_budget.median(), len(profile_budget), False), ("Mean budget", profile_budget.mean(), len(profile_budget), False), ("Median revenue", profile_revenue.median(), len(profile_revenue), False), ("Mean revenue", profile_revenue.mean(), len(profile_revenue), False), ("Median profit", profile_profit.median(), len(profile_profit), False), ("Mean profit", profile_profit.mean(), len(profile_profit), False), ("Median ROI", profile_roi.median(), len(profile_roi), True)]
        metric_cols = [st.columns(4), st.columns(3)]
        for i, (label, value, n, is_percent) in enumerate(financial_metrics):
            if is_percent:
                display_value, exact_value = format_kpi_value(value, suffix="%", exact_suffix="%", decimals=1)
            else:
                display_value, exact_value = format_kpi_value(value, exact_suffix=" recorded financial units")
            with metric_cols[i // 4][i % 4 if i < 4 else i - 4]:
                st.metric(label, display_value, help=f"{exact_value}; n={n:,}")
                st.caption(f"n={n:,}")
        if not profile_profit.empty:
            st.caption(f"Profit outcomes: {int(profile_profit.gt(0).sum()):,} positive, {int(profile_profit.lt(0).sum()):,} negative, {int(profile_profit.eq(0).sum()):,} zero; eligible ROI n={len(profile_roi):,}.")
        rating_cols = st.columns(4)
        for column, (field, label, low, high) in zip(rating_cols, rating_fields):
            values = profile[field].loc[profile[field].between(low, high)]
            with column:
                st.metric(f"Median {label}", f"{values.median():,.2f}" if not values.empty else "N/A")
                st.caption(f"n={len(values):,}; scale {low}-{high}")
        sort_options = {"Recorded worldwide revenue": "worldwide_revenue", "Recorded profit": "profit", "Recorded ROI": "roi_percentage", "IMDb rating": "imdb_rating"}
        sort_label = st.selectbox("Sort catalog by", list(sort_options), key="distributor_explorer_sort", help="Sorts the selected distributor's full catalog; all rows remain available through pagination.")
        catalog = profile.sort_values(sort_options[sort_label], ascending=False, na_position="last")
        catalog_view = catalog[["title", "release_year", "genres", "budget", "worldwide_revenue", "profit", "roi_percentage", "imdb_rating", "tmdb_rating"]].rename(columns={"title": "Movie", "release_year": "Release year", "genres": "Genre(s)", "budget": "Budget (Recorded Financial Units)", "worldwide_revenue": "Worldwide revenue (Recorded Financial Units)", "profit": "Recorded profit (Recorded Financial Units)", "roi_percentage": "Recorded ROI (%)", "imdb_rating": "IMDb rating (/10)", "tmdb_rating": "TMDb rating (/10)"})
        st.caption(f"Complete filtered catalog sorted by {sort_label}; missing values remain unavailable.")
        catalog_view_page = paginate_table_rows(catalog_view, "distributor_explorer_catalog")
        catalog_primary = ["Movie", "Release year", "Genre(s)", "Worldwide revenue (Recorded Financial Units)", "IMDb rating (/10)", "TMDb rating (/10)"]
        st.dataframe(catalog_view_page[catalog_primary].style.format({"Release year": "{:.0f}", "Worldwide revenue (Recorded Financial Units)": "{:,.0f}", "IMDb rating (/10)": "{:.1f}", "TMDb rating (/10)": "{:.1f}"}, na_rep="-"), width="stretch", hide_index=True)
        with st.expander("Budget, profit, and ROI details for this page", expanded=False):
            catalog_details = ["Movie", "Release year", "Budget (Recorded Financial Units)", "Recorded profit (Recorded Financial Units)", "Recorded ROI (%)"]
            st.dataframe(catalog_view_page[catalog_details].style.format({"Release year": "{:.0f}", "Budget (Recorded Financial Units)": "{:,.0f}", "Recorded profit (Recorded Financial Units)": "{:,.0f}", "Recorded ROI (%)": "{:,.1f}%"}, na_rep="-"), width="stretch", hide_index=True)
    else:
        st.info("No known distributor matches the current year and genre filters.")
    st.divider()

    # I. Full-catalog completeness is shown independently of the page filters.
    st.header("Distributor Data Quality and Coverage")
    unknown_pct = all_unknown_count / all_catalog_count * 100 if all_catalog_count else 0.0
    quality_cols = st.columns(4)
    for column, label, value in zip(quality_cols, ["All catalog movies", "Known distributor", "Unknown distributor", "Unknown share"], [f"{all_catalog_count:,}", f"{all_known_count:,}", f"{all_unknown_count:,}", f"{unknown_pct:.1f}%"]):
        with column:
            st.metric(label, value)
    overall_catalog = movies.groupby("distributor_name")["imdb_id"].nunique()
    named_catalog = overall_catalog.loc[overall_catalog.index.astype(str).str.casefold() != "unknown"]
    st.caption(f"{int(named_catalog.eq(1).sum()):,} named distributors have one movie; {int(named_catalog.le(5).sum()):,} have five or fewer. Counts use the full Silver catalog, independent of page filters.")

    global_quality = movies.copy()
    global_quality["budget_ok"] = global_quality["budget"].gt(0)
    global_quality["revenue_ok"] = global_quality["worldwide_revenue"].gt(0)
    global_quality["eligible_inputs"] = global_quality["budget_ok"] & global_quality["revenue_ok"]
    global_quality["profit_ok"] = global_quality["eligible_inputs"] & global_quality["profit"].notna()
    global_quality["roi_ok"] = global_quality["eligible_inputs"] & global_quality["roi_percentage"].notna()
    for field, low, high in [("imdb_rating", 0, 10), ("tmdb_rating", 0, 10), ("metascore", 0, 100), ("rotten_tomatoes_score", 0, 100)]:
        global_quality[f"{field}_ok"] = global_quality[field].between(low, high)
    quality_rows = []
    coverage_fields = [("Budget", "budget_ok"), ("Worldwide revenue", "revenue_ok"), ("Profit", "profit_ok"), ("ROI", "roi_ok"), ("IMDb rating", "imdb_rating_ok"), ("TMDb rating", "tmdb_rating_ok"), ("Metascore", "metascore_ok"), ("Rotten Tomatoes", "rotten_tomatoes_score_ok")]
    for label, subset in [("Known", global_quality.loc[~global_quality["is_unknown_distributor"]]), ("Unknown", global_quality.loc[global_quality["is_unknown_distributor"]])]:
        n_movies = subset["imdb_id"].nunique()
        row = {"Distributor assignment": label, "Movies": n_movies}
        for metric, field in coverage_fields:
            n_valid = int(subset[field].sum())
            row[metric] = f"{n_valid:,} ({n_valid/n_movies:.1%})" if n_movies else "0 (N/A)"
        quality_rows.append(row)
    quality_wide = pd.DataFrame(quality_rows)
    quality_display = quality_wide.melt(id_vars=["Distributor assignment", "Movies"], var_name="Field", value_name="Available movies (coverage)")
    st.dataframe(quality_display, width="stretch", hide_index=True)

    unknown_years = global_quality.loc[global_quality["release_year"].notna()].groupby("release_year", as_index=False).agg(movies=("imdb_id", "nunique"), unknown_movies=("is_unknown_distributor", "sum"))
    if not unknown_years.empty:
        unknown_years["unknown_share"] = unknown_years["unknown_movies"] / unknown_years["movies"] * 100
        fig_unknown_year = px.line(unknown_years, x="release_year", y="unknown_share", markers=True, custom_data=["unknown_movies", "movies"], title="Unknown Distributor Share by Release Year", template="plotly_dark")
        fig_unknown_year.update_traces(hovertemplate="Release year: %{x}<br>Unknown share: %{y:.1f}%<br>Unknown movies: %{customdata[0]:,}<br>Movies in year: %{customdata[1]:,}<extra></extra>")
        fig_unknown_year.update_layout(height=380, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", margin=dict(l=20, r=20, t=55, b=20), xaxis_title="Release year (dim_date)", yaxis_title="Unknown distributor share (%)")
        st.plotly_chart(fig_unknown_year, width="stretch")
    st.info("Unknown is not a company. The Silver transformation assigns it when the BOM distributor is null/blank (including prepared placeholders) or no BOM match yields a distributor. Silver does not retain a per-movie reason code, so those causes cannot be separated for all records from this layer alone.")


# =========================================
# 10. Data Quality
# =========================================

elif selected_page == "Data Quality":

    report = data["quality_report"]
    st.caption("Current checks are calculated from cached Silver Parquet data. Stored report evidence is kept separate.")
    names = ["fact_movies","dim_date","dim_distributor","dim_genre","dim_person","dim_production_company","bridge_movie_genre","bridge_movie_company","bridge_movie_cast_crew"]
    keys = {"fact_movies":["imdb_id"],"dim_date":["date_key"],"dim_distributor":["distributor_key"],"dim_genre":["genre_id"],"dim_person":["person_id"],"dim_production_company":["company_id"],"bridge_movie_genre":["imdb_id","genre_id"],"bridge_movie_company":["imdb_id","company_id"],"bridge_movie_cast_crew":["imdb_id","person_id","role"]}
    frames = {n:data[n] for n in names}
    records = sum(len(x) for x in frames.values())
    cells = sum(x.size for x in frames.values())
    null_cells = sum(int(x.isna().sum().sum()) for x in frames.values())
    null_pct = null_cells / cells * 100 if cells else 0.0
    inventory=[]; profiles=[]; duplicate_samples={}; duplicates={}; null_keys={}
    for name, frame in frames.items():
        key=keys[name]; null_mask=frame[key].isna().any(axis=1)
        n_distinct=int(frame[key].drop_duplicates().shape[0]); duplicates[name]=len(frame)-n_distinct; null_keys[name]=int(null_mask.sum())
        duplicate_samples[name]=frame.loc[frame.duplicated(key,keep=False)].head(20)
        inventory.append({"Table":name,"Rows":len(frame),"Columns":frame.shape[1],"Key":" + ".join(key),"Distinct keys":n_distinct,"Duplicate keys":duplicates[name],"Null key rows":null_keys[name],"Exact duplicate rows":int(frame.duplicated().sum())})
        for col in frame.columns:
            s=frame[col]; nnull=int(s.isna().sum()); text_col=pd.api.types.is_object_dtype(s) or pd.api.types.is_string_dtype(s)
            empty=int(s.astype("string").str.strip().eq("").fillna(False).sum()) if text_col else 0
            placeholder=int(s.astype("string").str.strip().str.upper().isin(["N/A","NA","UNKNOWN","TBD","NONE","-"]).sum()) if text_col else 0
            profiles.append({"Table":name,"Column":col,"Type":str(s.dtype),"Rows":len(frame),"Non-null":len(frame)-nnull,"Null":nnull,"Null %":nnull/len(frame)*100 if len(frame) else 0,"Empty strings":empty,"Placeholder strings":placeholder})

    relation_rows=[]; relation_samples={}
    def check_relation(label,source,scol,target,tcol):
        values=set(target[tcol].dropna().tolist()); null_n=int(source[scol].isna().sum())
        orphan=source[scol].notna() & ~source[scol].isin(values); orphan_n=int(orphan.sum()); checked=len(source)-null_n
        relation_rows.append({"Relationship":label,"Rows checked":checked,"Null FK":null_n,"Orphans":orphan_n,"Valid":checked-orphan_n,"Coverage":(checked-orphan_n)/checked*100 if checked else None})
        relation_samples[label]=source.loc[orphan].head(20)
    check_relation("fact date → dim_date",frames["fact_movies"],"release_date_key",frames["dim_date"],"date_key")
    check_relation("fact distributor → dim_distributor",frames["fact_movies"],"distributor_key",frames["dim_distributor"],"distributor_key")
    check_relation("genre bridge → fact",frames["bridge_movie_genre"],"imdb_id",frames["fact_movies"],"imdb_id")
    check_relation("genre bridge → dim_genre",frames["bridge_movie_genre"],"genre_id",frames["dim_genre"],"genre_id")
    check_relation("company bridge → fact",frames["bridge_movie_company"],"imdb_id",frames["fact_movies"],"imdb_id")
    check_relation("company bridge → dim_company",frames["bridge_movie_company"],"company_id",frames["dim_production_company"],"company_id")
    check_relation("cast/crew bridge → fact",frames["bridge_movie_cast_crew"],"imdb_id",frames["fact_movies"],"imdb_id")
    check_relation("cast/crew bridge → dim_person",frames["bridge_movie_cast_crew"],"person_id",frames["dim_person"],"person_id")

    fact=frames["fact_movies"]
    def num(col): return pd.to_numeric(fact[col],errors="coerce")
    validity=[]
    for col,lo,hi in [("imdb_rating",0,10),("tmdb_rating",0,10),("metascore",0,100),("rotten_tomatoes_score",0,100)]:
        v=num(col); present=v.notna(); bad=present & ~v.between(lo,hi)
        validity.append({"Check":f"{col} in {lo}–{hi}","Valid":int((present&~bad).sum()),"Invalid":int(bad.sum()),"Missing":int((~present).sum()),"Invalid %":int(bad.sum())/int(present.sum())*100 if present.sum() else None})
    for col in ["imdb_votes","tmdb_votes"]:
        v=num(col); present=v.notna(); bad=present & v.lt(0)
        validity.append({"Check":f"{col} nonnegative","Valid":int((present&~bad).sum()),"Invalid":int(bad.sum()),"Missing":int((~present).sum()),"Invalid %":int(bad.sum())/int(present.sum())*100 if present.sum() else None})
    date_frame=frames["dim_date"]
    date_year=pd.to_numeric(date_frame["year"],errors="coerce")
    date_bad=int((date_year.notna() & date_year.le(0)).sum())
    date_missing=int(date_year.isna().sum())
    validity.append({"Check":"dim_date year positive","Valid":len(date_frame)-date_missing-date_bad,"Invalid":date_bad,"Missing":date_missing,"Invalid %":date_bad/(len(date_frame)-date_missing)*100 if len(date_frame)>date_missing else None})
    money={c:num(c) for c in ["budget","worldwide_revenue","profit","roi_percentage","domestic_revenue","international_revenue"]}
    for col in ["budget","worldwide_revenue","domestic_revenue","international_revenue"]:
        v=money[col]; present=v.notna(); bad=present & v.lt(0)
        validity.append({"Check":f"{col} nonnegative","Valid":int((present&~bad).sum()),"Invalid":int(bad.sum()),"Missing":int((~present).sum()),"Invalid %":int(bad.sum())/int(present.sum())*100 if present.sum() else None})
    eligible=money["budget"].gt(0)&money["worldwide_revenue"].gt(0)
    profit_expected=money["worldwide_revenue"]-money["budget"]
    roi_expected=(profit_expected/money["budget"]*100).round(2)
    profit_bad=eligible&money["profit"].notna()&money["profit"].ne(profit_expected)
    roi_bad=eligible&money["roi_percentage"].notna()&((money["roi_percentage"]-roi_expected).abs()>.011)
    profit_n=int((eligible&money["profit"].notna()).sum()); roi_n=int((eligible&money["roi_percentage"].notna()).sum())
    report_time=pd.to_datetime(report.get("generated_at_utc"),utc=True,errors="coerce")
    report_rows=report.get("table_rows",{})
    history=[{"Table":n,"Current rows":len(frames[n]),"Report rows":report_rows.get(n),"Difference":len(frames[n])-report_rows[n] if n in report_rows else None} for n in names]

    issues=[]
    def add_issue(name,severity,table,field,count,denom,explanation,impact):
        if count: issues.append({"Issue":name,"Severity":severity,"Table":table,"Field / relationship":field,"Affected":int(count),"Denominator":int(denom),"Affected %":count/denom*100 if denom else None,"Explanation":explanation,"Impact":impact})
    bad_ids=int((~fact["imdb_id"].astype("string").str.fullmatch(r"tt[0-9]+",na=False)).sum())
    add_issue("Invalid IMDb IDs","Critical","fact_movies","imdb_id",bad_ids,len(fact),"Expected observed format tt + digits.","May break source matching.")
    for n in names:
        add_issue("Duplicate declared key","Critical",n," + ".join(keys[n]),duplicates[n],len(frames[n]),"Primary/composite keys follow transformation integrity rules.","May make entities ambiguous.")
        add_issue("Null declared key","Critical",n," + ".join(keys[n]),null_keys[n],len(frames[n]),"One or more key components are null.","Prevents reliable identification.")
    for r in relation_rows:
        add_issue("Orphan foreign key","Critical",r["Relationship"],r["Relationship"],r["Orphans"],r["Rows checked"],"Foreign key has no dimension/fact member.","May hide relationships.")
    bad_ratings=sum(x["Invalid"] for x in validity if " in " in x["Check"])
    bad_votes=sum(x["Invalid"] for x in validity if "nonnegative" in x["Check"] and "votes" in x["Check"])
    bad_money=sum(x["Invalid"] for x in validity if "nonnegative" in x["Check"] and "votes" not in x["Check"])
    add_issue("Out-of-range ratings","High","fact_movies","rating fields",bad_ratings,len(fact),"Rating outside provider scale.","Can distort summaries.")
    add_issue("Negative vote counts","High","fact_movies","vote fields",bad_votes,len(fact),"Vote counts should be nonnegative.","Can distort rankings.")
    add_issue("Negative budget/revenue","High","fact_movies","financial fields",bad_money,len(fact),"Negative budget or revenue is outside usable convention.","Can distort financial analysis.")
    add_issue("Profit formula mismatch","High","fact_movies","profit",int(profit_bad.sum()),profit_n,"Compared eligible values to Revenue minus Budget.","Can affect comparisons.")
    add_issue("ROI formula mismatch","High","fact_movies","roi_percentage",int(roi_bad.sum()),roi_n,"Compared eligible values to formula rounded to two decimals.","Can affect return analysis.")
    unknown_key=set(frames["dim_distributor"].loc[frames["dim_distributor"].distributor_name.astype("string").str.casefold().eq("unknown"),"distributor_key"].dropna())
    unknown_n=int(fact.distributor_key.isin(unknown_key).sum())
    add_issue("Unknown distributor assignment","Medium","fact_movies","distributor_key",unknown_n,len(fact),"Reserved Unknown is missing/unavailable data, not a company.","Limits distributor analysis.")
    award_text=fact.awards_summary.astype("string").str.strip()
    award_present=award_text.notna()&award_text.ne("")&~award_text.str.upper().isin(["N/A","NA","UNKNOWN","TBD","-"])
    awards_missing=int((~award_present).sum())
    add_issue("Award summary unavailable","Medium","fact_movies","awards_summary",awards_missing,len(fact),"Missing summary is not confirmed zero awards.","Limits award analysis.")
    issue_frame=pd.DataFrame(issues)
    severity_rank={"Critical":0,"High":1,"Medium":2,"Low":3,"Informational":4}
    critical=sum(x["Severity"]=="Critical" for x in issues); high=sum(x["Severity"]=="High" for x in issues); medium=sum(x["Severity"]=="Medium" for x in issues)
    status="Critical" if critical else "Needs attention" if high or medium else "No critical/high/medium findings"
    status_display = "Critical" if status == "Critical" else "Attention" if status == "Needs attention" else "No major findings"

    st.header("Executive Quality Summary")
    rows=[st.columns(4),st.columns(4)]
    metrics=[("Movies",f"{fact.imdb_id.nunique():,}","Unique IMDb IDs"),("Silver tables",f"{len(frames):,}","Canonical datasets"),("Silver records",f"{sum(len(x) for x in frames.values()):,}","Rows across nine tables"),("Status",status_display,f"{len(issues):,} check types with findings"),("Null cells",f"{null_pct:.2f}%",f"{null_cells:,}/{cells:,}; null only"),("Duplicate keys",f"{sum(duplicates.values()):,}","Declared primary/composite keys"),("Relationships passing",f"{sum(r['Orphans']==0 and r['Null FK']==0 for r in relation_rows)}/{len(relation_rows)}","No null FK or orphan"),("Tables passing key checks",f"{sum(not (duplicates[n] or null_keys[n]) for n in names)}/{len(names)}","Referential checks reported separately")]
    for i,(label,value,note) in enumerate(metrics):
        with rows[i//4][i%4]:
            st.metric(label,value,help=status if label == "Status" else None);st.caption(note)
    st.caption("Status summarizes distinct configured checks, not a weighted score. Null rate is structural completeness, not an error rate.")
    st.divider()

    inventory_frame=pd.DataFrame(inventory)
    st.header("Silver Table Inventory")
    fig=px.bar(inventory_frame.sort_values("Rows"),x="Rows",y="Table",orientation="h",text="Rows",title="Current Silver Record Counts",template="plotly_dark")
    fig.update_traces(texttemplate="%{text:,.0f}",textposition="outside")
    fig.update_layout(height=430,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title="Rows",yaxis_title=None)
    st.plotly_chart(fig,width="stretch")
    st.dataframe(inventory_frame.style.format({"Rows":"{:,.0f}","Columns":"{:,.0f}","Distinct keys":"{:,.0f}","Duplicate keys":"{:,.0f}","Null key rows":"{:,.0f}","Exact duplicate rows":"{:,.0f}"}),width="stretch",hide_index=True)

    st.header("Completeness")
    completeness=pd.DataFrame(profiles)
    table_pick=st.selectbox("Inspect table columns",names,key="dq_table")
    detail=completeness.loc[completeness.Table.eq(table_pick)].sort_values(["Null %","Column"],ascending=[False,True])
    st.dataframe(detail.style.format({"Null %":"{:.1f}%"}),width="stretch",hide_index=True)
    top=completeness.nlargest(15,"Null %")
    if len(top):
        fig=px.bar(top.sort_values("Null %"),x="Null %",y="Column",color="Table",orientation="h",custom_data=["Null","Rows"],title="Columns with Highest Null Percentage",template="plotly_dark")
        fig.update_traces(hovertemplate="%{y}<br>Table %{fullData.name}<br>Null %{customdata[0]:,}/%{customdata[1]:,}<br>%{x:.1f}%<extra></extra>")
        fig.update_layout(height=450,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title="Null cells (%)",yaxis_title=None)
        st.plotly_chart(fig,width="stretch")
    pivot=completeness.pivot(index="Table",columns="Column",values="Null %")
    heat_cols=completeness.groupby("Column")["Null %"].mean().nlargest(12).index
    if len(heat_cols):
        fig=px.imshow(pivot.reindex(columns=heat_cols),aspect="auto",color_continuous_scale="Reds",labels={"x":"Column","y":"Table","color":"Null %"},title="Null-rate heatmap (top shared column names)",template="plotly_dark")
        fig.update_layout(height=420,paper_bgcolor="rgba(0,0,0,0)",margin=dict(l=20,r=20,t=55,b=95),xaxis_tickangle=-45)
        st.plotly_chart(fig,width="stretch")
    st.caption("Nulls, empty strings, and common placeholder text are counted separately. Zero is not treated as missing.")
    st.divider()

    st.header("Uniqueness and Duplicate Analysis")
    st.dataframe(inventory_frame[["Table","Key","Duplicate keys","Null key rows","Exact duplicate rows"]],width="stretch",hide_index=True)
    dup_pick=st.selectbox("Duplicate-key sample",names,key="dq_dup_table")
    if len(duplicate_samples[dup_pick]):
        st.caption("Showing up to 20 rows with repeated declared keys.")
        duplicate_sample = duplicate_samples[dup_pick]
        st.dataframe(duplicate_sample[keys[dup_pick]],width="stretch",hide_index=True)
        with st.expander("Full sampled duplicate records", expanded=False):
            st.dataframe(duplicate_sample,width="stretch",hide_index=True)
    else: st.success("No duplicate declared keys for selected table.")

    st.header("Referential Integrity")
    rel_frame=pd.DataFrame(relation_rows)
    fig=px.bar(rel_frame,x="Relationship",y="Orphans",title="Orphan Rows by Relationship",template="plotly_dark")
    fig.update_layout(height=440,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_tickangle=-35,yaxis_title="Orphan rows")
    st.plotly_chart(fig,width="stretch")
    st.dataframe(rel_frame.style.format({"Coverage":"{:.2f}%","Rows checked":"{:,.0f}","Null FK":"{:,.0f}","Orphans":"{:,.0f}","Valid":"{:,.0f}"}),width="stretch",hide_index=True)
    rel_pick=st.selectbox("Inspect orphan sample",list(relation_samples),key="dq_relation")
    if len(relation_samples[rel_pick]):
        orphan_sample = relation_samples[rel_pick]
        relationship_keys = [c for c in ["imdb_id","release_date_key","distributor_key","genre_id","company_id","person_id","role"] if c in orphan_sample.columns]
        st.caption("Showing up to 20 sampled orphan rows. The summary shows identifiers and relationship keys; full sampled rows remain available below.")
        st.dataframe(orphan_sample[relationship_keys],width="stretch",hide_index=True)
        with st.expander("Full sampled orphan records", expanded=False):
            st.dataframe(orphan_sample,width="stretch",hide_index=True)
    else: st.success("No orphan records for this relationship.")

    st.header("Validity and Cross-field Consistency")
    validity_frame=pd.DataFrame(validity)
    st.dataframe(validity_frame.style.format({"Invalid %":"{:.2f}%"}),width="stretch",hide_index=True)
    invalid_samples={}
    for col,lo,hi in [("imdb_rating",0,10),("tmdb_rating",0,10),("metascore",0,100),("rotten_tomatoes_score",0,100)]:
        v=num(col); invalid_samples[f"{col} outside {lo}?{hi}"]=fact.loc[v.notna()&~v.between(lo,hi)].head(50)
    for col in ["imdb_votes","tmdb_votes"]:
        v=num(col); invalid_samples[f"{col} negative"]=fact.loc[v.notna()&v.lt(0)].head(50)
    for col in ["budget","domestic_revenue","international_revenue","worldwide_revenue"]:
        v=money[col]; invalid_samples[f"{col} negative"]=fact.loc[v.notna()&v.lt(0)].head(50)
    invalid_samples["Profit formula mismatch"]=fact.loc[profit_bad].head(50)
    invalid_samples["ROI formula mismatch"]=fact.loc[roi_bad].head(50)
    invalid_choices=[label for label,sample in invalid_samples.items() if not sample.empty]
    if invalid_choices:
        invalid_pick=st.selectbox("Inspect invalid-value sample",invalid_choices,key="dq_invalid_sample")
        invalid_sample = invalid_samples[invalid_pick]
        invalid_focus = next((column for column in ["imdb_rating","tmdb_rating","metascore","rotten_tomatoes_score","imdb_votes","tmdb_votes","budget","domestic_revenue","international_revenue","worldwide_revenue"] if invalid_pick.startswith(column)), None)
        if invalid_pick == "Profit formula mismatch":
            invalid_focus_columns = ["budget","worldwide_revenue","profit"]
        elif invalid_pick == "ROI formula mismatch":
            invalid_focus_columns = ["budget","worldwide_revenue","roi_percentage"]
        else:
            invalid_focus_columns = [invalid_focus] if invalid_focus else []
        invalid_summary_columns = [c for c in ["imdb_id", *invalid_focus_columns] if c in invalid_sample.columns]
        st.caption("Showing up to 50 matching sample rows. The summary shows the movie identifier and checked value(s); full sampled rows remain available below.")
        st.dataframe(invalid_sample[invalid_summary_columns],width="stretch",hide_index=True)
        with st.expander("Full sampled invalid-value records", expanded=False):
            st.dataframe(invalid_sample,width="stretch",hide_index=True)
    else:
        st.success("No rows currently match the configured invalid-value and financial-consistency checks.")
    checks=pd.DataFrame([
        {"Check":"Profit equals worldwide revenue − budget","Inspected":profit_n,"Pass":profit_n-int(profit_bad.sum()),"Fail":int(profit_bad.sum()),"Severity":"High"},
        {"Check":"ROI formula rounded to two decimals","Inspected":roi_n,"Pass":roi_n-int(roi_bad.sum()),"Fail":int(roi_bad.sum()),"Severity":"High"},
        {"Check":"IMDb ID format tt + digits","Inspected":len(fact),"Pass":len(fact)-bad_ids,"Fail":bad_ids,"Severity":"Critical"},
    ])
    checks["Pass %"]=checks["Pass"]/checks["Inspected"]*100
    st.dataframe(checks.style.format({"Pass %":"{:.2f}%"}),width="stretch",hide_index=True)
    st.caption(f"Financial checks require positive budget and worldwide revenue with a stored measure (profit n={profit_n:,}; ROI n={roi_n:,}). Negative profit is valid; ROI tolerance is 0.011 points for two-decimal rounding.")
    st.divider()

    st.header("Movie Business Coverage")
    total_movies=int(fact.imdb_id.nunique())
    dist=frames["dim_distributor"]
    uk=set(dist.loc[dist.distributor_name.astype("string").str.casefold().eq("unknown"),"distributor_key"].dropna())
    unknown_n=int(fact.distributor_key.isin(uk).sum())
    coverage_cols=st.columns(2)
    with coverage_cols[0]:
        st.metric("Unknown distributor",f"{unknown_n:,}",f"{unknown_n/total_movies:.2%} of {total_movies:,}; not a company" if total_movies else "")
    unknown_date_n=int(fact["release_date_key"].eq(-1).sum())
    with coverage_cols[1]:
        st.metric("Unknown release-date key",f"{unknown_date_n:,}","Sentinel key -1; excluded from release-year analysis")
    date_years=frames["dim_date"][["date_key","year"]].drop_duplicates("date_key")
    unknown_movie_years=fact[["imdb_id","release_date_key","distributor_key"]].merge(date_years,left_on="release_date_key",right_on="date_key",how="left",validate="many_to_one")
    unknown_movie_years=unknown_movie_years.loc[unknown_movie_years["year"].notna() & unknown_movie_years["year"].gt(0)]
    unknown_by_year=unknown_movie_years.groupby("year",as_index=False).agg(movies=("imdb_id","nunique"),unknown_movies=("distributor_key",lambda s:int(s.eq(-1).sum())))
    if not unknown_by_year.empty:
        unknown_by_year["unknown_share"]=unknown_by_year["unknown_movies"]/unknown_by_year["movies"]*100
        fig=px.line(unknown_by_year,x="year",y="unknown_share",markers=True,custom_data=["unknown_movies","movies"],title="Unknown Distributor Share by Release Year",template="plotly_dark")
        fig.update_traces(hovertemplate="Release year %{x}<br>Unknown %{customdata[0]:,} / %{customdata[1]:,} movies<br>Share %{y:.1f}%<extra></extra>")
        fig.update_layout(height=350,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title="Release year",yaxis_title="Unknown distributor share (%)")
        st.plotly_chart(fig,width="stretch")
    money_cols=["budget","domestic_revenue","international_revenue","worldwide_revenue","profit","roi_percentage"]
    rating_cols=["imdb_rating","imdb_votes","tmdb_rating","tmdb_votes","metascore","rotten_tomatoes_score"]
    text=fact.awards_summary.astype("string").str.strip()
    award_present=text.notna()&text.ne("")&~text.str.upper().isin(["N/A","NA","UNKNOWN","TBD","-"])
    cover=[]
    for col in money_cols+rating_cols:
        v=pd.to_numeric(fact[col],errors="coerce")
        valid=v.gt(0) if col in ["budget","domestic_revenue","international_revenue","worldwide_revenue"] else v.notna()
        if col in ["profit","roi_percentage"]:
            valid=v.notna()&pd.to_numeric(fact.budget,errors="coerce").gt(0)&pd.to_numeric(fact.worldwide_revenue,errors="coerce").gt(0)
        n=int(valid.sum());cover.append({"Field":col,"Available / eligible":n,"Unavailable / ineligible":total_movies-n,"Coverage":n/total_movies*100 if total_movies else None})
    n=int(award_present.sum());cover.append({"Field":"Award summary","Available / eligible":n,"Unavailable / ineligible":total_movies-n,"Coverage":n/total_movies*100 if total_movies else None})
    for col,label in [("total_wins","Positive total wins"),("nominations_count","Positive nominations"),("oscar_wins","Positive Oscar wins")]:
        values=pd.to_numeric(fact[col],errors="coerce")
        count=int((award_present & values.gt(0)).sum())
        cover.append({"Field":label,"Available / eligible":count,"Unavailable / no positive parsed value":total_movies-count,"Coverage":count/total_movies*100 if total_movies else None})
    st.dataframe(pd.DataFrame(cover).style.format({"Coverage":"{:.1f}%"}),width="stretch",hide_index=True)
    zero_counts={c:int(pd.to_numeric(fact[c],errors="coerce").eq(0).sum()) for c in ["budget","domestic_revenue","international_revenue","worldwide_revenue"]}
    st.caption("Stored zero financial values (budget/domestic/international/worldwide): "+" / ".join(f"{k} {v:,}" for k,v in zero_counts.items())+". Positive-only coverage treats zero as unavailable for these measures; negative profit remains a valid outcome.")
    roi_values=pd.to_numeric(fact["roi_percentage"],errors="coerce").dropna()
    extreme_roi=int(roi_values.gt(100000).sum())
    st.caption(f"ROI outlier context: {extreme_roi:,} stored observations exceed 100,000% (diagnostic threshold only); maximum {roi_values.max():,.1f}%. Outliers are not classified as invalid automatically.")
    st.caption("Financial coverage counts positive budget/revenue; profit and ROI also require positive budget and worldwide revenue. Worldwide revenue may use BOM with TMDb fallback; currency and inflation basis are unverified. Missing award summaries are not zero wins.")
    st.divider()

    st.header("Detected Issues")
    if len(issue_frame):
        selected_severity=st.multiselect("Severity",["Critical","High","Medium","Low","Informational"],default=["Critical","High","Medium"],key="dq_severity")
        shown=issue_frame.loc[issue_frame.Severity.isin(selected_severity)].sort_values("Severity",key=lambda s:s.map(severity_rank))
        if shown.empty:
            st.info("No findings match the selected severity filters.")
        else:
            issue_summary_columns=["Issue","Severity","Table","Field / relationship","Affected","Denominator","Affected %"]
            st.dataframe(shown[issue_summary_columns].style.format({"Affected %":"{:.2f}%"}),width="stretch",hide_index=True)
            with st.expander("Issue explanations and downstream impact", expanded=False):
                issue_detail_columns=["Issue","Severity","Table","Field / relationship","Explanation","Impact"]
                st.dataframe(shown[issue_detail_columns],width="stretch",hide_index=True)
    else: st.success("No configured checks reported findings.")
    st.caption("Critical = keys, identifiers, or required links; High = invalid ranges or financial arithmetic; Medium = material coverage limits; Low = minor optional gaps; Informational = valid unusual values. Each row is one check type, avoiding per-cell issue inflation.")
    st.divider()

    st.header("Stored Report and Freshness Evidence")
    stamp=report_time.strftime("%Y-%m-%d %H:%M:%S UTC") if pd.notna(report_time) else "Unavailable"
    st.metric("Stored Silver report timestamp",stamp,"Historical transformation report, not a live ETL status")
    st.dataframe(pd.DataFrame(history),width="stretch",hide_index=True)
    if report.get("source_rows"):
        st.caption("Historical source row counts: "+", ".join(f"{k} {v:,}" for k,v in report["source_rows"].items()))
    if report.get("join_match_rates"):
        st.caption("Historical source join match rates: "+", ".join(f"{k} {v:.1%}" for k,v in report["join_match_rates"].items()))
    processed=BASE_DIR.parent/"data"/"processed"
    mtimes=[(processed/f"{n}.parquet").stat().st_mtime for n in names if (processed/f"{n}.parquet").is_file()]
    if mtimes:
        latest=pd.to_datetime(max(mtimes),unit="s",utc=True)
        st.caption(f"Latest Parquet filesystem modification: {latest.strftime('%Y-%m-%d %H:%M:%S UTC')}; this is not proof of successful ETL.")
    raw_root=BASE_DIR.parent/"data"/"raw"
    bronze_files=[p for p in raw_root.rglob("*.json") if ".tmp" not in p.name] if raw_root.exists() else []
    bronze_inventory=[]
    for path in bronze_files:
        source="TMDb" if path.name.startswith("tmdb_") else "OMDb" if path.name.startswith("omdb_") else "BOM" if path.name.startswith("bom_") else "Run metrics" if path.name=="run_metrics.json" else "Other"
        bronze_inventory.append({"Partition":path.parent.name,"Artifact":path.name,"Source / type":source,"Size MB":path.stat().st_size/1024/1024})
    if bronze_inventory:
        st.header("Retained Bronze and Extraction Evidence")
        bronze_frame = pd.DataFrame(bronze_inventory).sort_values(["Partition","Source / type","Artifact"])
        bronze_page = paginate_table_rows(bronze_frame, "dq_bronze_inventory")
        st.dataframe(bronze_page, width="stretch", hide_index=True)
        st.caption("Bronze artifacts are retained as dated incremental partitions. Their file counts cannot be summed as a current unique-source population; Silver is a consolidated snapshot.")
    run_files=sorted(raw_root.rglob("run_metrics.json"),key=lambda p:p.parent.name) if raw_root.exists() else []
    if run_files:
        latest_metrics_path=run_files[-1]
        latest_metrics=pd.read_json(latest_metrics_path,typ="series").to_dict()
        source_rows=[]
        for source,metrics in latest_metrics.get("sources",{}).items():
            failed=sum(int(metrics.get(k,0) or 0) for k in ["failed","detail_failures","discovery_failures","failed_or_deferred"])
            completed=metrics.get("completed_at_utc") or metrics.get("finished_at") or "Not recorded"
            source_rows.append({"Source":source,"Fetched":metrics.get("fetched"),"Not found":metrics.get("not_found"),"Failed / deferred":failed,"Completed at UTC":completed})
        st.caption(f"Latest retained extraction metrics: partition {latest_metrics_path.parent.name}; metrics updated {latest_metrics.get('updated_at_utc','timestamp unavailable')}. Historical artifact, not a live status.")
        st.dataframe(pd.DataFrame(source_rows),width="stretch",hide_index=True)
    st.metric("Stored transformation assertions",str(report.get("integrity_assertions","Unavailable")),"Historical report assertion; current relationships are profiled above")
    st.info("Bronze partitions and historical run metrics are available, but they are incremental and span different run dates; this page does not claim a direct per-record Bronze-to-Silver reconciliation. No retained Gold load audit artifacts were found. Live SQL Server/Gold health was not checked.")
elif selected_page == "Ratings & Awards":

    fact = data["fact_movies"].copy()
    st.caption("Explore audience and critic ratings, award-count evidence, release-year patterns, and movie profiles in the current Silver dataset.")

    rating_specs = [
        ("imdb_rating", "IMDb", 0, 10), ("tmdb_rating", "TMDb", 0, 10),
        ("metascore", "Metascore", 0, 100), ("rotten_tomatoes_score", "Rotten Tomatoes", 0, 100),
    ]
    numeric = ["imdb_rating", "imdb_votes", "tmdb_rating", "tmdb_votes", "metascore",
               "rotten_tomatoes_score", "total_wins", "nominations_count", "oscar_wins",
               "budget", "worldwide_revenue", "profit", "roi_percentage", "runtime_minutes"]
    fact = fact.loc[fact["imdb_id"].notna() & fact["imdb_id"].astype(str).str.strip().ne("")].drop_duplicates("imdb_id").copy()
    for field in numeric:
        if field in fact.columns:
            fact[field] = pd.to_numeric(fact[field], errors="coerce").replace([float("inf"), float("-inf")], float("nan"))

    dates = data["dim_date"][["date_key", "year"]].drop_duplicates("date_key").copy()
    dates["date_key"] = pd.to_numeric(dates["date_key"], errors="coerce")
    dates["year"] = pd.to_numeric(dates["year"], errors="coerce")
    movies = fact.merge(dates, left_on="release_date_key", right_on="date_key", how="left", validate="many_to_one").rename(columns={"year": "release_year"})
    movies["release_year"] = movies["release_year"].where(movies["release_date_key"].ne(-1) & movies["release_year"].gt(0))

    genres = data["dim_genre"]
    known_genres = genres.loc[genres["genre_id"].ne(-1) & genres["genre_name"].notna() &
        genres["genre_name"].astype(str).str.strip().ne("") &
        genres["genre_name"].astype(str).str.strip().str.casefold().ne("unknown"), ["genre_id", "genre_name"]].drop_duplicates("genre_id")
    genre_links = data["bridge_movie_genre"][["imdb_id", "genre_id"]].drop_duplicates(["imdb_id", "genre_id"])
    genre_links = genre_links.merge(known_genres, on="genre_id", how="inner", validate="many_to_one")
    genre_links = genre_links.loc[genre_links["imdb_id"].isin(movies["imdb_id"])]

    summary = movies["awards_summary"].astype("string").str.strip()
    movies["award_summary_present"] = summary.notna() & summary.ne("") & ~summary.str.upper().isin(["N/A", "NA", "UNKNOWN", "TBD", "-"])
    movies["award_summary_display"] = summary.where(movies["award_summary_present"])
    for field, label, low, high in rating_specs:
        movies[f"{field}_valid"] = movies[field].where(movies[field].between(low, high))
    movies["imdb_votes_valid"] = movies["imdb_votes"].where(movies["imdb_votes"].ge(0))
    movies["tmdb_votes_valid"] = movies["tmdb_votes"].where(movies["tmdb_votes"].ge(0))
    for field in ["total_wins", "nominations_count", "oscar_wins"]:
        movies[f"{field}_positive"] = movies[field].where(movies["award_summary_present"] & movies[field].gt(0))
    movies["recorded_oscar_win"] = movies["oscar_wins_positive"].notna()
    movies["budget_valid"] = movies["budget"].where(movies["budget"].gt(0))
    movies["revenue_valid"] = movies["worldwide_revenue"].where(movies["worldwide_revenue"].gt(0))

    st.header("Filters")
    st.caption("The inclusive release-year range and any-selected-genre filter combine to define the movie population used by the ratings and awards analyses below.")
    fc = st.columns([1, 1.4])
    years = movies["release_year"].dropna()
    if not years.empty and years.min() < years.max():
        year_min, year_max = int(years.min()), int(years.max())
        with fc[0]:
            year_range = st.slider("Release year range", year_min, year_max, (year_min, year_max), key="ra_years", help="Inclusive movie release years. The full range retains movies with unknown release dates.")
    else:
        year_range = None
        with fc[0]:
            st.caption("Release year range unavailable")
    genre_options = sorted(known_genres["genre_name"].dropna().unique().tolist())
    with fc[1]:
        selected_genres = st.multiselect("Genres (any selected genre)", genre_options, key="ra_genres", placeholder="All genres", help="Movies assigned to at least one selected genre are included. Genre relationships overlap, but each movie is counted once.")
    scoped = movies.loc[movies["release_year"].between(*year_range)] if year_range is not None and year_range != (year_min, year_max) else movies
    scoped_ids = set(scoped["imdb_id"])
    if selected_genres:
        gids = set(known_genres.loc[known_genres["genre_name"].isin(selected_genres), "genre_id"])
        scoped_ids &= set(genre_links.loc[genre_links["genre_id"].isin(gids), "imdb_id"])
    analysis = scoped.loc[scoped["imdb_id"].isin(scoped_ids)].copy()
    n_movies = analysis["imdb_id"].nunique()
    st.caption(f"Current population: {n_movies:,} unique movies. Genre membership overlaps; a selected movie is counted once.")
    st.divider()

    st.header("Ratings Overview")
    rating_values = {label: analysis[f"{field}_valid"].dropna() for field, label, _, _ in rating_specs}
    awards_present = int(analysis["award_summary_present"].sum())
    oscar_positive = analysis["oscar_wins_positive"].dropna()
    wins_positive = analysis["total_wins_positive"].dropna()
    nominations_positive = analysis["nominations_count_positive"].dropna()
    kpis = [
        ("Unique movies", f"{n_movies:,}", "Unique IMDb IDs"),
        ("IMDb rated", f"{len(rating_values['IMDb']):,}", f"{len(rating_values['IMDb'])/n_movies:.1%} coverage" if n_movies else "No movies"),
        ("TMDb rated", f"{len(rating_values['TMDb']):,}", f"{len(rating_values['TMDb'])/n_movies:.1%} coverage" if n_movies else "No movies"),
        ("Average IMDb", f"{rating_values['IMDb'].mean():.2f}/10" if len(rating_values["IMDb"]) else "N/A", f"n={len(rating_values['IMDb']):,}; median {rating_values['IMDb'].median():.2f}" if len(rating_values["IMDb"]) else "No scores"),
        ("Average TMDb", f"{rating_values['TMDb'].mean():.2f}/10" if len(rating_values["TMDb"]) else "N/A", f"n={len(rating_values['TMDb']):,}; median {rating_values['TMDb'].median():.2f}" if len(rating_values["TMDb"]) else "No scores"),
        ("Metascore available", f"{len(rating_values['Metascore']):,}", f"{len(rating_values['Metascore'])/n_movies:.1%} coverage" if n_movies else "No movies"),
        ("RT scores available", f"{len(rating_values['Rotten Tomatoes']):,}", f"{len(rating_values['Rotten Tomatoes'])/n_movies:.1%} coverage" if n_movies else "No movies"),
        ("Award summary present", f"{awards_present:,}", f"{awards_present/n_movies:.1%} coverage" if n_movies else "No movies"),
    ]
    card_rows = [st.columns(4), st.columns(4)]
    for i, (label, value, note) in enumerate(kpis):
        with card_rows[i // 4][i % 4]:
            st.metric(label, value)
            st.caption(note)
    award_cards = st.columns(3)
    total_parsed_wins = wins_positive.sum() if len(wins_positive) else None
    total_parsed_wins_display, total_parsed_wins_help = format_kpi_value(total_parsed_wins, decimals=0)
    for col, (label, value, note, tooltip) in zip(award_cards, [
        ("Movies with Oscar wins", f"{len(oscar_positive):,}", "Positive parsed count; not category-level records", None),
        ("Movies with parsed wins", f"{len(wins_positive):,}", "Among summary-present movies", None),
        ("Total parsed wins", total_parsed_wins_display, f"n={len(wins_positive):,}", total_parsed_wins_help),
    ]):
        with col:
            st.metric(label, value, help=tooltip)
            st.caption(note)
    st.caption("IMDb/TMDb use 0–10 scales; Metascore/Rotten Tomatoes use 0–100 scales and distinct methodologies. Transformation coalesces missing parsed win counts to zero, so zero is not treated as confirmed no-award evidence.")
    st.divider()

    st.header("Rating Distributions")
    stats = []
    for field, label, low, high in rating_specs:
        v = analysis[f"{field}_valid"].dropna()
        stats.append({"Source": label, "Scale": f"{low}–{high}", "Valid n": len(v),
            "Coverage": len(v)/n_movies if n_movies else None, "Mean": v.mean(), "Median": v.median(),
            "Minimum": v.min(), "Maximum": v.max(), "Std. dev.": v.std()})
    st.dataframe(pd.DataFrame(stats).style.format({"Coverage":"{:.1%}","Mean":"{:.2f}","Median":"{:.2f}","Minimum":"{:.2f}","Maximum":"{:.2f}","Std. dev.":"{:.2f}"}, na_rep="-"), width="stretch", hide_index=True)
    source_label = st.selectbox("Distribution source", [x[1] for x in rating_specs], key="ra_dist_source", help="Selects the provider-specific score scale used in the rating histogram below.")
    dist_field, _, lo, hi = next(x for x in rating_specs if x[1] == source_label)
    dist = analysis.loc[analysis[f"{dist_field}_valid"].notna(), dist_field]
    if not dist.empty:
        fig = px.histogram(dist, x=dist_field, nbins=24, title=f"{source_label} Rating Distribution", template="plotly_dark")
        fig.update_layout(height=390, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", xaxis_title=f"{source_label} ({lo}–{hi})", yaxis_title="Movies")
        st.plotly_chart(fig, width="stretch")
    st.header("Audience and Critic Rating Comparisons")
    paired = analysis.loc[analysis["imdb_rating_valid"].notna() & analysis["tmdb_rating_valid"].notna(),
        ["imdb_id", "title", "imdb_rating_valid", "tmdb_rating_valid"]].copy()
    paired["IMDb minus TMDb"] = paired["imdb_rating_valid"] - paired["tmdb_rating_valid"]
    if not paired.empty:
        corr = paired["imdb_rating_valid"].corr(paired["tmdb_rating_valid"]) if len(paired) >= 3 else float("nan")
        cols = st.columns(3)
        for col, label, value in zip(cols, ["Paired movies", "Median IMDb − TMDb", "Pearson correlation"],
            [f"{len(paired):,}", f"{paired['IMDb minus TMDb'].median():+.2f}", f"{corr:.3f}" if pd.notna(corr) else "N/A"]):
            with col:
                st.metric(label, value)
        fig = px.scatter(paired, x="tmdb_rating_valid", y="imdb_rating_valid", hover_name="title",
            custom_data=["imdb_id", "IMDb minus TMDb"], opacity=.45, title="IMDb vs TMDb (paired movies)", template="plotly_dark")
        low = min(paired["imdb_rating_valid"].min(), paired["tmdb_rating_valid"].min())
        high = max(paired["imdb_rating_valid"].max(), paired["tmdb_rating_valid"].max())
        fig.add_shape(type="line", x0=low, y0=low, x1=high, y1=high, line=dict(color="white", dash="dash"))
        fig.update_traces(hovertemplate="%{hovertext}<br>IMDb ID: %{customdata[0]}<br>TMDb %{x:.2f}/10<br>IMDb %{y:.2f}/10<br>IMDb − TMDb: %{customdata[1]:+.2f}<extra></extra>")
        fig.update_layout(height=470, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", xaxis_title="TMDb (/10)", yaxis_title="IMDb (/10)")
        st.plotly_chart(fig, width="stretch")
        diff = px.histogram(paired, x="IMDb minus TMDb", nbins=30, title="Paired Rating Difference (IMDb − TMDb)", template="plotly_dark")
        diff.update_layout(height=340, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", xaxis_title="IMDb minus TMDb points", yaxis_title="Movies")
        st.plotly_chart(diff, width="stretch")
        gap = pd.concat([paired.nsmallest(10, "IMDb minus TMDb"), paired.nlargest(10, "IMDb minus TMDb")])
        st.dataframe(gap[["title","imdb_id","IMDb minus TMDb","imdb_rating_valid","tmdb_rating_valid"]].rename(columns={"title":"Movie","imdb_id":"IMDb ID","imdb_rating_valid":"IMDb (/10)","tmdb_rating_valid":"TMDb (/10)"}).style.format({"IMDb minus TMDb":"{:+.2f}","IMDb (/10)":"{:.1f}","TMDb (/10)":"{:.1f}"}), width="stretch", hide_index=True)
    else:
        st.info("No paired IMDb/TMDb ratings in this filtered population.")

    critics = analysis.loc[analysis["metascore_valid"].notna() & analysis["rotten_tomatoes_score_valid"].notna(),
        ["title","imdb_id","metascore_valid","rotten_tomatoes_score_valid"]]
    if len(critics):
        cc = critics["metascore_valid"].corr(critics["rotten_tomatoes_score_valid"]) if len(critics)>=3 else float("nan")
        st.caption(f"Metascore / Rotten Tomatoes paired n={len(critics):,}; medians {critics['metascore_valid'].median():.1f} and {critics['rotten_tomatoes_score_valid'].median():.1f} on separate 0–100 measures; Pearson r={cc:.3f}." if pd.notna(cc) else f"Metascore / Rotten Tomatoes paired n={len(critics):,}; correlation unavailable.")
        fig=px.scatter(critics,x="metascore_valid",y="rotten_tomatoes_score_valid",hover_name="title",custom_data=["imdb_id"],opacity=.45,title="Metascore vs Rotten Tomatoes (methodologies differ)",template="plotly_dark")
        fig.update_traces(hovertemplate="%{hovertext}<br>IMDb ID: %{customdata[0]}<br>Metascore %{x:.1f}/100<br>Rotten Tomatoes %{y:.1f}/100<extra></extra>")
        fig.update_layout(height=420,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title="Metascore (/100)",yaxis_title="Rotten Tomatoes (/100)")
        st.plotly_chart(fig,width="stretch")
    st.divider()

    st.header("Top-Rated Movies")
    vote_threshold = st.number_input("Minimum IMDb votes (IMDb ranking only)", min_value=0, value=1000, step=100, key="ra_min_votes", help="Applied only when IMDb is selected as the ranking source.")
    rank_label = st.selectbox("Rank by rating source", [x[1] for x in rating_specs], key="ra_rank_source", help="Selects the rating scale used to create the Top 10 ranking.")
    rank_field, _, rank_lo, rank_hi = next(x for x in rating_specs if x[1] == rank_label)
    ranked = analysis.loc[analysis[f"{rank_field}_valid"].notna()].copy()
    if rank_field == "imdb_rating":
        ranked = ranked.loc[ranked["imdb_votes_valid"].ge(vote_threshold)]
    ranked = ranked.sort_values([f"{rank_field}_valid","imdb_votes_valid"],ascending=[False,False],na_position="last").head(10)
    if len(ranked):
        cols=["title","release_year","imdb_id","imdb_rating_valid","imdb_votes_valid","tmdb_rating_valid","metascore_valid","rotten_tomatoes_score_valid"]
        view=ranked[cols].rename(columns={"title":"Movie","release_year":"Release year","imdb_id":"IMDb ID","imdb_rating_valid":"IMDb (/10)","imdb_votes_valid":"IMDb votes","tmdb_rating_valid":"TMDb (/10)","metascore_valid":"Metascore (/100)","rotten_tomatoes_score_valid":"Rotten Tomatoes (/100)"})
        st.dataframe(view.style.format({"Release year":"{:.0f}","IMDb (/10)":"{:.2f}","IMDb votes":"{:,.0f}","TMDb (/10)":"{:.2f}","Metascore (/100)":"{:.1f}","Rotten Tomatoes (/100)":"{:.1f}"},na_rep="-"),width="stretch",hide_index=True)
        st.caption(f"Top 10 by {rank_label}; scale {rank_lo}–{rank_hi}. IMDb list requires at least {int(vote_threshold):,} votes.")
    else:
        st.info("No movies meet the selected ranking criteria.")
    st.divider()

    st.header("Ratings by Genre")
    links=genre_links.loc[genre_links["imdb_id"].isin(analysis["imdb_id"])].merge(
        analysis[["imdb_id","imdb_rating_valid","tmdb_rating_valid","metascore_valid","rotten_tomatoes_score_valid"]],
        on="imdb_id",how="inner",validate="many_to_one")
    genre_field=st.selectbox("Genre rating metric",[x[0] for x in rating_specs],format_func=lambda field:next(label for col,label,_,_ in rating_specs if field==col),key="ra_genre_metric",help="Selects the provider-specific metric and scale used in the genre chart and distribution.")
    genre_label=next(label for field,label,_,_ in rating_specs if field==genre_field)
    vf=f"{genre_field}_valid"
    gs=links.groupby("genre_name",as_index=False).agg(movies=("imdb_id","nunique"),rating_n=(vf,"count"),median=(vf,"median"),mean=(vf,"mean"))
    min_genre_n=30
    gs=gs.loc[gs.rating_n.ge(min_genre_n)].nlargest(15,"median").sort_values("median")
    if len(gs):
        fig=px.bar(gs,x="median",y="genre_name",orientation="h",custom_data=["rating_n","movies","mean"],title=f"Genres by Median {genre_label} (minimum {min_genre_n} ratings)",template="plotly_dark")
        fig.update_traces(hovertemplate="%{y}<br>Median %{x:.2f}<br>Mean %{customdata[2]:.2f}<br>Valid n=%{customdata[0]:,}<br>Genre movies=%{customdata[1]:,}<extra></extra>")
        fig.update_layout(height=max(400,28*len(gs)),paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title=f"Median {genre_label}",yaxis_title=None)
        st.plotly_chart(fig,width="stretch")
        top_genres=gs.nlargest(10,"rating_n").genre_name.tolist()
        gd=links.loc[links.genre_name.isin(top_genres)&links[vf].notna()]
        fig=px.box(gd,x="genre_name",y=vf,points=False,title=f"{genre_label} Distribution by Genre",template="plotly_dark")
        fig.update_layout(height=410,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title="Genre (overlapping membership)",yaxis_title=genre_label)
        st.plotly_chart(fig,width="stretch")
        st.caption("Genre links are unique movie/genre pairs; each movie contributes once within a genre. Genre membership overlaps.")
    else:
        st.info(f"No genre has {min_genre_n} valid {genre_label} scores.")
    st.header("Awards and Oscar Records")
    awards=analysis.loc[analysis["award_summary_present"]].copy()
    wins=awards["total_wins_positive"].dropna()
    nominations=awards["nominations_count_positive"].dropna()
    oscars=awards["oscar_wins_positive"].dropna()
    rank_label=st.selectbox("Award ranking metric",["Positive parsed total wins","Positive parsed nominations","Positive parsed Oscar wins"],key="ra_award_rank",help="Selects the parsed count used to order the award ranking table; wins and nominations remain distinct.")
    field={"Positive parsed total wins":"total_wins_positive","Positive parsed nominations":"nominations_count_positive","Positive parsed Oscar wins":"oscar_wins_positive"}[rank_label]
    award_rank=awards.loc[awards[field].notna()].sort_values([field,"imdb_rating_valid"],ascending=[False,False],na_position="last").head(15)
    if len(award_rank):
        cols=["title","release_year","imdb_id","total_wins_positive","nominations_count_positive","oscar_wins_positive","imdb_rating_valid","tmdb_rating_valid"]
        view=award_rank[cols].rename(columns={"title":"Movie","release_year":"Release year","imdb_id":"IMDb ID","total_wins_positive":"Positive parsed total wins","nominations_count_positive":"Positive parsed nominations","oscar_wins_positive":"Positive parsed Oscar wins","imdb_rating_valid":"IMDb (/10)","tmdb_rating_valid":"TMDb (/10)","award_summary_display":"OMDb awards summary"})
        st.dataframe(view.style.format({"Release year":"{:.0f}","Positive parsed total wins":"{:,.0f}","Positive parsed nominations":"{:,.0f}","Positive parsed Oscar wins":"{:,.0f}","IMDb (/10)":"{:.1f}","TMDb (/10)":"{:.1f}"},na_rep="-"),width="stretch",hide_index=True)
        with st.expander("Full OMDb award summaries for these ranked movies", expanded=False):
            award_summaries = award_rank[["title", "imdb_id", "award_summary_display"]].rename(columns={"title": "Movie", "imdb_id": "IMDb ID", "award_summary_display": "OMDb awards summary"})
            st.dataframe(award_summaries, width="stretch", hide_index=True)
    else:
        st.info("No positive parsed award-count records in the current population.")
    st.caption(f"Summary present {len(awards):,}/{n_movies:,}. Positive parsed wins n={len(wins):,}, sum={wins.sum():,.0f}; nominations n={len(nominations):,}, sum={nominations.sum():,.0f}; Oscar wins n={len(oscars):,}, sum={oscars.sum():,.0f}. These are summary-derived counts, not individual award records.")
    st.info("Award categories, award years, recipients, and nominee-level records are absent from the inspected Silver schema and retained OMDb Bronze files. A win count does not identify its category.")

    if len(oscars):
        oy=awards.loc[awards["oscar_wins_positive"].notna()&awards["release_year"].notna()].groupby("release_year",as_index=False).agg(movies=("imdb_id","nunique"),wins=("oscar_wins_positive","sum"))
        fig=px.bar(oy,x="release_year",y="movies",custom_data=["wins"],title="Movies with Positive Parsed Oscar Wins by Release Year",template="plotly_dark")
        fig.update_traces(hovertemplate="Movie release year (not award year): %{x}<br>Movies: %{y:,}<br>Recorded Oscar wins: %{customdata[0]:,.0f}<extra></extra>")
        fig.update_layout(height=360,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title="Release year (not award year)",yaxis_title="Movies with recorded Oscar wins")
        st.plotly_chart(fig,width="stretch")
    st.divider()

    st.header("Ratings and Recorded Awards")
    awr=awards.loc[awards["imdb_rating_valid"].notna()&awards["total_wins_positive"].notna()]
    if len(awr)>=3:
        corr=awr.imdb_rating_valid.corr(awr.total_wins_positive)
        st.caption(f"IMDb vs positive parsed wins: n={len(awr):,}, Pearson r={corr:.3f}. Descriptive association only; includes summary-present movies with a positive parsed count.")
        fig=px.scatter(awr,x="total_wins_positive",y="imdb_rating_valid",hover_name="title",custom_data=["imdb_id","awards_summary"],opacity=.5,title="IMDb Rating vs Positive Parsed Total Wins",template="plotly_dark")
        fig.update_traces(hovertemplate="%{hovertext}<br>IMDb ID %{customdata[0]}<br>Positive wins %{x:,.0f}<br>IMDb %{y:.2f}/10<br>Summary: %{customdata[1]}<extra></extra>")
        fig.update_layout(height=420,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title="Positive parsed total wins",yaxis_title="IMDb (/10)")
        st.plotly_chart(fig,width="stretch")
        win_r=awards.loc[awards.recorded_oscar_win&awards.imdb_rating_valid.notna(),"imdb_rating_valid"]
        no_win_r=awards.loc[~awards.recorded_oscar_win&awards.imdb_rating_valid.notna(),"imdb_rating_valid"]
        st.caption(f"IMDb median: positive recorded Oscar count n={len(win_r):,}, {win_r.median():.2f}; no positive Oscar count parsed among summary-present records n={len(no_win_r):,}, {no_win_r.median():.2f}. The latter is not a confirmed non-winner group.")
        box=pd.DataFrame({"Record group":["Positive parsed Oscar wins","No positive Oscar count parsed (summary present)"],"IMDb rating":[win_r,no_win_r]}).explode("IMDb rating").dropna()
        if len(box):
            fig=px.box(box,x="Record group",y="IMDb rating",points=False,title="IMDb Rating by Recorded Oscar-Count Status",template="plotly_dark")
            fig.update_layout(height=380,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title=None,yaxis_title="IMDb (/10)")
            st.plotly_chart(fig,width="stretch")
    else:
        st.info("Too few rated movies with positive parsed award counts for correlation.")

    st.header("Ratings and Awards over Release Years")
    dated=analysis.loc[analysis["release_year"].notna()]
    annual=dated.groupby("release_year",as_index=False).agg(movies=("imdb_id","nunique"),
        imdb_n=("imdb_rating_valid","count"),imdb_median=("imdb_rating_valid","median"),
        tmdb_n=("tmdb_rating_valid","count"),tmdb_median=("tmdb_rating_valid","median"),
        oscar_movies=("recorded_oscar_win","sum"))
    parts=[]
    for field,label,nfield in [("imdb_median","IMDb","imdb_n"),("tmdb_median","TMDb","tmdb_n")]:
        part=annual.loc[annual[nfield].ge(20),["release_year","movies",nfield,field]].copy()
        if len(part):
            part["Source"]=label;part["Valid n"]=part[nfield];part["Median"]=part[field]
            parts.append(part[["release_year","movies","Source","Valid n","Median"]])
    if parts:
        trend=pd.concat(parts,ignore_index=True)
        fig=px.line(trend,x="release_year",y="Median",color="Source",markers=True,custom_data=["movies","Valid n"],title="Median Rating by Release Year (minimum 20 valid scores)",template="plotly_dark")
        fig.update_traces(hovertemplate="Release year %{x}<br>%{fullData.name} median %{y:.2f}<br>Valid ratings %{customdata[1]:,}<br>Movies %{customdata[0]:,}<extra></extra>")
        fig.update_layout(height=420,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title="Movie release year",yaxis_title="Separate 0–10 rating systems")
        st.plotly_chart(fig,width="stretch")
    oscar_year=annual.loc[annual.oscar_movies.gt(0)]
    if len(oscar_year):
        fig=px.bar(oscar_year,x="release_year",y="oscar_movies",custom_data=["movies"],title="Movies with Positive Parsed Oscar Wins by Release Year",template="plotly_dark")
        fig.update_traces(hovertemplate="Release year (not award year) %{x}<br>Movies with positive Oscar count %{y:,}<br>All movies in year %{customdata[0]:,}<extra></extra>")
        fig.update_layout(height=350,paper_bgcolor="rgba(0,0,0,0)",plot_bgcolor="rgba(0,0,0,0)",xaxis_title="Movie release year, not award year",yaxis_title="Movies")
        st.plotly_chart(fig,width="stretch")
    st.caption("Trends use movie release year. No award-year field exists. Yearly rating medians require at least 20 observations and describe only the ReelScope dataset.")
    st.header("Movie Ratings & Awards Explorer")
    search=st.text_input("Search title or IMDb ID",key="ra_search")
    candidates=movies
    if search.strip():
        candidates=candidates.loc[candidates["title"].astype("string").str.contains(search.strip(),case=False,na=False,regex=False)|
            candidates["imdb_id"].astype("string").str.contains(search.strip(),case=False,na=False,regex=False)]
    candidates=candidates.sort_values("title",na_position="last").head(500)
    if len(candidates):
        movie_id=st.selectbox("Select movie (search limits options to 500)",candidates.imdb_id.tolist(),
            format_func=lambda mid:f"{candidates.loc[candidates.imdb_id.eq(mid),'title'].iloc[0]} ({mid})",key="ra_movie")
        movie=movies.loc[movies.imdb_id.eq(movie_id)].iloc[0]
        gnames=genre_links.loc[genre_links.imdb_id.eq(movie_id),"genre_name"].drop_duplicates().tolist()
        crew=data["bridge_movie_cast_crew"]
        director_links=crew.loc[crew.imdb_id.eq(movie_id)&crew.role.astype("string").str.casefold().eq("director"),["person_id"]].drop_duplicates()
        directors=director_links.merge(data["dim_person"][["person_id","person_name"]].drop_duplicates("person_id"),on="person_id",how="left",validate="many_to_one").person_name.dropna().unique().tolist()
        profile_rows=[st.columns(2),st.columns(2)]
        profile_values=[("Title",movie.title),("IMDb ID",movie_id),("Release year",str(int(movie.release_year)) if pd.notna(movie.release_year) else "Unknown"),("Genres",", ".join(gnames) if gnames else "Unavailable")]
        for i,(label,value) in enumerate(profile_values):
            with profile_rows[i//2][i%2]:
                st.metric(label,str(value),help=f"Full value: {value}" if label in ["Title","Genres"] else None)
        st.caption(f"Director(s): {', '.join(directors) if directors else 'Unavailable'} · Runtime: {movie.runtime_minutes:,.0f} minutes" if pd.notna(movie.runtime_minutes) else f"Director(s): {', '.join(directors) if directors else 'Unavailable'} · Runtime unavailable")
        cols=st.columns(4)
        for col,(field,label,lo,hi) in zip(cols,rating_specs):
            val=movie[f"{field}_valid"]
            with col: st.metric(label,f"{val:.2f}/{hi}" if pd.notna(val) else "Unavailable")
        st.caption(f"IMDb votes: {movie.imdb_votes_valid:,.0f}" if pd.notna(movie.imdb_votes_valid) else "IMDb votes unavailable")
        st.caption(f"TMDb votes: {movie.tmdb_votes_valid:,.0f}" if pd.notna(movie.tmdb_votes_valid) else "TMDb votes unavailable")
        if movie.award_summary_present:
            st.markdown("**OMDb awards summary**")
            st.write(movie.award_summary_display)
            st.caption(f"Positive parsed total wins: {movie.total_wins_positive:,.0f}" if pd.notna(movie.total_wins_positive) else "No positive parsed wins count")
            st.caption(f"Positive parsed nominations: {movie.nominations_count_positive:,.0f}" if pd.notna(movie.nominations_count_positive) else "No positive parsed nomination count")
            st.caption(f"Positive parsed Oscar wins: {movie.oscar_wins_positive:,.0f}" if pd.notna(movie.oscar_wins_positive) else "No positive parsed Oscar count")
        else:
            st.info("Award summary unavailable; this does not establish zero awards.")
        st.caption("Exact category, recipient, and award-year details unavailable in the current dataset.")
        finance=st.columns(4)
        for col,label,field in zip(finance,["Budget","Worldwide revenue","Recorded profit","Recorded ROI"],["budget","worldwide_revenue","profit","roi_percentage"]):
            val=movie[field]
            if field=="roi_percentage":
                display_value,exact_value=format_kpi_value(val,suffix="%",exact_suffix="%",decimals=1)
            else:
                display_value,exact_value=format_kpi_value(val,exact_suffix=" recorded financial units")
            with col: st.metric(label,display_value,help=exact_value)
        fields=["title","release_year","imdb_id","imdb_rating_valid","imdb_votes_valid","tmdb_rating_valid","tmdb_votes_valid","metascore_valid","rotten_tomatoes_score_valid","total_wins_positive","nominations_count_positive","oscar_wins_positive","award_summary_display"]
        labels=["Movie","Release year","IMDb ID","IMDb (/10)","IMDb votes","TMDb (/10)","TMDb votes","Metascore (/100)","Rotten Tomatoes (/100)","Positive wins","Positive nominations","Positive Oscar wins","Awards summary"]
        catalog=analysis[fields].copy().rename(columns=dict(zip(fields,labels)))
        st.caption("Catalog follows page filters; the selected movie profile searches the full Silver catalog.")
        catalog_page = paginate_table_rows(catalog, "ratings_awards_catalog")
        if catalog_page.empty:
            st.info("No movie rows remain in the current Ratings & Awards filter population.")
        else:
            ratings_catalog_fields = ["Movie", "Release year", "IMDb ID", "IMDb (/10)", "IMDb votes", "TMDb (/10)", "Metascore (/100)", "Rotten Tomatoes (/100)"]
            rating_catalog = catalog_page[ratings_catalog_fields]
            st.dataframe(rating_catalog.style.format({"Release year":"{:.0f}","IMDb (/10)":"{:.2f}","IMDb votes":"{:,.0f}","TMDb (/10)":"{:.2f}","Metascore (/100)":"{:.1f}","Rotten Tomatoes (/100)":"{:.1f}"},na_rep="-"),width="stretch",hide_index=True)
            with st.expander("Parsed award counts and TMDb vote counts for this page", expanded=False):
                award_count_fields = ["Movie", "IMDb ID", "TMDb votes", "Positive wins", "Positive nominations", "Positive Oscar wins"]
                st.dataframe(catalog_page[award_count_fields].style.format({"TMDb votes":"{:,.0f}","Positive wins":"{:,.0f}","Positive nominations":"{:,.0f}","Positive Oscar wins":"{:,.0f}"},na_rep="-"),width="stretch",hide_index=True)
            with st.expander("Full award-summary text for this page", expanded=False):
                st.dataframe(catalog_page[["Movie", "IMDb ID", "Awards summary"]],width="stretch",hide_index=True)
    else:
        st.info("No movies match the current search.")

    st.header("Ratings & Awards Data Coverage")
    coverage_fields=[("IMDb rating","imdb_rating_valid"),("IMDb votes","imdb_votes_valid"),("TMDb rating","tmdb_rating_valid"),("TMDb votes","tmdb_votes_valid"),("Metascore","metascore_valid"),("Rotten Tomatoes","rotten_tomatoes_score_valid"),("Award summary present","award_summary_present"),("Positive total wins","total_wins_positive"),("Positive nominations","nominations_count_positive"),("Positive Oscar wins","oscar_wins_positive")]
    rows=[]
    for label,field in coverage_fields:
        count=int(analysis[field].sum()) if field=="award_summary_present" else int(analysis[field].notna().sum())
        rows.append({"Field":label,"Available n":count,"Unavailable / no positive parsed value":n_movies-count,"Coverage":count/n_movies if n_movies else None})
    st.dataframe(pd.DataFrame(rows).style.format({"Coverage":"{:.1%}"},na_rep="-"),width="stretch",hide_index=True)
    ra=analysis[[f"{field}_valid" for field,_,_,_ in rating_specs]].notna()
    any_n=int(ra.any(axis=1).sum());all_n=int(ra.all(axis=1).sum())
    st.caption(f"At least one rating source: {any_n:,} ({any_n/n_movies:.1%}); all four sources: {all_n:,} ({all_n/n_movies:.1%}). Award absence is not treated as confirmed zero because transformation coalesces parsed win nulls to zero.")
elif selected_page == "Movie Explorer":

    st.caption("Discover movies through titles, people, companies, distributors, genres, award summaries, and release dates. Results use the existing Silver snapshot.")

    clear_col, search_col, type_col = st.columns([0.8, 2.4, 1.2])
    with clear_col:
        clear_clicked = st.button("Clear search & filters", key="movie_explorer_clear")
    if clear_clicked:
        for state_key in list(st.session_state.keys()):
            if state_key.startswith("movie_explorer_") and state_key != "movie_explorer_clear":
                del st.session_state[state_key]
    fact = data["fact_movies"]
    movies = fact.loc[fact["imdb_id"].notna() & fact["imdb_id"].astype("string").str.strip().ne("")].drop_duplicates("imdb_id").copy()
    dates = data["dim_date"][["date_key","full_date","year"]].drop_duplicates("date_key").copy()
    dates["year"] = pd.to_numeric(dates["year"], errors="coerce")
    dates["full_date"] = pd.to_datetime(dates["full_date"], errors="coerce")
    movies = movies.merge(dates, left_on="release_date_key", right_on="date_key", how="left", validate="many_to_one").rename(columns={"year":"release_year","full_date":"release_date"})
    movies["release_year"] = movies["release_year"].where(movies["release_date_key"].ne(-1) & movies["release_year"].gt(0))
    distributor_dim = data["dim_distributor"][["distributor_key","distributor_name"]].drop_duplicates("distributor_key")
    movies = movies.merge(distributor_dim,on="distributor_key",how="left",validate="many_to_one")
    movies["distributor_name"] = movies["distributor_name"].fillna("Unknown").astype("string").str.strip()
    movies.loc[movies["distributor_name"].eq(""),"distributor_name"] = "Unknown"

    numeric_fields=["budget","domestic_revenue","international_revenue","worldwide_revenue","profit","roi_percentage",
        "imdb_rating","imdb_votes","tmdb_rating","tmdb_votes","metascore","rotten_tomatoes_score","oscar_wins","total_wins",
        "nominations_count","runtime_minutes","popularity"]
    for col in numeric_fields:
        movies[col]=pd.to_numeric(movies[col],errors="coerce").replace([float("inf"),float("-inf")],float("nan"))

    genres=data["dim_genre"][["genre_id","genre_name"]].drop_duplicates("genre_id")
    genre_links=data["bridge_movie_genre"][["imdb_id","genre_id"]].drop_duplicates(["imdb_id","genre_id"]).merge(genres,on="genre_id",how="left",validate="many_to_one")
    genre_links=genre_links.loc[genre_links["imdb_id"].isin(movies["imdb_id"]) & genre_links["genre_name"].notna()]
    companies=data["dim_production_company"][["company_id","company_name","origin_country"]].drop_duplicates("company_id")
    company_links=data["bridge_movie_company"][["imdb_id","company_id"]].drop_duplicates(["imdb_id","company_id"]).merge(companies,on="company_id",how="left",validate="many_to_one")
    company_links=company_links.loc[company_links["imdb_id"].isin(movies["imdb_id"])]
    people=data["dim_person"][["person_id","person_name","known_for_department","gender","popularity"]].drop_duplicates("person_id")
    person_links=data["bridge_movie_cast_crew"][["imdb_id","person_id","role","character_name","billing_order"]].drop_duplicates(["imdb_id","person_id","role"])
    person_links=person_links.loc[person_links["imdb_id"].isin(movies["imdb_id"])].merge(people,on="person_id",how="left",validate="many_to_one")
    person_links["role"] = person_links["role"].astype("string").str.strip()

    def joined_values(frame, key, value):
        if frame.empty:
            return pd.Series(dtype="object")
        return frame.dropna(subset=[value]).groupby(key)[value].agg(lambda s:", ".join(dict.fromkeys(str(x).strip() for x in s if str(x).strip())))

    genre_text=joined_values(genre_links,"imdb_id","genre_name")
    company_text=joined_values(company_links,"imdb_id","company_name")
    actor_text=joined_values(person_links.loc[person_links["role"].str.casefold().eq("actor")],"imdb_id","person_name")
    director_text=joined_values(person_links.loc[person_links["role"].str.casefold().eq("director")],"imdb_id","person_name")
    movies["genres"]=movies["imdb_id"].map(genre_text)
    movies["production_companies"]=movies["imdb_id"].map(company_text)
    movies["actors"]=movies["imdb_id"].map(actor_text)
    movies["directors"]=movies["imdb_id"].map(director_text)
    summary=movies["awards_summary"].astype("string").str.strip()
    movies["award_summary_present"]=summary.notna()&summary.ne("")&~summary.str.upper().isin(["N/A","NA","UNKNOWN","TBD","-"])
    movie_ids=set(movies["imdb_id"])

    search_modes=["Movies (title / IMDb ID)","Actors","Directors","Production companies","Distributors","Genres","Awards text","Release dates / years","Language / MPAA"]
    with type_col:
        search_mode=st.selectbox("Search by",search_modes,key="movie_explorer_mode",help="Choose the entity or attribute searched by the text field.")
    with search_col:
        query=st.text_input("Search ReelScope",placeholder="Type a title, person, company, genre, award phrase, year, language, or IMDb ID...",key="movie_explorer_query",help="Search is case-insensitive and uses the selected Search by mode.")

    query_text=query.strip()
    query_lower=query_text.casefold()
    entity_profile=None
    entity_movie_ids=None
    entity_result_count=0
    entity_result_options=[]
    entity_option_map={}
    if search_mode in ["Movies (title / IMDb ID)",""]:
        if query_text:
            title_match=movies["title"].astype("string").str.contains(query_text,case=False,na=False,regex=False)
            id_match=movies["imdb_id"].astype("string").str.contains(query_text,case=False,na=False,regex=False)
            entity_movie_ids=set(movies.loc[title_match|id_match,"imdb_id"])
            entity_result_count=len(entity_movie_ids)
    elif search_mode in ["Actors","Directors"]:
        role_name="Actor" if search_mode=="Actors" else "Director"
        matches=person_links.loc[person_links["role"].str.casefold().eq(role_name.casefold()),["person_id","person_name","known_for_department","popularity"]].drop_duplicates("person_id")
        if query_text:
            matches=matches.loc[matches["person_name"].astype("string").str.contains(query_text,case=False,na=False,regex=False)]
        matches=matches.sort_values(["person_name","person_id"],na_position="last").head(100)
        entity_option_map={f"{str(r.person_name)} | ID {int(r.person_id)}":int(r.person_id) for r in matches.itertuples()}
        entity_result_options=list(entity_option_map)
        if query_text and entity_result_options:
            selected_entity_option=st.selectbox(f"Matching {role_name.lower()} profiles (up to 100)",entity_result_options,key="movie_explorer_person_match")
            entity_id=entity_option_map[selected_entity_option]
            entity_profile={"type":role_name,"id":entity_id,"label":selected_entity_option.split(" | ID ")[0]}
            entity_movie_ids=set(person_links.loc[person_links["person_id"].eq(entity_id)&person_links["role"].str.casefold().eq(role_name.casefold()),"imdb_id"])
            entity_result_count=len(entity_movie_ids)
        elif query_text:
            entity_movie_ids=set()
    elif search_mode=="Production companies":
        matches=companies.copy()
        if query_text:
            matches=matches.loc[matches["company_name"].astype("string").str.contains(query_text,case=False,na=False,regex=False)]
        matches=matches.sort_values(["company_name","company_id"],na_position="last").head(100)
        entity_option_map={f"{str(r.company_name)} | ID {int(r.company_id)}":int(r.company_id) for r in matches.itertuples()}
        entity_result_options=list(entity_option_map)
        if query_text and entity_result_options:
            selected_entity_option=st.selectbox("Matching production companies (up to 100)",entity_result_options,key="movie_explorer_company_match")
            entity_id=entity_option_map[selected_entity_option]
            row=companies.loc[companies["company_id"].eq(entity_id)].iloc[0]
            entity_profile={"type":"Production company","id":entity_id,"label":row["company_name"],"country":row["origin_country"]}
            entity_movie_ids=set(company_links.loc[company_links["company_id"].eq(entity_id),"imdb_id"])
            entity_result_count=len(entity_movie_ids)
        elif query_text:
            entity_movie_ids=set()
    elif search_mode=="Distributors":
        names=sorted(movies["distributor_name"].dropna().astype(str).unique().tolist())
        matched_names=[n for n in names if query_lower in n.casefold()] if query_text else []
        entity_result_options=matched_names[:100]
        if query_text and entity_result_options:
            selected_name=st.selectbox("Matching distributors",entity_result_options,key="movie_explorer_distributor_match")
            entity_profile={"type":"Distributor","label":selected_name,"unknown":selected_name.casefold()=="unknown"}
            entity_movie_ids=set(movies.loc[movies["distributor_name"].astype(str).eq(selected_name),"imdb_id"])
            entity_result_count=len(entity_movie_ids)
        elif query_text:
            entity_movie_ids=set()
    elif search_mode=="Genres":
        names=sorted(genres.loc[genres["genre_id"].ne(-1)&genres["genre_name"].notna()&~genres["genre_name"].astype("string").str.casefold().eq("unknown"),"genre_name"].astype(str).unique().tolist())
        matched_names=[n for n in names if query_lower in n.casefold()] if query_text else []
        entity_result_options=matched_names[:100]
        if query_text and entity_result_options:
            selected_name=st.selectbox("Matching genres",entity_result_options,key="movie_explorer_genre_match")
            genre_ids=set(genres.loc[genres["genre_name"].astype(str).eq(selected_name),"genre_id"])
            entity_profile={"type":"Genre","label":selected_name}
            entity_movie_ids=set(genre_links.loc[genre_links["genre_id"].isin(genre_ids),"imdb_id"])
            entity_result_count=len(entity_movie_ids)
        elif query_text:
            entity_movie_ids=set()
    elif search_mode=="Awards text":
        if query_text:
            award_match=movies["awards_summary"].astype("string").str.contains(query_text,case=False,na=False,regex=False)
            entity_movie_ids=set(movies.loc[award_match,"imdb_id"])
            entity_result_count=len(entity_movie_ids)
        st.caption("Award search matches the stored OMDb summary text. Parsed counters do not contain structured category, recipient, or award-year records.")
    elif search_mode=="Release dates / years":
        if query_text:
            year_match=query_text.isdigit() and len(query_text)==4
            if year_match:
                mask=movies["release_year"].eq(int(query_text))
            else:
                parsed_date=pd.to_datetime(query_text,errors="coerce")
                mask=movies["release_date"].eq(parsed_date) if pd.notna(parsed_date) else movies["release_date"].astype("string").str.contains(query_text,case=False,na=False,regex=False)
            entity_movie_ids=set(movies.loc[mask.fillna(False),"imdb_id"])
            entity_result_count=len(entity_movie_ids)
        st.caption("Date search uses the movie release date dimension; ETL and extraction timestamps are not used.")

    st.header("Search Filters")
    st.caption("These filters narrow the current search or entity match. Criteria across groups combine; multiple selected genres use an any-match rule.")
    with st.expander("Refine the current search",expanded=True):
        st.markdown("**Release period and genre**")
        year_options=movies["release_year"].dropna()
        fc1,fc2=st.columns(2)
        if not year_options.empty and year_options.min()<year_options.max():
            ylo,yhi=int(year_options.min()),int(year_options.max())
            with fc1:
                year_range=st.slider("Release year",ylo,yhi,(ylo,yhi),key="movie_explorer_year",help="Inclusive release years. The full range retains records with unknown release dates.")
        else:
            year_range=None
            with fc1: st.caption("Release year filter unavailable")
        genre_options=sorted(genres.loc[genres["genre_id"].ne(-1)&genres["genre_name"].notna()&~genres["genre_name"].astype("string").str.casefold().eq("unknown"),"genre_name"].astype(str).unique().tolist())
        with fc2:
            filter_genres=st.multiselect("Genre",genre_options,key="movie_explorer_genres",placeholder="Any genre",help="A movie matches if it has at least one selected genre.")
        st.markdown("**People and organizations**")
        fc3,fc4=st.columns(2)
        with fc3:
            distributor_query=st.text_input("Distributor contains",key="movie_explorer_distributor_filter",placeholder="Type a company name")
        with fc4:
            company_query=st.text_input("Production company contains",key="movie_explorer_company_filter",placeholder="Type a company name")
        fc5,fc6=st.columns(2)
        with fc5:
            actor_query=st.text_input("Actor contains",key="movie_explorer_actor_filter",placeholder="Type an actor name")
        with fc6:
            director_query=st.text_input("Director contains",key="movie_explorer_director_filter",placeholder="Type a director name")
        st.markdown("**Rating ranges**")
        rcols=st.columns(4)
        rating_ranges={}
        for col,label,high in [("imdb_rating","IMDb",10.0),("tmdb_rating","TMDb",10.0),("metascore","Metascore",100.0),("rotten_tomatoes_score","Rotten Tomatoes",100.0)]:
            with rcols[len(rating_ranges)]:
                rating_ranges[col]=st.slider(label,0.0,high,(0.0,high),step=0.1 if high==10 else 1.0,key=f"movie_explorer_range_{col}",help=f"Inclusive range on the {high:g}-point scale; missing scores do not match a restricted range.")
        st.markdown("**Financial thresholds and data availability**")
        fc7,fc8,fc9=st.columns(3)
        with fc7:
            min_budget=st.number_input("Minimum budget (recorded units)",min_value=0.0,value=0.0,step=1000000.0,key="movie_explorer_min_budget")
        with fc8:
            min_revenue=st.number_input("Minimum worldwide revenue (recorded units)",min_value=0.0,value=0.0,step=1000000.0,key="movie_explorer_min_revenue")
        with fc9:
            availability=st.multiselect("Require available data",["Budget","Worldwide revenue","IMDb rating","TMDb rating","Award summary"],key="movie_explorer_availability",help="Every selected field must be available; missing values are not treated as zero.")
        st.markdown("**Award evidence**")
        award_filter=st.selectbox("Award evidence",["Any","Summary available","Positive parsed wins","Positive parsed nominations","Positive parsed Oscar wins"],key="movie_explorer_award_filter",help="Uses the available summary and parsed counters; it does not provide award categories or recipient details.")

    search_ids=set(entity_movie_ids) if entity_movie_ids is not None else movie_ids.copy()
    if year_range is not None and year_range!=(ylo,yhi):
        search_ids &= set(movies.loc[movies["release_year"].between(*year_range),"imdb_id"])
    if filter_genres:
        gids=set(genres.loc[genres["genre_name"].isin(filter_genres),"genre_id"])
        search_ids &= set(genre_links.loc[genre_links["genre_id"].isin(gids),"imdb_id"])
    if distributor_query.strip():
        search_ids &= set(movies.loc[movies["distributor_name"].astype("string").str.contains(distributor_query.strip(),case=False,na=False,regex=False),"imdb_id"])
    if company_query.strip():
        search_ids &= set(company_links.loc[company_links["company_name"].astype("string").str.contains(company_query.strip(),case=False,na=False,regex=False),"imdb_id"])
    if actor_query.strip():
        search_ids &= set(person_links.loc[person_links["role"].str.casefold().eq("actor")&person_links["person_name"].astype("string").str.contains(actor_query.strip(),case=False,na=False,regex=False),"imdb_id"])
    if director_query.strip():
        search_ids &= set(person_links.loc[person_links["role"].str.casefold().eq("director")&person_links["person_name"].astype("string").str.contains(director_query.strip(),case=False,na=False,regex=False),"imdb_id"])

    if search_mode=="Language / MPAA" and query_text:
        language_match=movies["original_language"].astype("string").str.contains(query_text,case=False,na=False,regex=False)
        mpaa_match=movies["mpaa_rating"].astype("string").str.contains(query_text,case=False,na=False,regex=False)
        entity_movie_ids=set(movies.loc[language_match|mpaa_match,"imdb_id"])
        search_ids &= entity_movie_ids
    for col,(low,high) in rating_ranges.items():
        full_max=10.0 if col in ["imdb_rating","tmdb_rating"] else 100.0
        if low>0 or high<full_max:
            search_ids &= set(movies.loc[pd.to_numeric(movies[col],errors="coerce").between(low,high),"imdb_id"])
    if min_budget>0:
        search_ids &= set(movies.loc[movies["budget"].gt(0)&movies["budget"].ge(min_budget),"imdb_id"])
    if min_revenue>0:
        search_ids &= set(movies.loc[movies["worldwide_revenue"].gt(0)&movies["worldwide_revenue"].ge(min_revenue),"imdb_id"])
    availability_map={"Budget":"budget","Worldwide revenue":"worldwide_revenue","IMDb rating":"imdb_rating","TMDb rating":"tmdb_rating"}
    for label in availability:
        if label=="Award summary":
            search_ids &= set(movies.loc[movies["award_summary_present"],"imdb_id"])
        else:
            col=availability_map[label]
            search_ids &= set(movies.loc[movies[col].notna() & (movies[col].gt(0) if col in ["budget","worldwide_revenue"] else True),"imdb_id"])
    if award_filter=="Summary available":
        search_ids &= set(movies.loc[movies["award_summary_present"],"imdb_id"])
    elif award_filter=="Positive parsed wins":
        search_ids &= set(movies.loc[movies["award_summary_present"]&movies["total_wins"].gt(0),"imdb_id"])
    elif award_filter=="Positive parsed nominations":
        search_ids &= set(movies.loc[movies["award_summary_present"]&movies["nominations_count"].gt(0),"imdb_id"])
    elif award_filter=="Positive parsed Oscar wins":
        search_ids &= set(movies.loc[movies["award_summary_present"]&movies["oscar_wins"].gt(0),"imdb_id"])

    results=movies.loc[movies["imdb_id"].isin(search_ids)].copy()
    if query_text and search_mode=="Movies (title / IMDb ID)" and not results.empty:
        q=query_text.casefold()
        results["_relevance"]=(
            results["imdb_id"].astype(str).str.casefold().eq(q).astype(int)*4
            + results["title"].astype(str).str.casefold().eq(q).astype(int)*3
            + results["title"].astype(str).str.casefold().str.startswith(q).astype(int)*2
        )
    else:
        results["_relevance"]=0

    st.header("Matching Movies")
    result_count=results["imdb_id"].nunique()
    st.metric("Movies matching search and filters",f"{result_count:,}")
    st.caption("This count and release-year chart use the selected search/entity match intersected with all active filters. Movie profiles can be opened from the current result page.")
    if result_count > 0:
        result_years=results.dropna(subset=["release_year"]).groupby("release_year")["imdb_id"].nunique().reset_index(name="Movies")
        distinct_result_years=result_years["release_year"].nunique()
        if result_count == 1:
            st.info("Release-year distribution is omitted because one matching movie does not form a useful distribution.")
        elif distinct_result_years < 2:
            if distinct_result_years == 1:
                st.info("Release-year distribution is omitted because all matching movies with valid release dates share one year.")
            else:
                st.info("Release-year distribution is unavailable because matching movies have no valid release years.")
        else:
            fig_results=px.bar(result_years,x="release_year",y="Movies",title="Release-year distribution of matching movies")
            fig_results.update_layout(xaxis_title="Movie release year",yaxis_title="Unique matching movies")
            st.plotly_chart(fig_results,width="stretch")
    sort_label=st.selectbox("Sort results by",["Relevance","Release year","IMDb rating","TMDb rating","Worldwide revenue","Budget","Profit","ROI"],key="movie_explorer_sort")
    sort_columns={"Relevance":["_relevance","title"],"Release year":["release_year","title"],"IMDb rating":["imdb_rating","title"],"TMDb rating":["tmdb_rating","title"],"Worldwide revenue":["worldwide_revenue","title"],"Budget":["budget","title"],"Profit":["profit","title"],"ROI":["roi_percentage","title"]}
    ascending=sort_label=="Relevance"
    results=results.sort_values(sort_columns[sort_label],ascending=ascending,na_position="last")
    if sort_label=="Relevance":
        results=results.sort_values(["_relevance","title"],ascending=[False,True],na_position="last")
    page_size=st.selectbox("Results per page",[10,25,50,100],index=1,key="movie_explorer_page_size")
    page_count=max(1,(result_count+page_size-1)//page_size)
    if st.session_state.get("movie_explorer_page_number",1)>page_count:
        st.session_state["movie_explorer_page_number"]=page_count
    page_number=st.number_input("Result page",min_value=1,max_value=page_count,value=1,step=1,key="movie_explorer_page_number")
    start=(int(page_number)-1)*page_size
    page_results=results.iloc[start:start+page_size].copy()
    display_fields=["title","imdb_id","release_year","genres","directors","distributor_name","imdb_rating","tmdb_rating","worldwide_revenue","budget","profit","roi_percentage","awards_summary"]
    display_names={"title":"Movie","imdb_id":"IMDb ID","release_year":"Release year","genres":"Genres","directors":"Director(s)","distributor_name":"Distributor","imdb_rating":"IMDb (/10)","tmdb_rating":"TMDb (/10)","worldwide_revenue":"Worldwide revenue (recorded units)","budget":"Budget (recorded units)","profit":"Recorded profit (recorded units)","roi_percentage":"Recorded ROI (%)","awards_summary":"Award summary"}
    visible=[c for c in display_fields if c in page_results.columns]
    if not page_results.empty:
        st.caption(f"Showing result page {int(page_number):,} of {page_count:,}; the table below contains {len(page_results):,} of {result_count:,} matching movies.")
        primary_fields=["title","imdb_id","release_year","genres","distributor_name","imdb_rating","tmdb_rating","worldwide_revenue"]
        primary_fields=[field for field in primary_fields if field in visible]
        primary_results=page_results[primary_fields].rename(columns=display_names)
        st.dataframe(primary_results.style.format({"Release year":"{:.0f}","IMDb (/10)":"{:.1f}","TMDb (/10)":"{:.1f}","Worldwide revenue (recorded units)":"{:,.0f}"},na_rep="N/A"),width="stretch",hide_index=True)
        detail_fields=[field for field in visible if field not in primary_fields]
        if detail_fields:
            with st.expander("Budget, profit, ROI, and award details for this result page", expanded=False):
                detail_results=page_results[detail_fields].rename(columns=display_names)
                st.dataframe(detail_results.style.format({"Budget (recorded units)":"{:,.0f}","Recorded profit (recorded units)":"{:,.0f}","Recorded ROI (%)":"{:,.1f}%"},na_rep="N/A"),width="stretch",hide_index=True)
        id_to_title=dict(zip(movies["imdb_id"],movies["title"].astype(str)))
        selected_id=st.selectbox("Open a movie profile from this results page",page_results["imdb_id"].tolist(),format_func=lambda mid:f"{id_to_title.get(mid,'Untitled')} | {mid}",key="movie_explorer_profile_id")
    else:
        st.info("No movies match the current search and filters. Try clearing a filter or broadening the search.")
        selected_id=None

    if entity_profile:
        profile_ids=set(entity_movie_ids or set())
        entity_movies=movies.loc[movies["imdb_id"].isin(profile_ids)].drop_duplicates("imdb_id")
        st.markdown(f"### {entity_profile['type']} Profile")
        st.subheader(str(entity_profile["label"]))
        st.caption("This entity profile summarizes all associated catalog movies; the filtered matching-results list above may be narrower.")
        if entity_profile.get("unknown"):
            st.info("Unknown is a missing or unavailable distributor category, not a named company.")
        if entity_profile.get("country") and pd.notna(entity_profile["country"]):
            st.caption(f"Production company origin country: {entity_profile['country']}")
        ep1,ep2,ep3,ep4=st.columns(4)
        ep1.metric("Associated movies",f"{entity_movies['imdb_id'].nunique():,}")
        ep2.metric("Average IMDb rating",f"{entity_movies['imdb_rating'].mean():.2f}" if entity_movies["imdb_rating"].notna().any() else "N/A",help=f"{entity_movies['imdb_rating'].count():,} valid observations")
        valid_entity_revenue=entity_movies.loc[entity_movies["worldwide_revenue"].gt(0),"worldwide_revenue"]
        revenue_display,revenue_exact=format_kpi_value(valid_entity_revenue.median() if not valid_entity_revenue.empty else None,exact_suffix=" recorded financial units")
        ep3.metric("Median revenue",revenue_display,help=f"{revenue_exact}; {len(valid_entity_revenue):,} positive observations")
        year_values=entity_movies["release_year"].dropna()
        ep4.metric("Release-year span",f"{int(year_values.min())}-{int(year_values.max())}" if not year_values.empty else "N/A")
        ep5,ep6,ep7,ep8=st.columns(4)
        valid_entity_budget=entity_movies.loc[entity_movies["budget"].gt(0),"budget"]
        valid_entity_profit=entity_movies["profit"].dropna()
        valid_entity_roi=entity_movies["roi_percentage"].dropna()
        budget_display,budget_exact=format_kpi_value(valid_entity_budget.median() if not valid_entity_budget.empty else None,exact_suffix=" recorded financial units")
        profit_display,profit_exact=format_kpi_value(valid_entity_profit.median() if not valid_entity_profit.empty else None,exact_suffix=" recorded financial units")
        roi_display,roi_exact=format_kpi_value(valid_entity_roi.median() if not valid_entity_roi.empty else None,suffix="%",exact_suffix="%",decimals=1)
        ep5.metric("Median budget",budget_display,help=f"{budget_exact}; {len(valid_entity_budget):,} positive observations")
        ep6.metric("Median profit",profit_display,help=f"{profit_exact}; {len(valid_entity_profit):,} observations")
        ep7.metric("Median ROI",roi_display,help=f"{roi_exact}; {len(valid_entity_roi):,} observations")
        ep8.metric("IMDb-rated movies",f"{entity_movies['imdb_rating'].count():,}",help=f"{entity_movies['imdb_rating'].notna().mean():.1%} of this entity's associated movies" if not entity_movies.empty else "No associated movies")
        if not year_values.empty:
            year_counts=entity_movies.dropna(subset=["release_year"]).groupby("release_year")["imdb_id"].nunique().reset_index(name="Movies")
            if entity_movies["imdb_id"].nunique() < 2:
                st.info("Release-year distribution is omitted because one associated movie does not form a useful distribution.")
            elif year_counts["release_year"].nunique() < 2:
                st.info("Release-year distribution is omitted because all associated movies with valid release dates share one year.")
            else:
                fig=px.line(year_counts,x="release_year",y="Movies",markers=True,title="Associated movies by release year")
                fig.update_layout(xaxis_title="Release year",yaxis_title="Unique movies")
                st.plotly_chart(fig,use_container_width=True)
        elif not entity_movies.empty:
            st.info("Release-year distribution is unavailable because these associated movies have no valid release years.")
        if entity_profile["type"] in ["Actor","Director"]:
            st.caption(f"Role shown: {entity_profile['type']}. Cast/crew data contains the top five billed cast members and directors, not a complete cast list.")
        if entity_profile["type"] in ["Genre","Production company"]:
            st.caption("Movie relationships are many-to-many. Profile metrics use distinct movies; each movie is counted once in this profile.")
        entity_view=entity_movies.sort_values("worldwide_revenue",ascending=False,na_position="last")
        entity_cols=[c for c in ["title","imdb_id","release_year","genres","distributor_name","imdb_rating","tmdb_rating","budget","worldwide_revenue","profit","roi_percentage"] if c in entity_view]
        entity_view_page=paginate_table_rows(entity_view[entity_cols], "movie_explorer_entity_catalog")
        if entity_view_page.empty:
            st.info("No associated movie records are available for this entity.")
        else:
            entity_names={"title":"Movie","imdb_id":"IMDb ID","release_year":"Release year","genres":"Genres","distributor_name":"Distributor","imdb_rating":"IMDb (/10)","tmdb_rating":"TMDb (/10)","budget":"Budget (recorded units)","worldwide_revenue":"Worldwide revenue (recorded units)","profit":"Recorded profit (recorded units)","roi_percentage":"Recorded ROI (%)"}
            entity_primary=[c for c in ["title","imdb_id","release_year","genres","distributor_name","imdb_rating","tmdb_rating"] if c in entity_view_page]
            st.dataframe(entity_view_page[entity_primary].rename(columns=entity_names).style.format({"Release year":"{:.0f}","IMDb (/10)":"{:.1f}","TMDb (/10)":"{:.1f}"},na_rep="N/A"),width="stretch",hide_index=True)
            with st.expander("Financial details for this entity movie page", expanded=False):
                entity_financial=[c for c in ["title","imdb_id","worldwide_revenue","budget","profit","roi_percentage"] if c in entity_view_page]
                entity_details=entity_view_page[entity_financial].rename(columns=entity_names)
                st.dataframe(entity_details.style.format({"Worldwide revenue (recorded units)":"{:,.0f}","Budget (recorded units)":"{:,.0f}","Recorded profit (recorded units)":"{:,.0f}","Recorded ROI (%)":"{:,.1f}%"},na_rep="N/A"),width="stretch",hide_index=True)

    if selected_id is not None:
        movie=movies.loc[movies["imdb_id"].eq(selected_id)].iloc[0]
        st.header("Movie Profile")
        st.subheader(str(movie["title"]) if pd.notna(movie["title"]) else "Untitled movie")
        st.caption(f"IMDb ID: {movie['imdb_id']}")
        overview_fields=[("Release date",movie.get("release_date")),("Release year",movie.get("release_year")),("Runtime (minutes)",movie.get("runtime_minutes")),("Original language",movie.get("original_language")),("MPAA rating",movie.get("mpaa_rating"))]
        overview_rows=[st.columns(3),st.columns(2)]
        for i,(label,value) in enumerate(overview_fields):
            if pd.isna(value): display_value="N/A"
            elif label=="Release date": display_value=pd.Timestamp(value).strftime("%Y-%m-%d")
            elif label in ["Release year","Runtime (minutes)"]: display_value=f"{int(value):,}"
            else: display_value=str(value)
            with overview_rows[0][i] if i < 3 else overview_rows[1][i-3]:
                st.metric(label,display_value)
        st.write(f"**Genres:** {movie['genres'] if pd.notna(movie['genres']) else 'N/A'}")
        st.write(f"**Director(s):** {movie['directors'] if pd.notna(movie['directors']) else 'N/A'}")
        st.write(f"**Production companies:** {movie['production_companies'] if pd.notna(movie['production_companies']) else 'N/A'}")
        if not company_links.empty:
            selected_company_links=company_links.loc[company_links["imdb_id"].eq(selected_id)]
            origins=selected_company_links["origin_country"].dropna().astype(str).unique().tolist()
            if origins: st.write(f"**Production company origin countries:** {', '.join(origins)}")
        st.write(f"**Distributor:** {movie['distributor_name'] if pd.notna(movie['distributor_name']) else 'Unknown'}")
        st.caption("A distributor marked Unknown is unavailable in the current processed record. Production company data is not used to infer distributors.")

        with st.expander("Financial performance",expanded=True):
            st.caption("Monetary values are recorded financial units; currency and inflation basis are unverified. Worldwide revenue may use BOM or TMDb fallback. Recorded profit is revenue minus budget; ROI is profit divided by budget. Neither represents net studio profitability.")
            financial_fields=[("Budget","budget"),("Domestic revenue","domestic_revenue"),("International revenue","international_revenue"),("Worldwide revenue","worldwide_revenue"),("Recorded profit","profit"),("Recorded ROI (%)","roi_percentage")]
            fcols=st.columns(3)
            for i,(label,col) in enumerate(financial_fields):
                value=movie[col]
                if col=="roi_percentage": shown,exact=format_kpi_value(value,suffix="%",exact_suffix="%",decimals=1)
                else: shown,exact=format_kpi_value(value,exact_suffix=" recorded financial units")
                with fcols[i%3]: st.metric(label,shown,help=exact)
        with st.expander("Ratings and reviews",expanded=True):
            st.caption("IMDb and TMDb use 0-10 scales. Metascore and Rotten Tomatoes use 0-100 scales; scores are not combined.")
            rating_fields=[("IMDb rating (/10)","imdb_rating"),("IMDb votes","imdb_votes"),("TMDb rating (/10)","tmdb_rating"),("TMDb votes","tmdb_votes"),("Metascore (/100)","metascore"),("Rotten Tomatoes (/100)","rotten_tomatoes_score")]
            rcols=st.columns(3)
            for i,(label,col) in enumerate(rating_fields):
                value=movie[col]
                if "votes" in col:
                    shown,exact=format_kpi_value(value,decimals=0)
                else:
                    shown="N/A" if pd.isna(value) else f"{value:.1f}"
                    exact=None
                with rcols[i%3]: st.metric(label,shown,help=exact)
        with st.expander("Awards and recognition",expanded=True):
            if bool(movie["award_summary_present"]):
                st.write(str(movie["awards_summary"]))
            else:
                st.info("Award summary is unavailable for this movie. This is not evidence of zero awards.")
            award_fields=[("Parsed total wins","total_wins"),("Parsed nominations","nominations_count"),("Parsed Oscar wins","oscar_wins"),("Oscar-win indicator","has_oscar_win")]
            acols=st.columns(4)
            for col,(label,name) in zip(acols,award_fields):
                value=movie[name]
                if pd.isna(value): shown="N/A"
                elif name=="has_oscar_win": shown="Yes" if bool(value) else "No / unavailable ambiguity"
                elif not bool(movie["award_summary_present"]) and float(value)==0: shown="0*"
                else: shown=f"{int(value):,}"
                col.metric(label,shown)
            st.caption("* A zero parsed counter is not proof of no awards when the summary is unavailable or unparsed. Current data stores free-text summaries and aggregate counters, not structured award categories, recipients, or award years. A positive Oscar count does not identify the category.")
        with st.expander("Cast, crew, and production",expanded=False):
            selected_people=person_links.loc[person_links["imdb_id"].eq(selected_id)]
            for role in ["Actor","Director"]:
                role_people=selected_people.loc[selected_people["role"].str.casefold().eq(role.casefold())]
                names=role_people["person_name"].dropna().astype(str).drop_duplicates().tolist()
                st.write(f"**{role}{'s' if role=='Director' else 's'}:** {', '.join(names) if names else 'N/A'}")
            st.caption("Available cast/crew relationships are limited to the top five billed cast members plus directors in the transformation output.")
        available_categories={"Financial data":movie[["budget","worldwide_revenue","profit","roi_percentage"]].notna().any(),"Rating data":movie[["imdb_rating","tmdb_rating","metascore","rotten_tomatoes_score"]].notna().any(),"Award summary":bool(movie["award_summary_present"]),"Genre relationships":pd.notna(movie["genres"]),"Production companies":pd.notna(movie["production_companies"]),"Cast / crew":not person_links.loc[person_links["imdb_id"].eq(selected_id)].empty}
        with st.expander("Data availability",expanded=False):
            st.dataframe(pd.DataFrame([{"Information category":k,"Available":("Available" if bool(v) else "Unavailable")} for k,v in available_categories.items()]),width="stretch",hide_index=True)

    st.header("Compare Movies")
    st.caption("Compare two records from the full movie catalog, independent of the search and discovery filters. Missing values remain unavailable; ratings retain their provider scales.")
    compare1,compare2=st.columns(2)
    id_options=movies["imdb_id"].tolist()
    title_map=dict(zip(movies["imdb_id"],movies["title"].fillna("Untitled").astype(str)))
    default_ids=(id_options[:2] if len(id_options)>1 else id_options)
    with compare1:
        compare_a=st.selectbox("First movie",id_options,index=0 if default_ids else None,format_func=lambda mid:f"{title_map.get(mid,'Untitled')} | {mid}",key="movie_explorer_compare_a")
    with compare2:
        compare_b=st.selectbox("Second movie",id_options,index=1 if len(id_options)>1 else 0,format_func=lambda mid:f"{title_map.get(mid,'Untitled')} | {mid}",key="movie_explorer_compare_b")
    compare_fields=[("Release year","release_year","year"),("Genres","genres","text"),("Distributor","distributor_name","text"),("Production companies","production_companies","text"),("Budget (recorded units)","budget","money"),("Domestic revenue (recorded units)","domestic_revenue","money"),("International revenue (recorded units)","international_revenue","money"),("Worldwide revenue (recorded units)","worldwide_revenue","money"),("Recorded profit (revenue - budget)","profit","money"),("Recorded ROI (%)","roi_percentage","percent"),("IMDb rating (/10)","imdb_rating","rating"),("IMDb votes","imdb_votes","count"),("TMDb rating (/10)","tmdb_rating","rating"),("Metascore (/100)","metascore","rating"),("Rotten Tomatoes (/100)","rotten_tomatoes_score","rating"),("Award summary","awards_summary","text"),("Parsed wins","total_wins","count"),("Parsed nominations","nominations_count","count"),("Parsed Oscar wins","oscar_wins","count")]
    comparison=[]
    by_id=movies.set_index("imdb_id",drop=False)
    for label,col,kind in compare_fields:
        vals=[]
        for mid in [compare_a,compare_b]:
            value=by_id.at[mid,col]
            if pd.isna(value): shown="N/A"
            elif kind=="money": shown=f"{value:,.0f}"
            elif kind=="percent": shown=f"{value:,.1f}%"
            elif kind=="rating": shown=f"{value:.1f}"
            elif kind in ["year","count"]: shown=f"{int(value):,}"
            else: shown=str(value)
            vals.append(shown)
        comparison.append({"Metric":label,"Movie 1":vals[0],"Movie 2":vals[1]})
    st.dataframe(pd.DataFrame(comparison),width="stretch",hide_index=True)

# 11. Temporary Content for Remaining Pages
# =========================================

else:

    st.info(
        f"The **{selected_page}** page is being prepared."
    )



