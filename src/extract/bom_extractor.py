
"""Extract Box Office Mojo financial and release details for TMDb movies."""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.utils.config import RAW_DATA_DIR, REQUEST_TIMEOUT
from src.utils.extraction_state import (
    add_run_arguments,
    checkpointed_ids,
    partition_dir,
    print_dry_run,
    resolve_source_files,
    update_checkpoint,
    validate_run_date,
    write_run_metrics,
)

LOGGER = logging.getLogger(__name__)

BASE_URL = "https://www.boxofficemojo.com"
CHECKPOINT_INTERVAL = 100

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

CHALLENGE_STATUSES = {202, 403, 429}


def _create_session() -> requests.Session:
    """Create a browser-like session with conservative HTTP retries."""
    retry = Retry(
        total=3,
        connect=3,
        read=3,
        status=3,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )

    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": USER_AGENT,
            "Accept": (
                "text/html,application/xhtml+xml,"
                "application/xml;q=0.9,*/*;q=0.8"
            ),
            "Accept-Language": "en-US,en;q=0.9",
        }
    )

    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    return session


def _load_imdb_ids(path: Path) -> list[str]:
    """Read and validate IMDb IDs from one TMDb detail partition."""
    with path.open("r", encoding="utf-8") as file:
        payload = json.load(file)

    if not isinstance(payload, dict):
        raise ValueError(f"Expected a JSON object in {path}")

    movies = payload.get("movies", [])

    if not isinstance(movies, list):
        raise ValueError(f"'movies' must be a list in {path}")

    ids: list[str] = []
    seen: set[str] = set()

    for movie in movies:
        if not isinstance(movie, dict):
            continue

        imdb_id = movie.get("imdb_id")

        if not isinstance(imdb_id, str):
            continue

        imdb_id = imdb_id.strip()

        if re.fullmatch(r"tt\d+", imdb_id) and imdb_id not in seen:
            seen.add(imdb_id)
            ids.append(imdb_id)

    return ids


def _all_tmdb_imdb_ids() -> tuple[list[str], list[Path]]:
    """Collect unique IMDb IDs from all local TMDb detail partitions."""
    source_files = resolve_source_files(
        "tmdb",
        "tmdb_detailed_movies_*.json",
        restore_azure=False,
    )

    if not source_files:
        raise FileNotFoundError(
            "No local TMDb detail partitions found. "
            "Expected tmdb_detailed_movies_*.json under RAW_DATA_DIR."
        )

    ids: list[str] = []
    seen: set[str] = set()

    for path in source_files:
        for imdb_id in _load_imdb_ids(path):
            if imdb_id not in seen:
                seen.add(imdb_id)
                ids.append(imdb_id)

    return ids, source_files


def _read_json(path: Path, key: str) -> list[Any]:
    """Read a list field from a JSON file, returning an empty list if absent."""
    if not path.exists():
        return []

    with path.open("r", encoding="utf-8") as file:
        payload = json.load(file)

    if not isinstance(payload, dict):
        raise ValueError(f"Expected a JSON object in {path}")

    value = payload.get(key, [])

    if not isinstance(value, list):
        raise ValueError(f"'{key}' must be a list in {path}")

    return value


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    """Write JSON atomically to avoid leaving partially written output files."""
    path.parent.mkdir(parents=True, exist_ok=True)

    temp = path.with_name(
        f"{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )

    try:
        with temp.open("w", encoding="utf-8", newline="\n") as file:
            json.dump(payload, file, ensure_ascii=False, indent=2)
            file.flush()
            os.fsync(file.fileno())

        os.replace(temp, path)

    finally:
        if temp.exists():
            temp.unlink(missing_ok=True)


def _save(
    output_path: Path,
    skipped_path: Path,
    movies: list[dict[str, Any]],
    skipped: set[str],
) -> None:
    """Persist successful records and confirmed missing IDs."""
    if movies:
        _atomic_json(
            output_path,
            {
                "file_name": (
                    "Box Office Mojo Extract - "
                    f"{output_path.stem.removeprefix('bom_movies_')}"
                ),
                "total_fetched": len(movies),
                "movies": movies,
            },
        )

    if skipped:
        _atomic_json(
            skipped_path,
            {"not_found_ids": sorted(skipped)},
        )


def _text(element: Any) -> str | None:
    """Extract normalized visible text from a BeautifulSoup element."""
    if not element:
        return None

    value = " ".join(element.stripped_strings)
    value = re.sub(r"\s+", " ", value).strip()

    value = re.sub(
        r"\s*(?:See full company information|See full company profile).*?$",
        "",
        value,
        flags=re.IGNORECASE,
    ).strip(" |·")

    return value or None


def _money(value: str | None) -> int | None:
    """Convert a USD amount such as '$1,234,567' to an integer."""
    if not value:
        return None

    match = re.search(r"\$\s*([\d,]+)", value)

    if not match:
        return None

    return int(match.group(1).replace(",", ""))


def _label_value(
    soup: BeautifulSoup,
    labels: tuple[str, ...],
) -> str | None:
    """Find a value associated with a visible page label."""
    wanted = {label.casefold() for label in labels}

    for element in soup.select("span, div, dt, th"):
        label = _text(element)

        if not label or label.rstrip(":").casefold() not in wanted:
            continue

        candidates = (
            element.find_next_sibling(),
            (
                element.parent.find_next_sibling()
                if element.parent
                else None
            ),
            element.find_next(["span", "div", "a", "td", "dd"]),
        )

        for candidate in candidates:
            value = _text(candidate)

            if value and value.casefold() not in wanted:
                return value

    return None


def _distributor_value(soup: BeautifulSoup) -> str | None:
    """Extract the domestic distributor from IMDb Box Office Mojo pages."""

    # Current IMDb pages expose this field inside an <li> element.
    for item in soup.select("li"):
        label = item.find("span")

        if not label:
            continue

        label_text = _text(label).rstrip(":").casefold()

        if label_text not in {
            "domestic distributor",
            "distributor",
        }:
            continue

        value = _text(item.find("a"))

        if value and value.casefold() not in {
            "n/a",
            "na",
            "tbd",
            "unknown",
        }:
            return value

    # Fallback for older or alternative page layouts.
    value = _label_value(
        soup,
        ("Domestic Distributor", "Distributor"),
    )

    if value and value.casefold() not in {
        "n/a",
        "na",
        "tbd",
        "unknown",
    }:
        return value

    return None



def _release_link(soup: BeautifulSoup) -> str | None:
    """Find the primary release-group page linked from a title page."""
    for anchor in soup.select('a[href*="/release/rl"]'):
        href = anchor.get("href", "")

        if re.search(r"/release/rl\d+/?", href):
            return urljoin(BASE_URL, href)

    return None


def _parse_page(
    html: str,
    imdb_id: str,
) -> dict[str, Any] | None:
    """Parse financial and release fields from a BOM HTML page."""
    soup = BeautifulSoup(html, "html.parser")

    title = _text(soup.find("h1"))

    page_prefix = html[:10000].casefold()

    if (
        not title
        or "captcha" in page_prefix
        or "verify you are human" in page_prefix
    ):
        return None

    amounts: dict[str, int | None] = {
        "domestic_revenue": None,
        "international_revenue": None,
        "worldwide_revenue": None,
        "opening_weekend": None,
    }

    # First attempt: extract amounts from table rows.
    for row in soup.select("tr"):
        cells = [
            _text(cell)
            for cell in row.find_all(
                ["td", "th"],
                recursive=False,
            )
        ]

        if len(cells) < 2:
            continue

        label = (cells[0] or "").casefold()
        amount = _money(
            " ".join(value or "" for value in cells[1:])
        )

        if "domestic" in label and "opening" not in label:
            amounts["domestic_revenue"] = amount

        elif "international" in label:
            amounts["international_revenue"] = amount

        elif "worldwide" in label:
            amounts["worldwide_revenue"] = amount

        elif "opening" in label:
            amounts["opening_weekend"] = amount

    # Fallback: inspect visible label/value elements.
    label_groups = {
        "domestic_revenue": (
            "Domestic",
            "Domestic Box Office",
        ),
        "international_revenue": (
            "International",
            "International Box Office",
        ),
        "worldwide_revenue": (
            "Worldwide",
            "Worldwide Box Office",
        ),
        "opening_weekend": (
            "Opening",
            "Opening Weekend",
            "Opening Weekend Box Office",
        ),
    }

    for key, labels in label_groups.items():
        if amounts[key] is None:
            amounts[key] = _money(
                _label_value(soup, labels)
            )

    distributor = _distributor_value(soup)
    release_date = _label_value(
        soup,
        ("Release Date", "Release"),
    )
    rating = _label_value(
        soup,
        ("MPAA", "MPAA Rating"),
    )

    return {
        "imdb_id": imdb_id,
        "title": title,
        **amounts,
        "distributor": distributor,
        "mpaa_rating": rating,
        "release_date_bom": release_date,
    }


def _fetch(
    session: requests.Session,
    url: str,
) -> tuple[int, str]:
    """Fetch one page while maintaining a randomized delay."""
    time.sleep(random.uniform(1.2, 2.5))

    response = session.get(
        url,
        timeout=REQUEST_TIMEOUT,
    )

    return response.status_code, response.text


def _scrape_movie(
    session: requests.Session,
    imdb_id: str,
) -> tuple[str, dict[str, Any] | None]:
    """
    Scrape one movie sequentially.

    Returns:
        ("ok", record): successfully parsed movie.
        ("missing", None): confirmed title-page HTTP 404.
        ("retry", None): temporary failure or possible bot challenge.
    """
    url = f"{BASE_URL}/title/{imdb_id}/"

    try:
        status, html = _fetch(session, url)

    except requests.RequestException:
        LOGGER.exception(
            "BOM request failed; ID remains eligible for a later run",
            extra={
                "event": "bom_request_failed",
                "source": "bom",
            },
        )
        return "retry", None

    # Only a confirmed title-page 404 is permanently skipped.
    if status == 404:
        return "missing", None

    if status in CHALLENGE_STATUSES or not html.strip():
        LOGGER.warning(
            "BOM returned a challenge or empty response; "
            "ID remains eligible for a later run",
            extra={
                "event": "bom_challenge",
                "source": "bom",
                "imdb_id": imdb_id,
                "status_code": status,
            },
        )
        time.sleep(10)
        return "retry", None

    if status >= 400:
        LOGGER.warning(
            "BOM returned HTTP %s; ID remains eligible",
            status,
            extra={
                "event": "bom_http_error",
                "source": "bom",
                "imdb_id": imdb_id,
            },
        )
        return "retry", None

    soup = BeautifulSoup(html, "html.parser")
    record = _parse_page(html, imdb_id)

    if record is None:
        LOGGER.warning(
            "BOM page has no valid title heading; "
            "ID remains eligible for a later run",
            extra={
                "event": "bom_invalid_page",
                "source": "bom",
                "imdb_id": imdb_id,
            },
        )
        time.sleep(10)
        return "retry", None

    # Some fields are available only on the primary release page.
    if (
        record["opening_weekend"] is None
        or record["distributor"] is None
    ):
        detail_url = _release_link(soup)

        if detail_url:
            try:
                detail_status, detail_html = _fetch(
                    session,
                    detail_url,
                )

                if (
                    detail_status in CHALLENGE_STATUSES
                    or not detail_html.strip()
                ):
                    LOGGER.warning(
                        "BOM release detail returned a challenge; "
                        "ID remains eligible",
                        extra={
                            "event": "bom_release_challenge",
                            "source": "bom",
                            "imdb_id": imdb_id,
                            "status_code": detail_status,
                        },
                    )
                    time.sleep(10)
                    return "retry", None

                if detail_status == 200:
                    detail = _parse_page(
                        detail_html,
                        imdb_id,
                    )

                    if detail:
                        for key in (
                            "opening_weekend",
                            "distributor",
                            "release_date_bom",
                            "mpaa_rating",
                        ):
                            if record[key] is None:
                                record[key] = detail[key]

                elif detail_status != 404:
                    LOGGER.warning(
                        "BOM release detail returned HTTP %s; "
                        "ID remains eligible",
                        detail_status,
                        extra={
                            "event": "bom_release_http_error",
                            "source": "bom",
                            "imdb_id": imdb_id,
                        },
                    )
                    return "retry", None

            except requests.RequestException:
                LOGGER.exception(
                    "BOM release detail request failed; "
                    "ID remains eligible",
                    extra={
                        "event": "bom_release_request_failed",
                        "source": "bom",
                        "imdb_id": imdb_id,
                    },
                )
                return "retry", None

    return "ok", record


def extract_bom(
    limit: int | None = None,
    run_date: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """
    Sequentially scrape BOM records and checkpoint completed outcomes.

    Successful records and confirmed missing IDs are checkpointed.
    Temporary failures are deliberately left eligible for the next run.
    """
    run_date = validate_run_date(
        run_date or datetime.now(timezone.utc).date().isoformat()
    )

    started = datetime.now(timezone.utc)

    imdb_ids, source_files = _all_tmdb_imdb_ids()

    if limit is not None:
        if limit < 0:
            raise ValueError("limit must be non-negative")

        imdb_ids = imdb_ids[:limit]

    state_ids = checkpointed_ids("bom")

    outdir = partition_dir(run_date, create=False)

    output_path = outdir / f"bom_movies_{run_date}.json"
    skipped_path = outdir / f"bom_skipped_ids_{run_date}.json"

    # Recover completed records from today's durable output.
    movie_by_id: dict[str, dict[str, Any]] = {}

    raw_output_rows = _read_json(
        output_path,
        "movies",
    )

    for row in raw_output_rows:
        if not isinstance(row, dict):
            continue

        imdb_id = row.get("imdb_id")

        if isinstance(imdb_id, str) and imdb_id.strip():
            movie_by_id[imdb_id.strip()] = row

    skipped = {
        str(value).strip()
        for value in _read_json(
            skipped_path,
            "not_found_ids",
        )
        if str(value).strip()
    }

    # Durable outputs take precedence if a previous run stopped
    # after writing output but before updating the shared checkpoint.
    output_ids = set(movie_by_id) | skipped
    state_ids |= output_ids

    already_completed = len(set(imdb_ids) & state_ids)

    if dry_run:
        print_dry_run(
            "BOM",
            len(set(imdb_ids)),
            already_completed,
        )

        return {
            "source": "bom",
            "candidate_count": len(set(imdb_ids)),
            "skipped_count": already_completed,
            "new_count": max(
                len(set(imdb_ids)) - already_completed,
                0,
            ),
        }

    if output_ids:
        update_checkpoint("bom", output_ids)

    pending = [
        imdb_id
        for imdb_id in imdb_ids
        if imdb_id not in state_ids
    ]

    if not pending:
        LOGGER.info(
            "BOM found no new IMDb IDs",
            extra={
                "event": "bom_no_new_ids",
                "source": "bom",
            },
        )

    outdir.mkdir(parents=True, exist_ok=True)

    source_name = source_files[-1].name

    pending_ids: list[str] = []

    since_flush = 0
    failed = 0
    not_found_count = 0
    fetched = 0

    def flush() -> None:
        """Persist completed outcomes before updating shared checkpoints."""
        if not pending_ids:
            return

        _save(
            output_path,
            skipped_path,
            list(movie_by_id.values()),
            skipped,
        )

        update_checkpoint(
            "bom",
            pending_ids,
        )

        pending_ids.clear()

    LOGGER.info(
        "Starting sequential BOM extraction from %s",
        source_name,
        extra={
            "event": "bom_extraction_started",
            "source": "bom",
        },
    )

    session = _create_session()

    try:
        # Intentionally sequential: do not introduce parallel scraping.
        for imdb_id in pending:
            outcome, record = _scrape_movie(
                session,
                imdb_id,
            )

            if outcome == "missing":
                skipped.add(imdb_id)
                pending_ids.append(imdb_id)

                not_found_count += 1
                since_flush += 1

            elif outcome == "ok" and record is not None:
                movie_by_id[imdb_id] = record
                pending_ids.append(imdb_id)

                fetched += 1
                since_flush += 1

            else:
                # Do not checkpoint temporary failures or challenges.
                failed += 1

            if since_flush >= CHECKPOINT_INTERVAL:
                flush()
                since_flush = 0

        # Persist any remaining completed outcomes.
        if pending_ids:
            flush()

        # Keep output consistent if recovered rows were deduplicated.
        elif movie_by_id and output_path.exists():
            if len(raw_output_rows) != len(movie_by_id):
                _save(
                    output_path,
                    skipped_path,
                    list(movie_by_id.values()),
                    skipped,
                )

    finally:
        session.close()

    finished = datetime.now(timezone.utc)

    metrics = {
        "started_at_utc": started.isoformat(),
        "completed_at_utc": finished.isoformat(),
        "duration_seconds": round(
            (finished - started).total_seconds(),
            3,
        ),
        "candidates": len(set(imdb_ids)),
        "already_completed": already_completed,
        "fetched": fetched,
        "not_found": not_found_count,
        "failed_or_deferred": failed,
    }

    metrics_path = write_run_metrics(
        run_date,
        "bom",
        metrics,
    )

    LOGGER.info(
        "BOM extraction metrics: %s",
        metrics,
        extra={
            "event": "bom_extraction_completed",
            "source": "bom",
        },
    )

    # A partial extraction must not appear successful to Airflow.
    # Its retry can safely resume because only completed IDs were checkpointed.
    if failed:
        raise RuntimeError(
            f"BOM extraction was incomplete: {failed} IDs failed "
            f"or were deferred. Completed records were saved and "
            f"checkpointed. Metrics: {metrics_path}"
        )

    return {
        "file_name": (
            output_path.name
            if output_path.exists()
            else None
        ),
        "total_fetched": len(movie_by_id),
        "movies": list(movie_by_id.values()),
        "metrics": metrics,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=__doc__,
    )

    add_run_arguments(parser)

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of input movies to process",
    )

    args = parser.parse_args()

    extract_bom(
        limit=args.limit,
        run_date=args.run_date,
        dry_run=args.dry_run,
    )
