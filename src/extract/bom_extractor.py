"""Extract Box Office Mojo financial and release details for TMDb movies."""

from __future__ import annotations

import glob
import argparse
import json
import logging
import random
import re
import time
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.utils.config import RAW_DATA_DIR, REQUEST_TIMEOUT
from src.utils.azure_storage import list_blobs, download_blob_to_local, upload_file_to_adls
from src.utils.extraction_state import (
    add_run_arguments,
    checkpointed_ids,
    partition_dir,
    print_dry_run,
    resolve_source_files,
    update_checkpoint,
    upload_partitioned,
    validate_run_date,
    write_run_metrics,
)
from src.utils.extraction_state import (
    add_run_arguments, checkpointed_ids, partition_dir, print_dry_run,
    update_checkpoint, upload_partitioned, validate_run_date,
)

LOGGER = logging.getLogger(__name__)
BASE_URL = "https://www.boxofficemojo.com"
CHECKPOINT_INTERVAL = 100
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
CHALLENGE_STATUSES = {202, 403, 429}


def _create_session() -> requests.Session:
    """Create a browser-like session with retries for transient server errors."""
    retry = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )
    session = requests.Session()
    session.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    })
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _latest_tmdb_details_file() -> Path:
    """Return the newest detailed TMDb input file in the configured raw folder."""
    paths = list(Path(RAW_DATA_DIR).rglob("tmdb_detailed_movies_*.json"))
    if paths:
        return max(paths, key=lambda path: path.stat().st_mtime)
    blobs = sorted(blob.name for blob in list_blobs("raw/tmdb/tmdb_detailed_movies_") if blob.name.endswith(".json"))
    if blobs:
        restored = Path(RAW_DATA_DIR) / Path(blobs[-1]).name
        if download_blob_to_local(blobs[-1], restored):
            return restored
    raise FileNotFoundError(f"No TMDb detailed movies file found locally or in Azure Bronze ({RAW_DATA_DIR})")


def _load_imdb_ids(path: Path) -> list[str]:
    with path.open(encoding="utf-8") as file:
        payload = json.load(file)
    movies = payload.get("movies", [])
    if not isinstance(movies, list):
        raise ValueError(f"'movies' must be a list in {path}")
    ids: list[str] = []
    seen: set[str] = set()
    for movie in movies:
        imdb_id = movie.get("imdb_id") if isinstance(movie, dict) else None
        if isinstance(imdb_id, str) and re.fullmatch(r"tt\d+", imdb_id.strip()):
            imdb_id = imdb_id.strip()
            if imdb_id not in seen:
                seen.add(imdb_id)
                ids.append(imdb_id)
    return ids


def _all_tmdb_imdb_ids(restore_azure: bool = True) -> list[str]:
    """Collect IDs from the baseline and every later TMDb partition."""
    ids: list[str] = []
    seen: set[str] = set()
    paths = (
        resolve_source_files("tmdb", "tmdb_detailed_movies_*.json")
        if restore_azure
        else sorted(Path(RAW_DATA_DIR).rglob("tmdb_detailed_movies_*.json"))
    )
    for path in paths:
        for imdb_id in _load_imdb_ids(path):
            if imdb_id not in seen:
                seen.add(imdb_id)
                ids.append(imdb_id)
    return ids


def _output_paths() -> tuple[Path, Path]:
    """Reuse newest output pair irrespective of today's date, for midnight-safe resume."""
    folder = Path(RAW_DATA_DIR)
    files = [Path(p) for p in glob.glob(str(folder / "bom_movies_*.json"))]
    if files:
        output = max(files, key=lambda path: path.stat().st_mtime)
    else:
        blobs = list_blobs("raw/bom/bom_movies_")
        matching = sorted((blob.name for blob in blobs if blob.name.endswith(".json")), reverse=True)
        if matching:
            blob_name = matching[0]
            output = folder / Path(blob_name).name
            download_blob_to_local(blob_name, output)
        else:
            output = folder / f"bom_movies_{datetime.now():%m_%d_%Y}.json"
    date_suffix = output.stem.removeprefix("bom_movies_")
    skipped = folder / f"bom_skipped_ids_{date_suffix}.json"
    if not skipped.exists():
        for blob in list_blobs(f"raw/bom/bom_skipped_ids_{date_suffix}.json"):
            download_blob_to_local(blob.name, skipped)
            break
    return output, skipped


def _read_json(path: Path, key: str) -> list[Any]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as file:
        payload = json.load(file)
    value = payload.get(key, [])
    if not isinstance(value, list):
        raise ValueError(f"'{key}' must be a list in {path}")
    return value


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w", encoding="utf-8") as file:
        json.dump(payload, file, ensure_ascii=False, indent=2)
    temp.replace(path)


def _save(output_path: Path, skipped_path: Path, movies: list[dict[str, Any]], skipped: set[str]) -> None:
    if movies:
        _atomic_json(output_path, {
            "file_name": f"Box Office Mojo Extract - {output_path.stem.removeprefix('bom_movies_')}",
            "total_fetched": len(movies),
            "movies": movies,
        })
    _atomic_json(skipped_path, {"not_found_ids": sorted(skipped)})


def _text(element: Any) -> str | None:
    if not element:
        return None
    value = " ".join(element.stripped_strings)
    value = re.sub(r"\s+", " ", value).strip()
    value = re.sub(r"\s*(?:See full company information|See full company profile).*?$", "", value, flags=re.I).strip(" |·")
    return value or None


def _money(value: str | None) -> int | None:
    if not value:
        return None
    match = re.search(r"\$\s*([\d,]+)", value)
    return int(match.group(1).replace(",", "")) if match else None


def _label_value(soup: BeautifulSoup, labels: tuple[str, ...]) -> str | None:
    wanted = {label.casefold() for label in labels}
    for element in soup.select("span, div, dt, th"):
        label = _text(element)
        if not label or label.rstrip(":").casefold() not in wanted:
            continue
        for candidate in (element.find_next_sibling(), element.parent.find_next_sibling() if element.parent else None,
                          element.find_next(["span", "div", "a", "td", "dd"])):
            value = _text(candidate)
            if value and value.casefold() not in wanted:
                return value
    return None


def _release_link(soup: BeautifulSoup) -> str | None:
    # Prefer the first release listed; BOM places the primary/original release first.
    for anchor in soup.select('a[href*="/release/rl"]'):
        href = anchor.get("href", "")
        if re.search(r"/release/rl\d+/?", href):
            return urljoin(BASE_URL, href)
    return None


def _parse_page(html: str, imdb_id: str) -> dict[str, Any] | None:
    soup = BeautifulSoup(html, "lxml")
    h1 = soup.find("h1")
    title = _text(h1)
    if not title or "captcha" in html[:10000].casefold() or "verify you are human" in html[:10000].casefold():
        return None
    amounts: dict[str, int | None] = {"domestic_revenue": None, "international_revenue": None,
                                     "worldwide_revenue": None, "opening_weekend": None}
    for row in soup.select("tr"):
        cells = [_text(cell) for cell in row.find_all(["td", "th"], recursive=False)]
        if len(cells) < 2:
            continue
        label = (cells[0] or "").casefold()
        amount = _money(" ".join(value or "" for value in cells[1:]))
        if "domestic" in label and "opening" not in label:
            amounts["domestic_revenue"] = amount
        elif "international" in label:
            amounts["international_revenue"] = amount
        elif "worldwide" in label:
            amounts["worldwide_revenue"] = amount
        elif "opening" in label:
            amounts["opening_weekend"] = amount
    for key, labels in {
        "domestic_revenue": ("Domestic", "Domestic Box Office"),
        "international_revenue": ("International", "International Box Office"),
        "worldwide_revenue": ("Worldwide", "Worldwide Box Office"),
        "opening_weekend": ("Opening", "Opening Weekend", "Opening Weekend Box Office"),
    }.items():
        amounts[key] = amounts[key] or _money(_label_value(soup, labels))
    distributor = _label_value(soup, ("Distributor",))
    release_date = _label_value(soup, ("Release Date", "Release"))
    rating = _label_value(soup, ("MPAA", "MPAA Rating"))
    return {
        "imdb_id": imdb_id, "title": title, **amounts,
        "distributor": distributor, "mpaa_rating": rating,
        "release_date_bom": release_date,
    }


def _fetch(session: requests.Session, url: str, imdb_id: str) -> tuple[int, str]:
    time.sleep(random.uniform(1.2, 2.5))
    response = session.get(url, timeout=REQUEST_TIMEOUT)
    return response.status_code, response.text


def _scrape_movie(session: requests.Session, imdb_id: str) -> tuple[str, dict[str, Any] | None]:
    url = f"{BASE_URL}/title/{imdb_id}/"
    try:
        status, html = _fetch(session, url, imdb_id)
    except requests.RequestException:
        LOGGER.exception("BOM request failed; ID remains eligible for a later run", extra={"event": "bom_request_failed", "source": "bom"})
        return "retry", None
    if status == 404:
        return "missing", None
    if status in CHALLENGE_STATUSES or not html.strip():
        LOGGER.warning("BOM returned a challenge or empty response; backing off without skipping ID", extra={"event": "bom_challenge", "source": "bom"})
        time.sleep(10)
        return "retry", None
    if status >= 400:
        LOGGER.warning("BOM returned HTTP %s; ID remains eligible", status, extra={"event": "bom_http_error", "source": "bom"})
        return "retry", None
    record = _parse_page(html, imdb_id)
    if record is None:
        LOGGER.warning("BOM page has no valid title heading; backing off without skipping ID", extra={"event": "bom_invalid_page", "source": "bom"})
        time.sleep(10)
        return "retry", None
    if record["opening_weekend"] is None or record["distributor"] is None:
        detail_url = _release_link(BeautifulSoup(html, "lxml"))
        if detail_url:
            try:
                detail_status, detail_html = _fetch(session, detail_url, imdb_id)
                if detail_status in CHALLENGE_STATUSES or not detail_html.strip():
                    LOGGER.warning("BOM release detail returned a challenge; backing off", extra={"event": "bom_release_challenge", "source": "bom"})
                    time.sleep(10)
                    return "retry", None
                if detail_status == 200:
                    detail = _parse_page(detail_html, imdb_id)
                    if detail:
                        for key in ("opening_weekend", "distributor", "release_date_bom", "mpaa_rating"):
                            record[key] = record[key] or detail[key]
            except requests.RequestException:
                LOGGER.exception("BOM release detail request failed", extra={"event": "bom_release_request_failed", "source": "bom"})
    return "ok", record


def _upload_to_azure(paths: tuple[Path, ...], run_date: str) -> None:
    for path in paths:
        if path.is_file():
            upload_partitioned(upload_file_to_adls, path, run_date, "bom")


def extract_bom(
    limit: int | None = None,
    run_date: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Sequentially scrape new TMDb movie IDs, flushing every 100 successes."""
    run_date = validate_run_date(run_date or datetime.now().date().isoformat())
    started = datetime.now().astimezone()
    imdb_ids = _all_tmdb_imdb_ids(restore_azure=not dry_run)
    if not list(Path(RAW_DATA_DIR).rglob("tmdb_detailed_movies_*.json")):
        raise FileNotFoundError("No TMDb detail partitions found locally or in Azure Bronze")
    if limit is not None:
        if limit < 0:
            raise ValueError("limit must be non-negative")
        imdb_ids = imdb_ids[:limit]

    state_ids = checkpointed_ids("bom")
    outdir = partition_dir(run_date, create=False)
    output_path = outdir / f"bom_movies_{run_date}.json"
    skipped_path = outdir / f"bom_skipped_ids_{run_date}.json"
    movie_by_id: dict[str, dict[str, Any]] = {}
    raw_output_rows = _read_json(output_path, "movies")
    for row in raw_output_rows:
        imdb_id = row.get("imdb_id") if isinstance(row, dict) else None
        if isinstance(imdb_id, str) and imdb_id.strip():
            movie_by_id[imdb_id.strip()] = row
    skipped = {str(value).strip() for value in _read_json(skipped_path, "not_found_ids") if str(value).strip()}
    output_ids = set(movie_by_id) | skipped
    state_ids |= output_ids
    already_completed = len(set(imdb_ids) & state_ids)
    if dry_run:
        print_dry_run("BOM", len(set(imdb_ids)), already_completed)
        return {"source": "bom", "candidate_count": len(set(imdb_ids)), "skipped_count": already_completed}

    if output_ids:
        update_checkpoint("bom", output_ids)
    pending = [imdb_id for imdb_id in imdb_ids if imdb_id not in state_ids]
    if not pending:
        LOGGER.info("BOM found no new IMDb IDs", extra={"event": "bom_no_new_ids", "source": "bom"})

    outdir.mkdir(parents=True, exist_ok=True)
    source_files = resolve_source_files("tmdb", "tmdb_detailed_movies_*.json")
    source_name = source_files[-1].name if source_files else "TMDb Bronze"
    session = _create_session()
    pending_ids: list[str] = []
    since_flush = 0
    failed = not_found_count = fetched = 0

    def flush() -> None:
        if not pending_ids:
            return
        _save(output_path, skipped_path, list(movie_by_id.values()), skipped)
        _upload_to_azure((output_path, skipped_path), run_date)
        update_checkpoint("bom", pending_ids)
        pending_ids.clear()

    LOGGER.info("Starting BOM extraction from %s", source_name, extra={"event": "bom_extraction_started", "source": "bom"})
    for imdb_id in pending:
        try:
            outcome, record = _scrape_movie(session, imdb_id)
        except requests.RequestException:
            failed += 1
            LOGGER.exception("BOM request failed for imdb_id=%s", imdb_id, extra={"event": "bom_request_failed", "source": "bom"})
            continue
        if outcome == "missing":
            skipped.add(imdb_id)
            pending_ids.append(imdb_id)
            not_found_count += 1
        elif outcome == "ok" and record is not None:
            movie_by_id[imdb_id] = record
            pending_ids.append(imdb_id)
            since_flush += 1
            fetched += 1
        else:
            failed += 1
        if since_flush >= CHECKPOINT_INTERVAL:

            flush()
            since_flush = 0

    # Persist the remainder once, including confirmed 404 IDs and any resumed deduped rows.
    if pending_ids:
        flush()
    elif movie_by_id and output_path.exists() and len(raw_output_rows) != len(movie_by_id):
        _save(output_path, skipped_path, list(movie_by_id.values()), skipped)
        _upload_to_azure((output_path, skipped_path), run_date)

    finished = datetime.now().astimezone()
    metrics = {
        "started_at": started.isoformat(), "finished_at": finished.isoformat(),
        "duration_seconds": round((finished - started).total_seconds(), 3),
        "candidates": len(set(imdb_ids)), "already_completed": already_completed,
        "fetched": fetched, "not_found": not_found_count, "failed_or_deferred": failed,
    }
    metrics_path = write_run_metrics(run_date, "bom", metrics)
    upload_partitioned(upload_file_to_adls, metrics_path, run_date, "bom")
    LOGGER.info("BOM extraction completed: %s", metrics, extra={"event": "bom_extraction_completed", "source": "bom"})
    return {"file_name": output_path.name if output_path.exists() else None, "total_fetched": len(movie_by_id), "movies": list(movie_by_id.values()), "metrics": metrics}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_run_arguments(parser)
    parser.add_argument("--limit", type=int, default=None, help="Maximum number of input movies to process")
    args = parser.parse_args()
    extract_bom(limit=args.limit, run_date=args.run_date, dry_run=args.dry_run)
