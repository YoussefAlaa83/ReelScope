
import json
import re
from pathlib import Path
from bs4 import BeautifulSoup

from src.extract.bom_extractor import (
    _create_session,
    _fetch,
    _parse_page,
    _release_link,
)

ROOT = Path("data/raw")

# Find one existing BOM record with a valid distributor.
known_good = None

for path in sorted(ROOT.rglob("bom_movies_*.json")):
    with path.open("r", encoding="utf-8") as f:
        payload = json.load(f)

    for movie in payload.get("movies", []):
        value = movie.get("distributor")

        if (
            isinstance(value, str)
            and value.strip().lower() not in {
                "", "n/a", "na", "tbd", "none", "null", "unknown"
            }
        ):
            known_good = movie["imdb_id"]
            break

    if known_good:
        break

test_ids = [
    "tt0373889",  # Known missing distributor
    known_good,   # Existing successful comparison
]

session = _create_session()

try:
    for imdb_id in test_ids:
        print("\n" + "=" * 65)
        print("IMDb ID:", imdb_id)

        status, html = _fetch(
            session,
            f"https://www.boxofficemojo.com/title/{imdb_id}/",
        )

        print("HTTP status:", status)

        if status != 200:
            print("Could not inspect page.")
            continue

        soup = BeautifulSoup(html, "html.parser")
        parsed = _parse_page(html, imdb_id)

        print("Parsed title:", parsed.get("title") if parsed else None)
        print("Parsed distributor:", parsed.get("distributor") if parsed else None)
        print("Release link:", _release_link(soup))

        print("\n--- HTML elements mentioning Distributor ---")

        matches = soup.find_all(
            string=re.compile("Distributor", re.IGNORECASE)
        )

        print("Text matches:", len(matches))

        for match in matches[:8]:
            parent = match.parent

            print("\nMatched text:", str(match).strip())
            print("Parent HTML:")
            print(parent.parent.prettify()[:1800] if parent.parent else parent.prettify()[:1800])

        print("\n--- End of sample ---")

finally:
    session.close()

print("\nDiagnostic completed. No project data was modified.")
