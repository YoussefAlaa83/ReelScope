
from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.extract import bom_extractor as bom  # noqa: E402


RAW_DIR = ROOT / "data" / "raw"
REPORT_PATH = ROOT / "reports" / "bom_distributor_repair_report.json"

INVALID_DISTRIBUTORS = {
    "",
    "n/a",
    "na",
    "n.a.",
    "tbd",
    "unknown",
    "none",
    "null",
}


def is_valid_distributor(value: Any) -> bool:
    return (
        isinstance(value, str)
        and value.strip().casefold() not in INVALID_DISTRIBUTORS
    )


def get_partition_date(path: Path) -> str:
    directory_match = re.search(
        r"/(\d{4}-\d{2}-\d{2})/",
        path.as_posix(),
    )

    if directory_match:
        return directory_match.group(1)

    filename_match = re.search(
        r"(\d{4}-\d{2}-\d{2})",
        path.name,
    )

    if filename_match:
        return filename_match.group(1)

    return "0000-00-00"


def get_payload_hash(record: dict[str, Any]) -> str:
    payload = json.dumps(
        record,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        default=str,
    )

    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def load_bom_files() -> list[dict[str, Any]]:
    files = sorted(RAW_DIR.glob("*/bom_movies_*.json"))

    if not files:
        raise FileNotFoundError(
            f"No BOM files found under: {RAW_DIR}"
        )

    loaded = []

    for path in files:
        with path.open("r", encoding="utf-8") as file:
            payload = json.load(file)

        if not isinstance(payload, dict):
            raise ValueError(f"Invalid BOM structure: {path}")

        movies = payload.get("movies")

        if not isinstance(movies, list):
            raise ValueError(
                f"Expected a 'movies' list in: {path}"
            )

        for record in movies:
            if not isinstance(record, dict):
                raise ValueError(
                    f"Invalid movie record in: {path}"
                )

        loaded.append(
            {
                "path": path,
                "payload": payload,
                "movies": movies,
            }
        )

    return loaded


def identify_targets(
    loaded_files: list[dict[str, Any]],
) -> list[str]:
    """
    Identify IDs whose latest Bronze record has no valid distributor.

    Mirrors the Spark ordering:
    partition date DESC, source path ASC, payload hash ASC.
    """

    latest: dict[str, tuple[tuple, dict[str, Any]]] = {}

    for item in loaded_files:
        path = item["path"]
        partition_date = get_partition_date(path)

        for record in item["movies"]:
            imdb_id = record.get("imdb_id")

            if not isinstance(imdb_id, str) or not imdb_id.strip():
                continue

            imdb_id = imdb_id.strip()

            # Negative date makes the newest date sort first.
            date_number = int(partition_date.replace("-", ""))

            sort_key = (
                -date_number,
                path.as_posix(),
                get_payload_hash(record),
            )

            current = latest.get(imdb_id)

            if current is None or sort_key < current[0]:
                latest[imdb_id] = (sort_key, record)

    targets = [
        imdb_id
        for imdb_id, (_, record) in latest.items()
        if not is_valid_distributor(record.get("distributor"))
    ]

    return sorted(targets)


def save_report(report: dict[str, Any]) -> None:
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = REPORT_PATH.with_suffix(".tmp")

    with temporary_path.open("w", encoding="utf-8") as file:
        json.dump(
            report,
            file,
            indent=2,
            ensure_ascii=False,
        )
        file.write("\n")
        file.flush()

    temporary_path.replace(REPORT_PATH)



def run_scrape(
    target_ids: list[str],
    limit: int | None,
) -> None:
    selected_ids = (
        target_ids[:limit]
        if limit is not None
        else target_ids
    )

    report = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "target_ids": selected_ids,
        "results": [],
    }

    # Resume only when the existing report belongs
    # to exactly the same target list.
    if REPORT_PATH.exists():
        with REPORT_PATH.open("r", encoding="utf-8") as file:
            previous = json.load(file)

        if previous.get("target_ids") == selected_ids:
            report = previous
            print("Resuming from previous report.")

    completed_ids = {
        result["imdb_id"]
        for result in report["results"]
        if result.get("status") in {
            "found",
            "no_distributor",
            "missing_page",
        }
    }

    session = bom._create_session()

    try:
        pending_ids = [
            imdb_id
            for imdb_id in selected_ids
            if imdb_id not in completed_ids
        ]

        for index, imdb_id in enumerate(pending_ids, start=1):
            print(
                f"[{index}/{len(pending_ids)}] "
                f"Checking {imdb_id}...",
                flush=True,
            )

            try:
                status, record = bom._scrape_movie(
                    session,
                    imdb_id,
                )

                distributor = (
                    record.get("distributor")
                    if record
                    else None
                )

                if status == "missing":
                    result_status = "missing_page"
                elif status == "retry":
                    result_status = "retry"
                elif is_valid_distributor(distributor):
                    result_status = "found"
                else:
                    result_status = "no_distributor"

                result = {
                    "imdb_id": imdb_id,
                    "status": result_status,
                    "distributor": (
                        distributor.strip()
                        if result_status == "found"
                        else None
                    ),
                }

            except Exception as exc:
                result = {
                    "imdb_id": imdb_id,
                    "status": "retry",
                    "distributor": None,
                    "error": str(exc),
                }

            # Replace any previous retry result for this ID.
            report["results"] = [
                item
                for item in report["results"]
                if item["imdb_id"] != imdb_id
            ]

            report["results"].append(result)
            save_report(report)

            print(
                f"    Result: {result['status']}"
                + (
                    f" - {result['distributor']}"
                    if result["distributor"]
                    else ""
                ),
                flush=True,
            )

    finally:
        session.close()

    counts = {
        status: sum(
            result["status"] == status
            for result in report["results"]
        )
        for status in (
            "found",
            "no_distributor",
            "missing_page",
            "retry",
        )
    }

    print("\nScraping summary:")
    for status, count in counts.items():
        print(f"{status}: {count}")

    print(f"Report: {REPORT_PATH}")



def atomic_write_json(
    path: Path,
    payload: dict[str, Any],
) -> None:
    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=path.parent,
            suffix=".tmp",
            delete=False,
        ) as file:
            temporary_path = Path(file.name)

            json.dump(
                payload,
                file,
                indent=2,
                ensure_ascii=False,
            )
            file.write("\n")
            file.flush()

        # Validate the temporary JSON before replacement.
        with temporary_path.open("r", encoding="utf-8") as file:
            json.load(file)

        temporary_path.replace(path)

    finally:
        if temporary_path and temporary_path.exists():
            temporary_path.unlink()


def apply_repairs(
    loaded_files: list[dict[str, Any]],
) -> None:
    if not REPORT_PATH.exists():
        raise FileNotFoundError(
            f"Repair report not found: {REPORT_PATH}"
        )

    with REPORT_PATH.open("r", encoding="utf-8") as file:
        report = json.load(file)

    target_ids = set(report.get("target_ids", []))
    results = report.get("results", [])

    if not target_ids or not isinstance(results, list):
        raise ValueError("Repair report has no valid target results.")

    result_ids = {
        result.get("imdb_id")
        for result in results
        if isinstance(result, dict)
    }

    if result_ids != target_ids:
        raise ValueError(
            "The report is incomplete. "
            "Every target ID must have a recorded result."
        )

    retries = [
        result
        for result in results
        if result.get("status") == "retry"
    ]

    if retries:
        raise ValueError(
            f"{len(retries)} IDs still need retry. "
            "Resolve them before applying repairs."
        )

    distributor_by_id = {
        result["imdb_id"]: result["distributor"]
        for result in results
        if result.get("status") == "found"
        and is_valid_distributor(result.get("distributor"))
    }

    if not distributor_by_id:
        print("No valid distributors to apply.")
        return

    # Prepare modified payloads in memory first.
    updates = []
    total_updated = 0

    for item in loaded_files:
        payload = item["payload"]
        path = item["path"]
        changed = 0

        for record in payload["movies"]:
            imdb_id = record.get("imdb_id")

            if imdb_id not in distributor_by_id:
                continue

            # Never overwrite an existing valid distributor.
            if is_valid_distributor(record.get("distributor")):
                continue

            record["distributor"] = distributor_by_id[imdb_id]
            changed += 1

        if changed:
            updates.append(
                {
                    "path": path,
                    "payload": payload,
                    "changed": changed,
                }
            )
            total_updated += changed

    if not updates:
        print("No Bronze records require modification.")
        return

    # Create backups before modifying any original file.
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_dir = (
        ROOT
        / "data"
        / "repair_backups"
        / f"bom_distributors_{timestamp}"
    )

    backup_dir.mkdir(parents=True, exist_ok=False)

    for item in updates:
        path = item["path"]
        relative_path = path.relative_to(ROOT / "data")
        backup_path = backup_dir / relative_path

        backup_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, backup_path)

    print(f"Backups created: {backup_dir}")

    # Write only files that contain actual changes.
    for item in updates:
        atomic_write_json(
            item["path"],
            item["payload"],
        )

        print(
            f"Updated {item['changed']} records: "
            f"{item['path']}"
        )

    print("\nRepair applied successfully.")
    print(f"Updated records: {total_updated}")
    print(f"Updated files:   {len(updates)}")
    print(f"Backup folder:   {backup_dir}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Targeted BOM distributor repair."
    )

    parser.add_argument(
        "--scrape",
        action="store_true",
        help="Scrape missing distributors and save a report.",
    )

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Apply valid results from the saved report.",
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Limit the number of target IMDb IDs.",
    )

    args = parser.parse_args()

    if args.scrape and args.apply:
        parser.error("Use --scrape or --apply, not both.")

    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be greater than zero.")

    loaded_files = load_bom_files()

    print(f"BOM files loaded: {len(loaded_files)}")

    target_ids = identify_targets(loaded_files)

    print(f"Movies needing repair: {len(target_ids)}")

    if args.apply:
        apply_repairs(loaded_files)
        return

    if args.scrape:
        run_scrape(target_ids, args.limit)
        return

    print("\nPlan only. No files were modified.")
    print("Run with --scrape to start targeted extraction.")


if __name__ == "__main__":
    main()
