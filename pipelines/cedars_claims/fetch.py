"""Fetch CPUC CEDARS all-PA record-level claims downloads (2016-present).

CEDARS' portfolio-metrics page links directly to the server-rendered
record-level data page at /reports/record-level/all/, which exposes annual
ZIP download links for all Program Administrators.

If live discovery fails (e.g., network restriction or site redesign), this
script falls back to pipelines/cedars_claims/manifest.json and gracefully skips
any year folder that already contains a non-empty ZIP/CSV file (supporting
manual drops into data/raw/cedars_claims/{year}/).
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

BASE_URL = "https://cedars.cpuc.ca.gov"
PORTFOLIO_METRICS_URL = f"{BASE_URL}/reports/portfolio-metrics/"
RECORD_LEVEL_URL = f"{BASE_URL}/reports/record-level/all/"

REPO_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = REPO_ROOT / "data" / "raw" / "cedars_claims"
MANIFEST_PATH = Path(__file__).resolve().parent / "manifest.json"

CLAIMS_LINK_RE = re.compile(
    r"/reports/download-record-level-report/all_pas/(\d{4})/claims/?$"
)
SIZE_MB_RE = re.compile(r"~?(\d+(?:\.\d+)?)\s*MB", re.IGNORECASE)
DATA_EXTENSIONS = {".zip", ".csv", ".txt", ".tsv", ".psv"}
REQUEST_TIMEOUT = (15, 120)
CHUNK_SIZE = 1024 * 1024  # 1 MiB


def load_manifest() -> dict[str, Any]:
    if not MANIFEST_PATH.exists():
        return {
            "source_page": PORTFOLIO_METRICS_URL,
            "record_level_page": RECORD_LEVEL_URL,
            "files": [],
        }
    with MANIFEST_PATH.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def save_manifest(manifest: dict[str, Any]) -> None:
    with MANIFEST_PATH.open("w", encoding="utf-8") as fh:
        json.dump(manifest, fh, indent=2)
        fh.write("\n")


def discover_claims_links(
    session: requests.Session, min_year: int = 2016
) -> list[dict[str, Any]]:
    """Scrape direct all-PA claims download links from CEDARS."""
    record_level_url = RECORD_LEVEL_URL

    # Confirm the record-level link from the portfolio-metrics entry page if reachable.
    try:
        pm_resp = session.get(PORTFOLIO_METRICS_URL, timeout=REQUEST_TIMEOUT)
        pm_resp.raise_for_status()
        pm_soup = BeautifulSoup(pm_resp.text, "html.parser")
        for anchor in pm_soup.find_all("a", href=True):
            if "/reports/record-level/" in anchor["href"]:
                record_level_url = urljoin(BASE_URL, anchor["href"])
                break
    except requests.RequestException as exc:
        print(f"[warn] Could not fetch entry page ({exc}); trying {record_level_url}")

    resp = session.get(record_level_url, timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")

    discovered: dict[int, dict[str, Any]] = {}
    for anchor in soup.find_all("a", href=True):
        match = CLAIMS_LINK_RE.search(anchor["href"])
        if not match:
            continue
        year = int(match.group(1))
        if year < min_year:
            continue
        full_url = urljoin(BASE_URL, anchor["href"])
        size_match = SIZE_MB_RE.search(anchor.get_text(" ", strip=True))
        approx_size_mb = float(size_match.group(1)) if size_match else None
        if approx_size_mb is not None and approx_size_mb.is_integer():
            approx_size_mb = int(approx_size_mb)
        discovered[year] = {
            "year": year,
            "url": full_url,
            "filename": f"all_pas_confirmed_claims_records_{year}.zip",
            "approx_size_mb": approx_size_mb,
        }

    return [discovered[y] for y in sorted(discovered)]


def existing_local_files(year_dir: Path) -> list[Path]:
    """Return any non-empty raw data files already present for a year."""
    if not year_dir.exists():
        return []
    return sorted(
        p
        for p in year_dir.iterdir()
        if p.is_file()
        and p.suffix.lower() in DATA_EXTENSIONS
        and p.stat().st_size > 0
    )


def parse_content_disposition_filename(header_value: str | None) -> str | None:
    if not header_value:
        return None
    match = re.search(r'filename="?([^";]+)"?', header_value, re.IGNORECASE)
    return Path(match.group(1).strip()).name if match else None


def is_zip_file(path: Path) -> bool:
    with path.open("rb") as fh:
        return fh.read(4) == b"PK\x03\x04"


def download_year(
    session: requests.Session,
    entry: dict[str, Any],
    overwrite: bool = False,
) -> tuple[str, str]:
    """Download a single year's claims archive into data/raw/cedars_claims/{year}/."""
    year = int(entry["year"])
    url = entry["url"]
    default_filename = entry.get(
        "filename", f"all_pas_confirmed_claims_records_{year}.zip"
    )

    year_dir = RAW_DIR / str(year)
    year_dir.mkdir(parents=True, exist_ok=True)

    existing = existing_local_files(year_dir)
    if existing and not overwrite:
        names = ", ".join(
            f"{p.name} ({p.stat().st_size / (1024 * 1024):.1f} MB)" for p in existing
        )
        print(f"[skip] {year}: already present -> {names}")
        return ("skipped", existing[0].name)

    approx = entry.get("approx_size_mb")
    approx_str = f" (~{approx} MB)" if approx else ""
    print(f"[fetch] {year}: downloading {url}{approx_str}")

    with session.get(url, stream=True, timeout=REQUEST_TIMEOUT) as resp:
        resp.raise_for_status()
        content_type = resp.headers.get("Content-Type", "")
        filename = (
            parse_content_disposition_filename(resp.headers.get("Content-Disposition"))
            or default_filename
        )
        dest_path = year_dir / filename
        part_path = year_dir / f".{filename}.part"
        total_bytes = int(resp.headers.get("Content-Length") or 0)

        if "text/html" in content_type.lower():
            raise RuntimeError(
                f"Unexpected HTML response for {year} ({url}). "
                "The portal may require manual browser download."
            )

        downloaded = 0
        last_pct_printed = -10
        try:
            with part_path.open("wb") as out:
                for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
                    if not chunk:
                        continue
                    out.write(chunk)
                    downloaded += len(chunk)
                    if total_bytes > 0:
                        pct = int(downloaded * 100 / total_bytes)
                        if pct >= last_pct_printed + 25 or pct == 100:
                            print(
                                f"        {year}: {pct}% "
                                f"({downloaded / (1024 * 1024):.1f} / "
                                f"{total_bytes / (1024 * 1024):.1f} MB)"
                            )
                            last_pct_printed = pct

            if dest_path.suffix.lower() == ".zip" and not is_zip_file(part_path):
                raise RuntimeError(
                    f"Downloaded file for {year} does not have a valid ZIP header."
                )

            part_path.replace(dest_path)
        except Exception:
            if part_path.exists():
                part_path.unlink()
            raise

    print(
        f"[done]  {year}: saved {dest_path.name} "
        f"({dest_path.stat().st_size / (1024 * 1024):.1f} MB)"
    )
    return ("downloaded", dest_path.name)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Download CPUC CEDARS record-level claims files (2016-present)."
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--years",
        nargs="+",
        type=int,
        help="Specific program years to download (e.g. --years 2024 2025 2026).",
    )
    group.add_argument(
        "--latest",
        action="store_true",
        help="Download only the most recent available program year.",
    )
    group.add_argument(
        "--all",
        action="store_true",
        help="Download all available program years from --min-year to present.",
    )
    parser.add_argument(
        "--min-year",
        type=int,
        default=2016,
        help="Earliest program year to include during discovery (default: 2016).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Re-download files even if already present locally.",
    )
    parser.add_argument(
        "--offline-manifest",
        action="store_true",
        help="Use manifest.json directly without attempting live link discovery.",
    )
    parser.add_argument(
        "--update-manifest",
        action="store_true",
        help="Overwrite manifest.json with live discovered links.",
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": (
                "ca-energy-transition-pipeline/0.1 "
                "(+https://github.com/ofekmaya/ca-energy-transition)"
            )
        }
    )

    manifest = load_manifest()
    entries: list[dict[str, Any]] = []

    if not args.offline_manifest:
        try:
            entries = discover_claims_links(session, min_year=args.min_year)
            if entries:
                print(
                    f"[info] Discovered {len(entries)} claims download(s) "
                    f"from CEDARS ({entries[0]['year']}-{entries[-1]['year']})."
                )
                if args.update_manifest:
                    manifest["files"] = entries
                    save_manifest(manifest)
                    print(f"[info] Updated {MANIFEST_PATH}")
        except requests.RequestException as exc:
            print(f"[warn] Live link discovery failed: {exc}")

    if not entries:
        entries = [
            e for e in manifest.get("files", []) if int(e["year"]) >= args.min_year
        ]
        if not entries:
            print("[error] No download entries found from live page or manifest.json.")
            return 1
        print(f"[info] Using {len(entries)} entries from {MANIFEST_PATH.name}.")

    if args.latest:
        entries = [max(entries, key=lambda e: int(e["year"]))]
    elif args.years:
        wanted = set(args.years)
        entries = [e for e in entries if int(e["year"]) in wanted]
        missing = sorted(wanted - {int(e["year"]) for e in entries})
        if missing:
            print(f"[warn] Requested year(s) not listed on CEDARS/manifest: {missing}")

    if not entries:
        print("[error] No matching years to download.")
        return 1

    counts = {"downloaded": 0, "skipped": 0, "failed": 0}
    for entry in sorted(entries, key=lambda e: int(e["year"])):
        try:
            status, _ = download_year(session, entry, overwrite=args.overwrite)
            counts[status] += 1
        except Exception as exc:
            counts["failed"] += 1
            print(f"[error] {entry['year']}: {exc}")
            print(
                f"        Manual fallback: download from {entry['url']} and save to "
                f"{RAW_DIR / str(entry['year'])}/"
            )

    print(
        f"[summary] downloaded={counts['downloaded']} "
        f"skipped={counts['skipped']} failed={counts['failed']}"
    )
    return 1 if counts["failed"] > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
