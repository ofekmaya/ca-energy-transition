"""Transform raw CPUC CEDARS record-level claims into year-partitioned Parquet.

Reads all ZIP, CSV, TXT, TSV, or PSV files from data/raw/cedars_claims/{year}/,
auto-detects delimiters (comma vs. pipe), handles schema drift across program
years (2016-present) by normalizing headers to snake_case and mapping known
aliases, and writes clean year-partitioned Parquet files to:

    data/staging/cedars_claims/program_year={year}/claims.parquet
"""

from __future__ import annotations

import argparse
import csv
import re
import shutil
import sys
import tempfile
import zipfile
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = REPO_ROOT / "data" / "raw" / "cedars_claims"
STAGING_DIR = REPO_ROOT / "data" / "staging" / "cedars_claims"

SUPPORTED_EXTS = {".zip", ".csv", ".txt", ".tsv", ".psv"}
SKIP_NAME_TOKENS = ("participant_data", "participant", "readme", "dictionary", "metadata")

# Ordered alias lists for standardized snake_case column names across years.
# First match present in a source file is used.
TEXT_COLUMN_ALIASES: dict[str, list[str]] = {
    "claim_id": ["claim_id", "claimid"],
    "pa": ["pa", "program_administrator", "program_admin"],
    "iou_ac_territory": ["iou_ac_territory", "iou_territory", "ac_territory"],
    "prg_id": ["program_id", "prg_id", "prgid"],
    "program_name": ["program_name", "prg_name", "prgname"],
    "claim_year_quarter": ["claim_year_quarter", "claim_yr_qtr", "claim_quarter"],
    "sector": [
        "primary_sector",
        "program_sector",
        "sector",
        "target_sector",
        "measure_sector",
    ],
    "program_category": ["program_category", "prg_category"],
    "delivery_type": ["delivery_type", "deliv_type"],
    "measure_code": ["measure_code", "meas_code", "cmpa_measure_code"],
    "measure_description": [
        "measure_description",
        "meas_description",
        "meas_desc",
    ],
    "technology_group": ["technology_group", "tech_group"],
    "technology_type": ["technology_type", "tech_type"],
    "use_category": ["use_category", "use_cat"],
    "building_type": ["building_type", "bldg_type"],
    "climate_zone": ["climate_zone", "cz", "bldg_cz"],
    "building_location": ["building_location", "bldg_loc", "bldg_location"],
    "zip_code": [
        "zip_code",
        "zip",
        "site_zip",
        "site_zip_code",
        "zipcode",
        "postal_code",
    ],
    "county": ["county", "site_county"],
    "normalizing_unit": ["normalizing_unit", "norm_unit"],
    "dac_flag": ["dac_flag", "dac"],
    "htr_flag": ["htr_flag", "htr"],
    "underserved_flag": ["underserved_flag", "underserved"],
    "residential_li_flag": ["residential_li_flag"],
    "public_k12_flag": ["public_k12_flag"],
    "deemed_flag": ["deemed_flag"],
    "custom_flag": ["custom_flag"],
    "upstream_flag": ["upstream_flag"],
    "midstream_flag": ["midstream_flag"],
    "downstream_flag": ["downstream_flag"],
    "direct_install_flag": ["direct_install", "direct_install_flag"],
}

NUMERIC_COLUMN_ALIASES: dict[str, list[str]] = {
    "end_user_rebate_usd": ["end_user_rebate", "end_user_rebates", "rebate"],
    "incentive_to_others_usd": ["incentive_to_others", "inc_to_others"],
    "direct_install_labor_usd": ["direct_install_labor", "di_labor"],
    "direct_install_materials_usd": ["direct_install_materials", "di_materials"],
    "rebates_and_incentives_usd": [
        "rebates_and_incentives",
        "total_incentives",
        "incentive_usd",
        "incentives",
    ],
    "program_cost_usd": [
        "weighted_program_cost",
        "program_costs",
        "program_cost",
        "prog_cost",
    ],
    "total_expenditures_usd": [
        "total_expenditures",
        "total_program_cost",
        "total_cost",
    ],
    "gross_measure_cost_usd": ["gross_measure_cost", "gmc"],
    "total_system_benefit_usd": ["total_system_benefit", "tsb"],
    "first_year_gross_kwh": [
        "first_year_gross_kwh",
        "first_yr_gross_kwh",
        "gross_kwh_1st_yr",
        "yr1_gross_kwh",
        "k_wh_gross_1st_yr",
    ],
    "first_year_net_kwh": [
        "first_year_net_kwh",
        "first_yr_net_kwh",
        "net_kwh_1st_yr",
        "yr1_net_kwh",
    ],
    "first_year_gross_kw": [
        "first_year_gross_kw",
        "first_yr_gross_kw",
        "gross_kw_1st_yr",
    ],
    "first_year_net_kw": [
        "first_year_net_kw",
        "first_yr_net_kw",
        "net_kw_1st_yr",
    ],
    "first_year_gross_therm": [
        "first_year_gross_therm",
        "first_year_gross_therms",
        "first_yr_gross_therm",
        "gross_therm_1st_yr",
    ],
    "first_year_net_therm": [
        "first_year_net_therm",
        "first_year_net_therms",
        "first_yr_net_therm",
        "net_therm_1st_yr",
    ],
    "lifecycle_gross_kwh": ["lifecycle_gross_kwh", "lc_gross_kwh"],
    "lifecycle_net_kwh": ["lifecycle_net_kwh", "lc_net_kwh"],
    "lifecycle_gross_therm": [
        "lifecycle_gross_therm",
        "lifecycle_gross_therms",
        "lc_gross_therm",
    ],
    "lifecycle_net_therm": [
        "lifecycle_net_therm",
        "lifecycle_net_therms",
        "lc_net_therm",
    ],
    "units": [
        "number_of_units",
        "num_units",
        "units",
        "installed_number_units",
        "qty",
    ],
}

YEAR_ALIASES = ["year", "program_year", "prg_year", "prgyear", "claim_year", "yr"]


ACRONYM_FIXES: list[tuple[str, str]] = [
    ("k_wh", "kwh"),
    ("k_w", "kw"),
    ("i_ou", "iou"),
    ("c_o2", "co2"),
    ("n_ox", "nox"),
    ("e_ul", "eul"),
    ("r_ul", "rul"),
    ("n_tg", "ntg"),
    ("t_rc", "trc"),
    ("p_ac", "pac"),
    ("r_im", "rim"),
    ("p_a", "pa"),
    ("p_v", "pv"),
    ("s_cb", "scb"),
    ("s_ch", "sch"),
    ("c_mpa", "cmpa"),
    ("n_mec", "nmec"),
    ("d_eer", "deer"),
    ("d_ac", "dac"),
    ("h_tr", "htr"),
    ("c_z", "cz"),
]


def to_snake_case(name: str) -> str:
    """Normalize a raw CSV header name to clean snake_case."""
    cleaned = name.lstrip("\ufeff").strip()
    cleaned = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", cleaned)
    cleaned = re.sub(r"[^a-zA-Z0-9]+", "_", cleaned)
    cleaned = cleaned.strip("_").lower()
    # Fix acronym splits from camelCase conversion using whole-token boundaries.
    for split_tok, merged in ACRONYM_FIXES:
        cleaned = re.sub(rf"(^|_){split_tok}(_|$)", rf"\1{merged}\2", cleaned)
    return cleaned


def detect_delimiter(path: Path) -> str:
    """Detect whether a delimited file uses comma, pipe, or tab."""
    if path.suffix.lower() == ".psv":
        return "|"
    if path.suffix.lower() == ".tsv":
        return "\t"

    with path.open("r", encoding="utf-8", errors="replace", newline="") as fh:
        sample = fh.read(65536)

    lines = [ln for ln in sample.splitlines() if ln.strip()]
    if not lines:
        return ","

    header = lines[0]
    pipe_count = header.count("|")
    comma_count = header.count(",")
    tab_count = header.count("\t")

    if pipe_count > comma_count and pipe_count > tab_count:
        return "|"
    if tab_count > comma_count and tab_count > pipe_count:
        return "\t"

    try:
        dialect = csv.Sniffer().sniff(sample[:8192], delimiters=[",", "|", "\t"])
        if dialect.delimiter in (",", "|", "\t"):
            return dialect.delimiter
    except csv.Error:
        pass
    return ","


def sql_quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def sql_quote_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def find_raw_claims_sources(year_dir: Path) -> list[Path]:
    """Return raw ZIP or delimited files in a year directory."""
    return sorted(
        p
        for p in year_dir.iterdir()
        if p.is_file()
        and p.suffix.lower() in SUPPORTED_EXTS
        and not p.name.startswith(".")
        and p.stat().st_size > 0
    )


def extract_claims_files(source: Path, temp_dir: Path) -> list[tuple[Path, str]]:
    """Return list of (local_csv_path, lineage_name) for a raw file or ZIP."""
    if source.suffix.lower() != ".zip":
        return [(source, source.name)]

    extracted: list[tuple[Path, str]] = []
    with zipfile.ZipFile(source, "r") as zf:
        members = [
            info
            for info in zf.infolist()
            if not info.is_dir()
            and Path(info.filename).suffix.lower() in {".csv", ".txt", ".tsv", ".psv"}
            and not Path(info.filename).name.startswith(".")
        ]
        # Prefer explicit claims files; exclude auxiliary participant tables.
        claim_members = [
            info
            for info in members
            if not any(tok in Path(info.filename).name.lower() for tok in SKIP_NAME_TOKENS)
        ]
        if not claim_members:
            claim_members = members

        for info in claim_members:
            out_path = temp_dir / Path(info.filename).name
            with zf.open(info, "r") as src, out_path.open("wb") as dst:
                shutil.copyfileobj(src, dst)
            extracted.append((out_path, f"{source.name}::{info.filename}"))
    return extracted


def build_column_lookup(raw_cols: list[str]) -> dict[str, str]:
    """Map normalized snake_case name -> original raw column name (first wins)."""
    lookup: dict[str, str] = {}
    for col in raw_cols:
        norm = to_snake_case(col)
        if norm and norm not in lookup:
            lookup[norm] = col
    return lookup


def pick_col(lookup: dict[str, str], aliases: list[str]) -> str | None:
    for alias in aliases:
        if alias in lookup:
            return lookup[alias]
    return None


def text_expr(col: str | None) -> str:
    if col is None:
        return "CAST(NULL AS VARCHAR)"
    ident = sql_quote_ident(col)
    return f"NULLIF(TRIM({ident}), '')"


def num_expr(col: str | None) -> str:
    if col is None:
        return "CAST(NULL AS DOUBLE)"
    ident = sql_quote_ident(col)
    return f"TRY_CAST(NULLIF(REPLACE(TRIM({ident}), ',', ''), '') AS DOUBLE)"


def build_select_sql(
    csv_path: Path,
    delim: str,
    raw_cols: list[str],
    folder_year: int,
    lineage_name: str,
) -> str:
    """Build DuckDB SELECT SQL mapping a raw CSV file to the canonical schema."""
    lookup = build_column_lookup(raw_cols)

    year_col = pick_col(lookup, YEAR_ALIASES)
    if year_col is not None:
        yr_sql = (
            f"COALESCE(TRY_CAST(NULLIF(TRIM({sql_quote_ident(year_col)}), '') "
            f"AS INTEGER), {folder_year})"
        )
    else:
        yr_sql = str(folder_year)

    select_parts: list[str] = [f"{yr_sql} AS program_year"]

    # Map text fields
    resolved_text: dict[str, str | None] = {}
    for target, aliases in TEXT_COLUMN_ALIASES.items():
        raw_col = pick_col(lookup, aliases)
        resolved_text[target] = raw_col
        select_parts.append(f"{text_expr(raw_col)} AS {target}")

    # Map numeric fields
    resolved_num: dict[str, str | None] = {}
    for target, aliases in NUMERIC_COLUMN_ALIASES.items():
        raw_col = pick_col(lookup, aliases)
        resolved_num[target] = raw_col
        select_parts.append(f"{num_expr(raw_col)} AS {target}")

    # Derived standardized funding columns matching pipeline requirements:
    # - incentive_usd: Rebates and Incentives if present (2023+); else sum of
    #   end_user_rebate + incentive_to_others + direct_install_labor + direct_install_materials (2016-2022).
    reb_col = resolved_num["rebates_and_incentives_usd"]
    comp_cols = [
        resolved_num["end_user_rebate_usd"],
        resolved_num["incentive_to_others_usd"],
        resolved_num["direct_install_labor_usd"],
        resolved_num["direct_install_materials_usd"],
    ]
    if reb_col is not None:
        incentive_sql = num_expr(reb_col)
    elif any(c is not None for c in comp_cols):
        terms = [f"COALESCE({num_expr(c)}, 0.0)" for c in comp_cols if c is not None]
        incentive_sql = "(" + " + ".join(terms) + ")"
    else:
        incentive_sql = "CAST(NULL AS DOUBLE)"
    select_parts.append(f"{incentive_sql} AS incentive_usd")

    # Ensure total_expenditures_usd is populated for 2016-2022 (where the raw
    # 'Total Expenditures' column did not yet exist) via incentive_usd + program_cost_usd.
    total_exp_col = resolved_num["total_expenditures_usd"]
    prog_cost_col = resolved_num["program_cost_usd"]
    if total_exp_col is None and prog_cost_col is not None and incentive_sql != "CAST(NULL AS DOUBLE)":
        total_exp_fallback_sql = (
            f"({incentive_sql} + COALESCE({num_expr(prog_cost_col)}, 0.0)) "
            f"AS total_expenditures_usd"
        )
        select_parts = [
            total_exp_fallback_sql if p.endswith(" AS total_expenditures_usd") else p
            for p in select_parts
        ]

    # Standardized primary savings columns (First Year Net, matching portfolio reporting)
    if resolved_num["first_year_net_kwh"] is not None:
        kwh_sql = num_expr(resolved_num["first_year_net_kwh"])
    elif resolved_num["first_year_gross_kwh"] is not None:
        kwh_sql = num_expr(resolved_num["first_year_gross_kwh"])
    else:
        kwh_sql = "CAST(NULL AS DOUBLE)"
    select_parts.append(f"{kwh_sql} AS kwh_savings")

    if resolved_num["first_year_net_therm"] is not None:
        therm_sql = num_expr(resolved_num["first_year_net_therm"])
    elif resolved_num["first_year_gross_therm"] is not None:
        therm_sql = num_expr(resolved_num["first_year_gross_therm"])
    else:
        therm_sql = "CAST(NULL AS DOUBLE)"
    select_parts.append(f"{therm_sql} AS therm_savings")

    # Cross-source shared keys (see docs/data_dictionary.md)
    zip_sql = text_expr(resolved_text["zip_code"])
    county_sql = text_expr(resolved_text["county"])
    cz_sql = text_expr(resolved_text["climate_zone"])
    pa_sql = text_expr(resolved_text["pa"])

    geo_level_sql = (
        f"CASE "
        f"WHEN {zip_sql} IS NOT NULL THEN 'zip' "
        f"WHEN {county_sql} IS NOT NULL THEN 'county' "
        f"WHEN {cz_sql} IS NOT NULL THEN 'climate_zone' "
        f"WHEN {pa_sql} IS NOT NULL THEN 'pa' "
        f"ELSE 'state' END"
    )
    geo_id_sql = (
        f"CASE "
        f"WHEN {zip_sql} IS NOT NULL THEN LPAD({zip_sql}, 5, '0') "
        f"WHEN {county_sql} IS NOT NULL THEN {county_sql} "
        f"WHEN {cz_sql} IS NOT NULL THEN {cz_sql} "
        f"WHEN {pa_sql} IS NOT NULL THEN {pa_sql} "
        f"ELSE 'CA' END"
    )
    select_parts.append(f"{geo_level_sql} AS geo_level")
    select_parts.append(f"{geo_id_sql} AS geo_id")
    select_parts.append("'cedars_claims' AS source_system")
    select_parts.append(f"{sql_quote_str(lineage_name)} AS source_file")

    read_sql = (
        f"read_csv({sql_quote_str(str(csv_path))}, "
        f"delim={sql_quote_str(delim)}, "
        f"header=true, "
        f"all_varchar=true, "
        f"null_padding=true, "
        f"strict_mode=false)"
    )
    return f"SELECT {', '.join(select_parts)} FROM {read_sql}"


def inspect_columns(con: duckdb.DuckDBPyConnection, csv_path: Path, delim: str) -> list[str]:
    read_sql = (
        f"read_csv({sql_quote_str(str(csv_path))}, "
        f"delim={sql_quote_str(delim)}, "
        f"header=true, "
        f"all_varchar=true, "
        f"null_padding=true, "
        f"strict_mode=false)"
    )
    desc = con.execute(f"DESCRIBE SELECT * FROM {read_sql}").fetchall()
    return [row[0] for row in desc]


def transform_year(year: int, overwrite: bool = False) -> bool:
    """Transform all raw claim files for a single year into partitioned Parquet."""
    year_dir = RAW_DIR / str(year)
    if not year_dir.exists():
        print(f"[skip] {year}: raw folder not found ({year_dir})")
        return False

    sources = find_raw_claims_sources(year_dir)
    if not sources:
        print(f"[skip] {year}: no raw ZIP/CSV files found in {year_dir}")
        return False

    out_dir = STAGING_DIR / f"program_year={year}"
    out_path = out_dir / "claims.parquet"
    if out_path.exists() and not overwrite:
        print(
            f"[skip] {year}: staging parquet already exists "
            f"({out_path.stat().st_size / (1024 * 1024):.1f} MB). Use --overwrite to rebuild."
        )
        return True

    print(f"[transform] {year}: processing {len(sources)} source file(s)...")
    con = duckdb.connect()
    try:
        with tempfile.TemporaryDirectory(prefix=f"cedars_{year}_") as tmp_str:
            tmp_dir = Path(tmp_str)
            select_queries: list[str] = []
            for source in sources:
                extracted = extract_claims_files(source, tmp_dir)
                for csv_path, lineage in extracted:
                    delim = detect_delimiter(csv_path)
                    delim_label = {"|": "pipe", "\t": "tab", ",": "comma"}.get(
                        delim, repr(delim)
                    )
                    raw_cols = inspect_columns(con, csv_path, delim)
                    print(
                        f"            {lineage}: {len(raw_cols)} cols, "
                        f"delim={delim_label}"
                    )
                    lookup = build_column_lookup(raw_cols)
                    has_zip = pick_col(lookup, TEXT_COLUMN_ALIASES["zip_code"]) is not None
                    has_cz = pick_col(lookup, TEXT_COLUMN_ALIASES["climate_zone"]) is not None
                    has_pa = pick_col(lookup, TEXT_COLUMN_ALIASES["pa"]) is not None
                    print(
                        f"            geo columns present -> "
                        f"zip_code={has_zip}, climate_zone={has_cz}, pa={has_pa}"
                    )
                    select_queries.append(
                        build_select_sql(csv_path, delim, raw_cols, year, lineage)
                    )

            if not select_queries:
                print(f"[warn] {year}: no claim CSVs found inside raw sources.")
                return False

            union_sql = " UNION ALL ".join(select_queries)
            out_dir.mkdir(parents=True, exist_ok=True)
            tmp_out = out_dir / ".claims.parquet.tmp"
            con.execute(
                f"COPY ({union_sql}) TO {sql_quote_str(str(tmp_out))} "
                f"(FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            tmp_out.replace(out_path)

            row_count = con.execute(
                f"SELECT count(*) FROM read_parquet({sql_quote_str(str(out_path))})"
            ).fetchone()[0]
            size_mb = out_path.stat().st_size / (1024 * 1024)
            print(f"[done]      {year}: {row_count:,} rows -> {out_path} ({size_mb:.1f} MB)")
            return True
    finally:
        con.close()


def discover_raw_years() -> list[int]:
    if not RAW_DIR.exists():
        return []
    years: list[int] = []
    for child in RAW_DIR.iterdir():
        if child.is_dir() and re.fullmatch(r"\d{4}", child.name):
            years.append(int(child.name))
    return sorted(years)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Transform raw CEDARS claims archives into year-partitioned Parquet."
    )
    parser.add_argument(
        "--years",
        nargs="+",
        type=int,
        help="Specific program years to transform (default: all years in data/raw/cedars_claims/).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Rebuild staging Parquet even if it already exists.",
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()
    years = sorted(args.years) if args.years else discover_raw_years()
    if not years:
        print(f"[error] No year directories found in {RAW_DIR}")
        return 1

    ok = 0
    for year in years:
        if transform_year(year, overwrite=args.overwrite):
            ok += 1

    print(f"[summary] transformed_or_present={ok}/{len(years)} year(s)")
    return 0 if ok > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
