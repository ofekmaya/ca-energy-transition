"""Validate staged CEDARS record-level claims Parquet files using DuckDB.

Prints a year-by-year summary table showing:
  - program_year
  - row counts
  - total incentives (incentive_usd), program costs (program_cost_usd), and
    total expenditures (total_expenditures_usd)
  - % of rows with non-null zip_code, climate_zone, and pa
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[2]
STAGING_DIR = REPO_ROOT / "data" / "staging" / "cedars_claims"


def format_currency(val: float | None) -> str:
    if val is None:
        return "N/A"
    return f"${val:,.0f}"


def format_pct(val: float | None) -> str:
    if val is None:
        return "0.0%"
    return f"{val:.1f}%"


def main() -> int:
    parquet_files = sorted(STAGING_DIR.glob("program_year=*/claims.parquet"))
    if not parquet_files:
        print(f"[error] No Parquet files found under {STAGING_DIR}")
        return 1

    glob_pattern = str(STAGING_DIR / "program_year=*" / "claims.parquet")
    con = duckdb.connect()
    try:
        rows = con.execute(
            f"""
            SELECT
                program_year,
                COUNT(*) AS row_count,
                SUM(incentive_usd) AS total_incentive_usd,
                SUM(program_cost_usd) AS total_program_cost_usd,
                SUM(total_expenditures_usd) AS total_expenditures_usd,
                100.0 * COUNT(zip_code) / COUNT(*) AS pct_zip_code,
                100.0 * COUNT(climate_zone) / COUNT(*) AS pct_climate_zone,
                100.0 * COUNT(pa) / COUNT(*) AS pct_pa
            FROM read_parquet('{glob_pattern}', hive_partitioning=true)
            GROUP BY program_year
            ORDER BY program_year
            """
        ).fetchall()

        totals = con.execute(
            f"""
            SELECT
                COUNT(*) AS row_count,
                SUM(incentive_usd) AS total_incentive_usd,
                SUM(program_cost_usd) AS total_program_cost_usd,
                SUM(total_expenditures_usd) AS total_expenditures_usd,
                100.0 * COUNT(zip_code) / COUNT(*) AS pct_zip_code,
                100.0 * COUNT(climate_zone) / COUNT(*) AS pct_climate_zone,
                100.0 * COUNT(pa) / COUNT(*) AS pct_pa
            FROM read_parquet('{glob_pattern}', hive_partitioning=true)
            """
        ).fetchone()
    finally:
        con.close()

    headers = [
        "Year",
        "Rows",
        "Incentives (USD)",
        "Program Cost (USD)",
        "Total Exp. (USD)",
        "zip_code %",
        "climate_zone %",
        "pa %",
    ]
    table_rows = [
        [
            str(r[0]),
            f"{r[1]:,}",
            format_currency(r[2]),
            format_currency(r[3]),
            format_currency(r[4]),
            format_pct(r[5]),
            format_pct(r[6]),
            format_pct(r[7]),
        ]
        for r in rows
    ]
    total_row = [
        "TOTAL",
        f"{totals[0]:,}",
        format_currency(totals[1]),
        format_currency(totals[2]),
        format_currency(totals[3]),
        format_pct(totals[4]),
        format_pct(totals[5]),
        format_pct(totals[6]),
    ]

    all_rows = [headers] + table_rows + [total_row]
    widths = [max(len(row[i]) for row in all_rows) for i in range(len(headers))]

    def fmt_line(row: list[str]) -> str:
        cells = [
            row[0].ljust(widths[0]),
            *[row[i].rjust(widths[i]) for i in range(1, len(row))],
        ]
        return " | ".join(cells)

    sep = "-+-".join("-" * w for w in widths)
    print(f"\nCEDARS Record-Level Claims Staging Validation ({len(rows)} year(s))")
    print(fmt_line(headers))
    print(sep)
    for r in table_rows:
        print(fmt_line(r))
    print(sep)
    print(fmt_line(total_row))
    print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
