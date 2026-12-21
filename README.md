# California Energy Transition Data Pipeline

A local data engineering pipeline for tracking California's energy transition funding streams and technology adoption from **2016 to present** at the finest available geographic granularity, designed to aggregate cleanly to `program_year`.

## Project Goal

Consolidate disparate California utility, market-transformation, and public climate-funding datasets into consistent, analysis-ready tables that enable comparison of funding and adoption across programs, geographies, and time (`program_year`).

## Phase 1 Data Sources

1. **CEDARS Record-Level Claims** (`cedars_claims`) — CPUC California Energy Data and Reporting System record-level energy efficiency claims.
2. **CEDARS PA Annual Reports** (`cedars_narratives`) — Program Administrator annual narrative reports published via CEDARS.
3. **TECH Clean California** (`tech_clean_ca`) — Statewide heat pump and electrification incentive and adoption tracking data.
4. **Municipal Utility / POU Budgets** (`pou_utilities`) — Publicly Owned Utility (POU) energy efficiency and clean energy program budgets and reporting.
5. **State Energy & Climate Funding** (`state_climate_funds`) — State-level energy and climate investment streams.

## Repository Structure

```text
ca-energy-transition/
├── data/
│   ├── raw/                     # Unmodified source downloads (local only)
│   │   ├── cedars_claims/
│   │   ├── cedars_narratives/
│   │   ├── tech_clean_ca/
│   │   ├── pou_utilities/
│   │   └── state_climate_funds/
│   ├── staging/                 # Cleaned, standardized intermediate datasets (local only)
│   └── marts/                   # Curated, cross-source analytical tables (local only)
├── pipelines/                   # Ingestion, parsing, and transformation code by source
│   ├── cedars_claims/
│   ├── cedars_narratives/
│   ├── tech_clean_ca/
│   ├── pou_utilities/
│   └── state_climate_funds/
├── schemas/                     # Table schemas, contracts, and validation definitions
├── docs/                        # Documentation, including data_dictionary.md
├── .gitignore
├── requirements.txt
└── README.md
```

## Data Handling Rule

**Raw and processed data stay local and are never committed to GitHub.**

- All files inside `data/raw/`, `data/staging/`, and `data/marts/` (other than `.gitkeep` placeholders) are ignored by Git.
- Common data, archive, document, and database formats (`*.csv`, `*.xlsx`, `*.xls`, `*.zip`, `*.parquet`, `*.pdf`, `*.duckdb`, `*.db`) are globally ignored.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Documentation

- See [docs/data_dictionary.md](docs/data_dictionary.md) for shared cross-source key definitions.
