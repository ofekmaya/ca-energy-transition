# Data Dictionary

This document defines the shared core keys used across staging and mart tables to harmonize California energy transition datasets (2016–present) across sources, geographies, and program years.

## Shared Keys

| Column | Type | Nullable | Description | Notes / Examples |
| :--- | :--- | :--- | :--- | :--- |
| `program_year` | `INTEGER` | No | Four-digit calendar/program reporting year attributed to the funding or adoption record. Enables consistent aggregation across all sources from `2016` to present. | `2016`, `2021`, `2024` |
| `geo_level` | `VARCHAR` | No | Geographic resolution of the record, preserved at the finest granularity available from the source system. | e.g., `census_tract`, `zip`, `city`, `county`, `utility_territory`, `climate_zone`, `state` |
| `geo_id` | `VARCHAR` | No | Standardized identifier corresponding to `geo_level`. Stored as a string to preserve leading zeros (e.g., ZIP codes and FIPS codes). | e.g., `06001400100`, `94704`, `06001`, `PG&E`, `CA` |
| `source_system` | `VARCHAR` | No | Canonical identifier for the originating Phase 1 pipeline / dataset. | `cedars_claims`, `cedars_narratives`, `tech_clean_ca`, `pou_utilities`, `state_climate_funds` |
| `funding_amount_usd` | `DOUBLE` / `DECIMAL(18, 2)` | Yes | Funding, incentive, budget, or expenditure amount normalized to nominal U.S. dollars for the given record. | Null when a source reports adoption counts without associated dollars. Document exact basis (budgeted vs. encumbered vs. disbursed/paid) in source-specific schemas. |
| `adoption_metric` | `VARCHAR` / `DOUBLE` | Yes | Standardized indicator or measure of technology/program adoption associated with the record (e.g., unit counts, kW/kWh/therms saved, households served). | Exact unit and metric name should be paired with source-specific metadata (e.g., `adoption_metric_name`, `adoption_unit`, `adoption_value`) as mart schemas are finalized. |

## Modeling Conventions

- **Preserve finest granularity:** Retain the lowest `geo_level` supported by each source rather than pre-aggregating during ingestion.
- **String geographic identifiers:** Keep `geo_id` typed as text (`VARCHAR`) so leading zeros in ZIP codes, county FIPS codes, and census tracts are never truncated.
- **Program-year alignment:** Every mart table must support rollup to `program_year` and `source_system` without double-counting.
- **Local-only data:** Underlying raw, staging, and mart files remain local and excluded from Git; commit only code, schemas, and documentation.
