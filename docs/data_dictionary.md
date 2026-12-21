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

## Source Schema: `cedars_claims`

Staging output: `data/staging/cedars_claims/program_year={year}/claims.parquet` (ZSTD-compressed Parquet, partitioned by `program_year`).

### Coverage & Schema Eras

- **Source:** CPUC CEDARS record-level confirmed claims (`https://cedars.cpuc.ca.gov/reports/record-level/all/`, linked from `/reports/portfolio-metrics/`).
- **Years loaded:** `2016`–`2026` (11 years, 9,591,261 rows total as of the initial load).
- **Raw schema eras** (both comma-delimited CSV inside annual ZIP archives):
  - **2016–2022:** 175 columns. Does not include precomputed `Total Expenditures`, `Rebates and Incentives`, `IOU AC Territory`, `Building Location`, or equity flags (`DAC Flag`, `HTR Flag`, `Underserved Flag`). `transform.py` derives `incentive_usd` and `total_expenditures_usd` from raw cost components to stay consistent across all years.
  - **2023–2026:** 341 columns. Adds `IOU AC Territory`, `Building Location`, `Total Expenditures`, `Rebates and Incentives`, `Program Costs`, and equity/targeting flags. (2026 ZIP also bundles `all_pas_participant_data_2026.csv`, which is excluded from the claims table.)

### Geographic Granularity Findings

Public all-PA CEDARS record-level claims downloads **do not contain `zip_code`, `county`, `city`, or census tract columns** in any year (`2016`–`2026`). Site-level/PII geographic identifiers are omitted by CPUC from public releases.

The finest geographic granularity available in `cedars_claims` is:
1. **`climate_zone`** (`100.0%` non-null across all 9,591,261 rows): California Building Climate Zones (`1`–`16`, including `3`, `3A`, `3B`), plus `System` for non-site-specific/statewide claims.
2. **`pa`** (`100.0%` non-null across all years): 19 Program Administrators (`AVA`, `BAY`, `CCR`, `EBCE`, `IREN`, `LCE`, `MCE`, `PCE`, `PGE`, `RCEA`, `RRN`, `SCE`, `SCG`, `SCP`, `SCR`, `SDGE`, `SDRN`, `SJCE`, `TCR`).
3. **`iou_ac_territory`** (`100.0%` non-null for `2023`–`2026`; `NULL` for `2016`–`2022`): 4 IOU avoided-cost territories (`PGE`, `SCE`, `SCG`, `SDGE`).

`zip_code` and `county` columns are retained in the staging schema as nullable `VARCHAR` fields so `geo_level` automatically resolves to `'zip'` or `'county'` if enriched/private files containing those columns are placed in `data/raw/cedars_claims/{year}/`.

### Staged Columns (59 columns)

| Column | Type | Years Available | Description / Source Mapping |
| :--- | :--- | :--- | :--- |
| `program_year` | `BIGINT` (Hive partition key) | 2016–2026 | Program reporting year (`Year` column; falls back to folder year). |
| `claim_id` | `VARCHAR` | 2016–2026 | Unique claim record identifier (`Claim ID`). |
| `pa` | `VARCHAR` | 2016–2026 | Program Administrator code (`PA`). |
| `iou_ac_territory` | `VARCHAR` | 2023–2026 | IOU avoided-cost territory (`IOU AC Territory`). |
| `prg_id` | `VARCHAR` | 2016–2026 | Program identifier (`Program ID`). |
| `program_name` | `VARCHAR` | 2016–2026 | Program name (`Program Name`). |
| `claim_year_quarter` | `VARCHAR` | 2016–2026 | Reporting quarter, e.g., `2026Q2` (`Claim Year Quarter`). |
| `sector` | `VARCHAR` | 2016–2026 | Primary sector (`Primary Sector`, falling back to `Program Sector` / `Target Sector` / `Measure Sector`). |
| `program_category` | `VARCHAR` | 2016–2026 | Program category (`Program Category`). |
| `delivery_type` | `VARCHAR` | 2016–2026 | Measure delivery type (`Delivery Type`). |
| `measure_code` | `VARCHAR` | 2016–2026 | Measure code (`Measure Code`). |
| `measure_description` | `VARCHAR` | 2016–2026 | Measure description (`Measure Description`). |
| `technology_group` | `VARCHAR` | 2016–2026 | Technology group (`Technology Group`). |
| `technology_type` | `VARCHAR` | 2016–2026 | Technology type (`Technology Type`). |
| `use_category` | `VARCHAR` | 2016–2026 | End-use category (`Use Category`). |
| `building_type` | `VARCHAR` | 2016–2026 | Building type (`Building Type`). |
| `climate_zone` | `VARCHAR` | 2016–2026 | California Building Climate Zone (`Climate Zone`; `1`–`16`, `3A`, `3B`, or `System`). |
| `building_location` | `VARCHAR` | 2023–2026 | Raw building location code (`Building Location`, e.g., `CZ10`, `3A`, `IOU`). |
| `zip_code` | `VARCHAR` | None in public files | Retained as `NULL` for schema compatibility with local ZIP-enriched inputs. |
| `county` | `VARCHAR` | None in public files | Retained as `NULL` for schema compatibility with local county-enriched inputs. |
| `normalizing_unit` | `VARCHAR` | 2016–2026 | Unit basis for `units` (`Normalizing Unit`, e.g., `Each`). |
| `dac_flag` | `VARCHAR` | 2023–2026 | Disadvantaged Community indicator (`DAC Flag`). |
| `htr_flag` | `VARCHAR` | 2023–2026 | Hard-to-Reach indicator (`HTR Flag`). |
| `underserved_flag` | `VARCHAR` | 2023–2026 | Underserved customer indicator (`Underserved Flag`). |
| `residential_li_flag` | `VARCHAR` | 2023–2026 | Residential low-income indicator (`Residential LI Flag`). |
| `public_k12_flag` | `VARCHAR` | 2023–2026 | Public K–12 indicator (`Public K12 Flag`). |
| `deemed_flag` | `VARCHAR` | 2016–2026 | Deemed measure indicator (`Deemed Flag`). |
| `custom_flag` | `VARCHAR` | 2016–2026 | Custom measure indicator (`Custom Flag`). |
| `upstream_flag` | `VARCHAR` | 2016–2026 | Upstream delivery indicator (`Upstream Flag`). |
| `midstream_flag` | `VARCHAR` | 2016–2026 | Midstream delivery indicator (`Midstream Flag`). |
| `downstream_flag` | `VARCHAR` | 2016–2026 | Downstream delivery indicator (`Downstream Flag`). |
| `direct_install_flag` | `VARCHAR` | 2016–2026 | Direct install indicator (`Direct Install`). |
| `end_user_rebate_usd` | `DOUBLE` | 2016–2026 | Direct customer rebate (`End User Rebate`). |
| `incentive_to_others_usd` | `DOUBLE` | 2016–2026 | Incentives paid to non-end-users (`Incentive to Others`). |
| `direct_install_labor_usd` | `DOUBLE` | 2016–2026 | Direct install labor cost (`Direct Install Labor`). |
| `direct_install_materials_usd` | `DOUBLE` | 2016–2026 | Direct install materials cost (`Direct Install Materials`). |
| `rebates_and_incentives_usd` | `DOUBLE` | 2023–2026 | Raw rollup column (`Rebates and Incentives`). |
| `program_cost_usd` | `DOUBLE` | 2016–2026 | Non-incentive allocated program cost (`Weighted Program Cost`; equals `Program Costs` in 2023–2026). |
| `total_expenditures_usd` | `DOUBLE` | 2016–2026 | `Total Expenditures` (2023–2026) or `incentive_usd + program_cost_usd` (2016–2022). |
| `gross_measure_cost_usd` | `DOUBLE` | 2016–2026 | Gross incremental/measure cost (`Gross Measure Cost`). |
| `total_system_benefit_usd` | `DOUBLE` | 2016–2026 | Total System Benefit (`Total System Benefit`). |
| `first_year_gross_kwh` | `DOUBLE` | 2016–2026 | First-year gross electricity savings (`First Year Gross kWh`). |
| `first_year_net_kwh` | `DOUBLE` | 2016–2026 | First-year net electricity savings (`First Year Net kWh`). |
| `first_year_gross_kw` | `DOUBLE` | 2016–2026 | First-year gross peak demand reduction (`First Year Gross kW`). |
| `first_year_net_kw` | `DOUBLE` | 2016–2026 | First-year net peak demand reduction (`First Year Net kW`). |
| `first_year_gross_therm` | `DOUBLE` | 2016–2026 | First-year gross gas savings (`First Year Gross Therm`). |
| `first_year_net_therm` | `DOUBLE` | 2016–2026 | First-year net gas savings (`First Year Net Therm`). |
| `lifecycle_gross_kwh` | `DOUBLE` | 2016–2026 | Lifecycle gross electricity savings (`Lifecycle Gross kWh`). |
| `lifecycle_net_kwh` | `DOUBLE` | 2016–2026 | Lifecycle net electricity savings (`Lifecycle Net kWh`). |
| `lifecycle_gross_therm` | `DOUBLE` | 2016–2026 | Lifecycle gross gas savings (`Lifecycle Gross Therm`). |
| `lifecycle_net_therm` | `DOUBLE` | 2016–2026 | Lifecycle net gas savings (`Lifecycle Net Therm`). |
| `units` | `DOUBLE` | 2016–2026 | Claimed measure units (`Number of Units`). |
| `incentive_usd` | `DOUBLE` | 2016–2026 | Standardized total incentives/rebates/DI (`Rebates and Incentives` in 2023–2026; sum of `end_user_rebate_usd` + `incentive_to_others_usd` + `direct_install_labor_usd` + `direct_install_materials_usd` in 2016–2022). |
| `kwh_savings` | `DOUBLE` | 2016–2026 | Primary standardized electricity savings (`first_year_net_kwh`). |
| `therm_savings` | `DOUBLE` | 2016–2026 | Primary standardized gas savings (`first_year_net_therm`). |
| `geo_level` | `VARCHAR` | 2016–2026 | Finest non-null geographic key on the record (`'zip'` > `'county'` > `'climate_zone'` > `'pa'` > `'state'`). Currently `'climate_zone'` for 100% of public rows. |
| `geo_id` | `VARCHAR` | 2016–2026 | Identifier corresponding to `geo_level`. |
| `source_system` | `VARCHAR` | 2016–2026 | Constant `'cedars_claims'`. |
| `source_file` | `VARCHAR` | 2016–2026 | Source archive and CSV lineage (`<zip>::<csv>`). |

**Accounting identity:** `total_expenditures_usd = incentive_usd + program_cost_usd` (avoid double-counting `incentive_usd` alongside `total_expenditures_usd` when aggregating funding streams).
