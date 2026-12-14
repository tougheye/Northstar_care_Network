# Northstar Care Network

Northstar Care Network is a Databricks lakehouse that brings six public healthcare datasets together so a compliance or network-management team can see who is billing, who is being paid, and who shouldn't be. 

## The Business Problem

Health plans and provider networks need to know which providers are receiving payments and whether any of them appear on federal exclusion lists. Paying an excluded provider is a compliance risk. The data needed to check this is spread across sources with different formats, identifiers, and refresh schedules: payment files with 3.5+ million rows, a 331-column provider registry, an exclusion list, and a paged government API. Northstar lands those sources, standardizes them to a common provider key (NPI), keeps bad records for review instead of dropping them, and tracks changes over time, so the checks can be run on one governed set of tables.

## Questions the Platform Answers

**Answerable today from the silver layer**

- How much was paid to providers, by specialty and county, in the payment data?
- Which payment records failed quality checks (missing amount, specialty, or NPI), and why?
- Which individuals are currently on the exclusion list, and what are their exclusion dates? (Clerical and sales-type specialties are removed so the list reflects clinical exclusions.)
- How has a provider's CMS service and billing record changed over time? (SCD Type 2 history.)

**Planned for the gold layer (not built yet; see Gold Layer below)**

- Which providers who received payments are currently excluded, and when did the exclusion start?
- What are total and average payments by specialty, county, payer, and program year, adjusted for excluded providers?
- What does a single conformed profile of a provider look like across the registry, provider-compare data, and payments?

## Architecture

The project follows a **medallion architecture** (bronze → silver → gold) on Unity Catalog, built with serverless **Lakeflow Spark Declarative Pipelines (SDP)**, Auto Loader ingestion from UC volumes, the data.cms.gov REST API, and a **Declarative Automation Bundle (DAB)** for deployment. Bronze and silver are built. Gold is designed but not yet materialized.

## Architecture at a Glance

```
UC Volumes + data.cms.gov API          Silver (typed, cleansed)          Gold (planned)
┌──────────────────────────┐   ┌──────────────────────────────┐   ┌──────────────────────────────┐
│ Bronze (raw as landed)    │ → │ northstar_catalog_silver      │ → │ northstar_catalog_gold        │
│ northstar_network_bronze  │   │ payment_data_silver          │   │ dim_provider                  │
│ (Auto Loader / append)   │   │ exclude_indiv_silver         │   │ fact_provider_payments        │
└──────────────────────────┘   │ cms_prov_comp_silver          │   │ provider_exclusion_flags      │
                                │ cms_provider_api_silver       │   │ provider_network_summary      │
                                └──────────────────────────────┘   └──────────────────────────────┘
```

All pipelines run on **serverless compute with Photon** in `CURRENT` channel mode.

## Catalogs

| Catalog                    | Purpose                                                                             |
| -------------------------- | ----------------------------------------------------------------------------------- |
| `northstar_network_bronze` | Raw, as-landed bronze data (all pipeline event logs land in `pipeline_data_bronze`) |
| `northstar_catalog_silver` | Cleansed, typed, deduplicated silver tables                                         |
| `northstar_catalog_gold`   | Planned gold layer — see the Gold Layer section below                               |

## Data Sources & Bronze Ingestion

| Source                                                                     | Landing volume                                                                         | Bronze table                                                               | Notes                                                                                                       |
| -------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| NSN payment data (Open Payments-style CSV)                                 | `/Volumes/northstar_network_bronze/payment_data_bronze/nsn_payment_data`               | `northstar_network_bronze.payment_data_bronze.payment_data_bronze`         | ~3.5M rows; partitioned by `Covered_Recipient_Specialty_1`; profile/ NPI cast to bigint                     |
| Excluded individuals list                                                  | `/Volumes/northstar_network_bronze/excluded_indiv_bronze/excluded_individual_raw_data` | `northstar_network_bronze.excluded_indiv_bronze.excluded_indiv_data_table` | ~84K rows; partitioned by `STATE`                                                                           |
| CMS provider comparison                                                    | `/Volumes/northstar_network_bronze/cms_provider_compare/cms_provider_compare_storage`  | `northstar_network_bronze.cms_provider_compare.cms_prov_comp_ingest_data`  | Column names sanitized (spaces → underscores); partitioned by `pri_spec`; `delta.columnMapping.mode = name` |
| CMS API — Medicare Physician & Other Practitioners by Provider and Service | data.cms.gov REST API                                                                  | `northstar_network_bronze.cms_provider_specialty.api_ingestion_table`      | Widget-driven, specialty-by-specialty append; see below                                                     |
| NPPES NPI registry                                                         | `/Volumes/northstar_network_bronze/nppes_data`                                         | `northstar_network_bronze.nppes_data.npi_bronze`                           | Header CSV supplies schema (331 string columns); streaming with checkpoint in the volume                    |
| ZCTA 2020 census geography                                                 | `/Volumes/northstar_network_bronze/zcta_2020_dta/zcta_2020`                            | `northstar_network_bronze.zcta_2020_dta.zcta_2020_bronze`                  | Pipe-delimited, created via SQL `read_files()` (see `zip_data_ingestion.py`)                                |

Every Auto Loader bronze table adds `ingestion_date`, `ingestion_timestamp`, `source_file_path`, and `source_file_name` audit columns, and uses `cloudFiles.schemaEvolutionMode = rescue` so schema drift is quarantined rather than lost.

### CMS API ingestion (`CMS_provider_API_calls/`)

- `api_func.py` — `fetch_cms()` pages the data.cms.gov API (dataset `92396110-…`, 5,000 rows/page) filtered by provider type.
- `cms_prov_api_ingest.py` — notebook with a `specialty` widget. It checks the bronze table first and only pulls a specialty that is not already present, then appends with `_ingest_date` / `_ingest_time` audit columns. (Last source refresh covered data through calendar year 2024.)

## Pipelines

### `NCN_Payment_Ingestion_Pipeline` (main SDP pipeline)

Runs over `NCN_Ingestion_Pipelines/transformations/**` with these configuration keys:

| Key                          | Value                                                                                  |
| ---------------------------- | -------------------------------------------------------------------------------------- |
| `payment_data_volume`        | `/Volumes/northstar_network_bronze/payment_data_bronze`                                |
| `excluded_indiv_data_volume` | `/Volumes/northstar_network_bronze/excluded_indiv_bronze/excluded_individual_raw_data` |
| `cms_prov_comp_volume_path`  | `/Volumes/northstar_network_bronze/cms_provider_compare/cms_provider_compare_storage`  |

Pipeline event log: `northstar_network_bronze.pipeline_data_bronze.event_log_bronze_ingestion`.

### `cms_provider_api_silver`

Separate SDP pipeline for the SCD Type 2 silver table built off the CMS API bronze data (source code currently lives in `Silver_pipelines/provider_api_silver.py`).

## Silver Layer (`northstar_catalog_silver`)

| Table                                         | Type                             | Transformation                                                                                                                                                                                                                                                       |
| --------------------------------------------- | -------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `payment_data_silver.payment_data_silver`     | Streaming table                  | Renames Open Payments-style columns to a doctor-centric model, casts amounts/dates, enforces expectations (`valid_payment`, `Has_specialty`, `Has_NPI` — invalid rows dropped), enriches each payment with the county name via a left join to ZCTA 2020 on `Bus_Zip` |
| `payment_data_silver.payment_data_quarantine` | Streaming table                  | The expectation rejects (null payment amount, specialty, or NPI) kept for review instead of being silently dropped                                                                                                                                                   |
| `exclude_indiv_silver.exclude_indiv_silver`   | Streaming table (Auto CDC, SCD1) | Keyed on (`NPI`, `DOB`, `EXCLDATE`), sequenced by `ingestion_timestamp`; rows with clerical/sales-type specialties are applied as deletes, keeping the list to real clinical exclusions                                                                              |
| `cms_prov_comp_silver.prov_comp_mv`           | Materialized view                | Deduplicates the provider-compare feed per (`NPI`, `Ind_PAC_ID`, `Ind_enrl_ID`), summing `num_org_mem` and using `max_by(..., ingestion_timestamp)` survivorship for demographics, credentials, and facility address                                                 |
| `cms_provider_api_silver.silver_providers`    | Streaming table (Auto CDC, SCD2) | Typing (`try_cast` to DOUBLE), positive-amount expectations, keyed on (`Rndrng_NPI`, `HCPCS_Cd`, `Place_Of_Srvc`) sequenced by `_ingest_time` — full change history retained via `__START_AT` / `__END_AT`                                                           |

### Data quality & testing

- Expectation-driven quarantine on payments (silver vs. quarantine tables).
- `NSN_pipeline_data_explore.sql` — exploratory notebook used to profile bronze/silver (payment ranges, null counts, exclusion specialties) and contains a unit test comparing distinct specialty counts between the excluded-individual bronze and silver tables.

## Gold Layer (`northstar_catalog_gold`) — Planned

> **Note:** the gold layer is designed but not yet materialized. The tables below are the target design for the analytics/consumer layer; none of them exist yet in the catalog.

The gold layer will conform the silver tables into provider-centric analytics:

| Table (planned)            | Contents                                                                                                                                                                                                |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `dim_provider`             | Conformed provider dimension: one row per `doctor_NPI`, coalescing NPPES identity, provider-compare demographics/credentials (from `prov_comp_mv`), and the SCD2 provider history in `silver_providers` |
| `fact_provider_payments`   | One row per payment (`Record_ID`), typed and enriched (county, product category, payer), with a surrogate key into `dim_provider`                                                                       |
| `provider_exclusion_flags` | Providers in `fact_provider_payments` joined to `exclude_indiv_silver`, flagging currently excluded individuals and their exclusion dates                                                               |
| `provider_network_summary` | Aggregates: total and average payments by specialty, county, payer, and program year, with exclusion-adjusted totals for network analysis                                                               |

Intended consumers: provider-network dashboards and ad-hoc SQL on top of `provider_network_summary` / `fact_provider_payments`.

### Next Steps

1. Build `dim_provider` and `fact_provider_payments`.
2. Build `provider_exclusion_flags`, which answers the main compliance question: which paid providers are currently excluded.
3. Build `provider_network_summary` and connect a dashboard.

## Repository Layout

```
Northstar_care_Network/
├── NCN_Ingestion_Pipelines/transformations/    # Main SDP pipeline source (bronze + silver)
│   ├── payment_ingestion.py                    # Payment bronze (Auto Loader)
│   ├── excl_and_cms_care_ingest.py             # Excluded-individual + provider-compare bronze
│   ├── payment_silver_pipeline.py              # Payment silver + quarantine (expectations, ZCTA county join)
│   ├── excluded_Indiv_silver_trans.py          # Excluded-individual silver (Auto CDC SCD1)
│   └── cms_prov_comp_silver_mv.py              # Provider-compare silver MV (dedup + survivorship)
├── Silver_pipelines/
│   └── provider_api_silver.py                 # CMS API silver (Auto CDC SCD2) — runs in cms_provider_api_silver pipeline
├── CMS_provider_API_calls/
│   ├── api_func.py                             # data.cms.gov API paging function
│   └── cms_prov_api_ingest.py                  # Specialty widget-driven API ingestion notebook
├── NPI_ingestion_streaming_table.py           # NPPES bronze streaming ingestion notebook
├── NSN_pipeline_data_explore.sql               # Data profiling / unit-test notebook
├── zip_data_ingestion.py                      # ZCTA 2020 bronze creation query (pipe-delimited read_files)
└── Northstar_DAB/                             # Declarative Automation Bundle (dev + prod targets)
```

## Deployment (Declarative Automation Bundle)

The `Northstar_DAB` bundle defines two targets in a single Databricks workspace. The **dev** target is the default and deploys in development mode. The **prod** target deploys in production mode, with its resources stored under the bundle's `prod` folder in the deploying user's workspace and the pipelines running as that user. A separate local (VS Code) bundle, `Northstar_project`, additionally deploys a development copy of the pipeline, named with a per-user `[dev <username>]` prefix. To deploy, use the workspace **Deployments** panel or the Databricks CLI, or see the [DAB docs](https://docs.databricks.com/dev-tools/bundles/workspace-bundles).

## Key Business Decisions

Decisions made during the build that improved efficiency and reduced compute and operational cost:

- **Triggered pipelines, not continuous** — All pipelines run in triggered mode: compute spins up only when there is an update to process, rather than running around the clock. Auto Loader then picks up only the **new** files in the volumes on each update, so every run processes incremental data instead of re-reading the full landing zones.
- **Serverless compute with Photon** — Every pipeline runs on serverless compute with Photon; capacity scales with the workload, and Photon accelerates the processing that does run.
- **Incremental change application instead of full rebuilds** — Silver tables are built with Auto CDC: the exclusions table applies only the latest change per key (`NPI`, `DOB`, `EXCLDATE` — SCD1), and the CMS provider table retains full change history (`Rndrng_NPI`, `HCPCS_Cd`, `Place_Of_Srvc` — SCD2). Changes are applied incrementally as they arrive rather than recomputing whole tables on every run. The provider-compare materialized view likewise refreshes by deduplicating on keys and applying `max_by(..., ingestion_timestamp)` survivorship — not rebuilding from scratch.
- **Skip-already-ingested API pulls** — The CMS API ingestion notebook checks the bronze table first and only pulls specialties that are not already present. This avoids duplicate API paging and redundant data transfer, and makes the ingestion idempotent.
- **Reprocessable bronze instead of immutable bronze** — Bronze streaming tables were originally created with `delta.appendOnly = true`; that property was deliberately relaxed (`delta.appendOnly = false`, `pipelines.reset.allowed = true`) so full refreshes work. Recovering from bad landed data is now a pipeline full refresh over data already in the volumes, rather than re-ingestion from external source systems. (If a legacy table still rejects a full refresh, run a one-time `ALTER TABLE <table> SET TBLPROPERTIES (delta.appendOnly=false)`.)
- **Quarantine instead of silent drops or pipeline failures** — Expectation rejects null payment amount, specialty, or NPI. Those rows land in a dedicated quarantine table for review rather than being silently dropped, and Auto Loader runs with `cloudFiles.schemaEvolutionMode = rescue` so schema drift is quarantined rather than lost. Bad or drifted data is preserved and can be corrected and reprocessed without re-pulling from source systems.
- **Automated, repeatable deployment (DAB)** — The `Northstar_DAB` bundle deploys the pipelines to dev and prod targets from version-controlled definitions, making deployments repeatable and removing manual, error-prone environment setup.
