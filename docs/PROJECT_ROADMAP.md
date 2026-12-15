# Reference-Inspired Project Extension Roadmap

This roadmap adapts the **features** of [the Uber Eats reference repository](https://github.com/srirama9908-lang/Uber-Eats-End-to-End-_Azure-Data-Engineering-Project) to Mohit's existing ADF project. It does **not** import someone else's environment bindings, mock API secrets, workspace paths, or implementation code. All changes to ADF components should be validated in a separate development factory first.

## Gap analysis

| Reference feature | Existing target | Recommended next work |
| --- | --- | --- |
| SQL incremental pipeline | `01_SQL_Ingestion.json` already contains full/incremental logic | Validate watermark, retries, stored procedures, type conversion, and backfill |
| CSV initial ingestion | `02_File_Ingestion.json` is an empty placeholder | Build metadata-driven CSV ingestion with folder/file parameters |
| REST API initial ingestion | `03_API_Ingestion.json` is an empty placeholder | Create a generic REST linked service, parameterized API dataset, pagination and retry |
| SQL metadata | Uses `dbo.pipeline_control`, but DDL not committed | Commit environment-neutral control table and procedure scripts |
| CSV and API metadata | No equivalent metadata files committed | Define config tables or JSON templates with example entries |
| Mock FastAPI service | No API service in target | Implement an original local demo API with environment variable credentials and sample/synthetic data |
| Databricks Silver notebooks | No notebooks committed | Implement original parameterized PySpark notebooks in phases |
| Notebook routing | No routing notebooks committed | Add table-to-notebook mapping with controlled, configurable paths |
| Operational docs | README had only a title | Document setup, tests, architecture, runbook and troubleshooting |

## Phase 1 — SQL ingestion hardening

- Align `Lookup_New_Watermark` with `item().watermark_column` or standardize metadata on `updated_at`.
- Define the control and audit DDL, the three referenced stored procedures, and how retries avoid duplicates.
- Review how the full-load branch updates watermarks and how empty sources are handled.
- Test each failure path; check that ADF expression objects use the correct `value` and `type` schema.
- Make the sink's type conversion strict and test schema drift / unsupported types.
- Use a collision-safe storage naming convention and deterministic idempotency/backfill policy.

## Phase 2 — File ingestion

Proposed `02_File_Ingestion` activities:

```text
Lookup_File_Metadata → ForEach_File
  → GetMetadata (source)
  → Switch (CSV/JSON/XML)
  → Copy → Bronze
  → Validate → Update status
```

Build your **own** file metadata schema, e.g. `source_path`, `format`, `target_directory`, `is_active`. Use SHIR only when required by the source.

## Phase 3 — API ingestion

Proposed `03_API_Ingestion` activities:

```text
Lookup_API_Metadata → ForEach_Endpoint
  → Copy REST → Bronze
  → Validate → Update checkpoint
```

Include API authentication, pagination, configurable base URL, retries, rate-limit handling, response format validation, and incremental cursors. Never commit API keys.

## Phase 4 — Azure Databricks and Delta Lake

- Create independent, parameterized notebooks to read Bronze files.
- Transform Bronze to Silver using column standardization, schema/type checks, null handling, deduplication and quarantining of malformed records.
- Build meaningful Gold aggregates and dimension/fact tables for reporting.
- Implement data tests (row counts, null PKs, duplicates, reconciliation) and incremental Delta merge strategies.
- Keep workspace, catalog, storage and secrets configurable.

## Phase 5 — Release and interview readiness

- Add sample **synthetic** datasets and expected outputs, plus screenshots from runs you personally execute.
- Add a CI workflow for JSON validation and secret scanning; consider ADF ARM validation/deployment after environment setup.
- Document measured volume, runtime, failure/recovery tests, performance choices and operational ownership.
- Present source-to-target mapping and a diagram of your **implemented** architecture.
- Do not describe proposed file/API/Databricks features as completed until built and demonstrated.

## Reference attribution

Credit to the [original Uber Eats repo](https://github.com/srirama9908-lang/Uber-Eats-End-to-End-_Azure-Data-Engineering-Project) for feature inspiration. This roadmap and the accompanying README are original documentation for this target repository.
