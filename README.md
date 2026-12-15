<div align="center">

# Azure End-to-End Data Engineering Project
### Metadata-Driven SQL Server Ingestion with Azure Data Factory & ADLS Gen2

[![Azure Data Factory](https://img.shields.io/badge/Azure-Data_Factory-0078D4?logo=microsoftazure&logoColor=white)](https://learn.microsoft.com/en-us/azure/data-factory/introduction)
[![Azure Data Lake](https://img.shields.io/badge/Azure-Data_Lake_Gen2-0078D4?logo=microsoftazure&logoColor=white)](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-introduction)
[![SQL Server](https://img.shields.io/badge/Microsoft-SQL_Server-CC2927)](https://learn.microsoft.com/en-us/sql/sql-server/)
![Project Status](https://img.shields.io/badge/Status-In_Development-F59E0B)
![GitHub](https://img.shields.io/badge/Version_Control-GitHub-181717?logo=github)

**Designed and maintained by [Mohit Prajapati](https://github.com/mohit-prajapati1)**

A hands-on Azure Data Engineering portfolio project demonstrating **configuration-driven ingestion, full and incremental loading, watermark management, on-premises connectivity, secure credentials, and data-transfer validation**.

[Project Architecture](#architecture) · [SQL Pipeline](#sql-ingestion-workflow) · [Repository Structure](#repository-structure) · [Setup](#getting-started) · [Roadmap](#development-roadmap)

</div>

---

## Project Overview

This project implements an **Azure Data Factory (ADF) ingestion architecture** for an on-premises **SQL Server database (`UberEatsDB`)**. Rather than developing a separate pipeline for each source table, it reads ingestion configuration from a SQL Server control table, processes active tables using an ADF `ForEach` activity, and lands delimited-text files in the **Bronze layer of Azure Data Lake Storage Gen2 (ADLS Gen2)**.

The main committed pipeline, `01_SQL_Ingestion`, includes a **full/incremental load strategy**, watermark lookups, SQL stored procedure calls for execution tracking, a source-vs-destination row-count check, and failure-handling activities.

**Scope clarification:** The repository currently contains an implemented **SQL ingestion pipeline definition**, not a verified production deployment. File ingestion, API ingestion, master orchestration, notifications, utilities, and Databricks transformations remain future work. The exact state of each component is documented below.

## Business Problem

Operational data sits in a SQL Server database on a machine outside the Azure environment. A reusable ingestion design is needed to:

- Load data from multiple source tables without duplicating ADF pipeline logic.
- Support both **full loads** and **watermark-based incremental loads**.
- Track ingestion state through a central configuration/control table.
- Preserve landed data in a predictable, traceable storage directory.
- Validate the number of rows read and copied before advancing the watermark.
- Route activity failures through execution-status procedures.

The architecture is designed to keep source-specific settings in metadata and centralize orchestration in a parameterized pipeline.

## Architecture

```mermaid
flowchart LR
    subgraph OnPrem["On-premises environment"]
        SRC[("SQL Server<br/>UberEatsDB")]
        CTRL[("dbo.pipeline_control<br/>Table metadata & watermark")]
        SHIR["Self-hosted<br/>Integration Runtime"]
    end
    subgraph Azure["Microsoft Azure"]
        KV["Azure Key Vault"]
        ADF["Azure Data Factory<br/>01_SQL_Ingestion"]
        BRONZE[("ADLS Gen2<br/>bronze-layer")]
    end

    SRC --> SHIR
    CTRL --> SHIR
    SHIR --> ADF
    KV -. "SQL secret reference" .-> ADF
    ADF -->|"Delimited-text files"| BRONZE
    ADF -. "Status stored procedures via SHIR" .-> CTRL
```

**Data path:** SQL Server → Self-hosted Integration Runtime → Azure Data Factory → ADLS Gen2 Bronze.

**Control path:** SQL control metadata → ADF `Lookup`/`ForEach` → start, success, and failure stored procedure calls.

The architecture shows configured components and their logical interactions. It does not imply successful live execution or deployment verification.

## Technology Stack

| Technology | Responsibility |
| --- | --- |
| **SQL Server** | Source tables, metadata/control table and referenced ingestion stored procedures |
| **Azure Data Factory** | Orchestration, metadata lookup, dynamic copy, validation and status handling |
| **Self-hosted Integration Runtime (SHIR)** | Connectivity between ADF and on-premises SQL Server |
| **Azure Data Lake Storage Gen2** | Bronze landing zone for source data |
| **Azure Key Vault** | Secure SQL Server password reference |
| **Git & GitHub** | Source control for ADF pipeline, dataset and linked-service JSON |

## Key Engineering Features

| Feature | How it is configured |
| --- | --- |
| **Metadata-driven ingestion** | `Lookup_SQL_Metadata` reads active rows from `dbo.pipeline_control` |
| **Reusable pipeline** | `ForEach_SQL_Table` iterates over configured tables |
| **Controlled concurrency** | ForEach runs with `batchCount: 10` and `isSequential: false` |
| **Full vs. incremental** | `load_type` determines whether to select all rows or filter by a watermark |
| **Watermark boundary** | Current source MAX watermark is used as the upper copy boundary |
| **Parameterization** | Dynamic source schema/table and target container/path/file name |
| **Traceable landing path** | Year, month, day and ADF `RunId` included in output folder |
| **Validation** | `rowsRead` compared with `rowsCopied` |
| **Execution tracking** | `usp_ingestion_start`, `usp_ingestion_success`, `usp_ingestion_failure` called by ADF |
| **Secret management** | SQL password refers to Azure Key Vault; the secret itself is not in the SQL linked-service JSON |

> **Implementation vs. runtime:** These features are present in ADF configuration. The repository does not contain deployment tests, run logs, DDL for control tables or proof of successful end-to-end execution.

## SQL Ingestion Workflow

The core workflow is defined in [`pipeline/01_SQL_Ingestion.json`](pipeline/01_SQL_Ingestion.json).

```mermaid
flowchart TD
    A["Lookup_SQL_Metadata<br/>Read active control rows"] --> B["ForEach_SQL_Table<br/>Batch count: 10"]
    B --> C["SP_Start_Execution"]
    C --> D["Lookup_New_Watermark"]
    D --> E["Copy_SQL_To_ADLS"]
    E --> F{"rowsRead = rowsCopied?"}
    F -->|"Yes"| G["SP_Success_Execution<br/>Save new watermark"]
    F -->|"No"| H["Fail_Data_Validation"]
    D -. "Failed" .-> I["Failure stored procedure"]
    E -. "Failed" .-> I
    F -. "Failed" .-> I
    I --> J["Fail activity"]
```

### Step-by-step execution

**1. Read ingestion metadata.** The `Lookup_SQL_Metadata` activity selects active rows:

```sql
SELECT *
FROM dbo.pipeline_control
WHERE is_active = 1;
```

**2. Iterate source tables.** ADF `ForEach_SQL_Table` reads the Lookup result. Each item supplies schema, table, load type, watermark and control ID. The pipeline is configured for up to ten concurrent iterations; actual runtime behavior depends on ADF capacity and source limitations.

**3. Register the start.** `SP_Start_Execution` calls `[dbo].[usp_ingestion_start]` using the table's `control_id`.

**4. Find the current upper watermark.** `Lookup_New_Watermark` queries `MAX(updated_at)` from the corresponding source table. **Current limitation:** the lookup uses the literal column `updated_at`, even though the subsequent copy filter reads a configurable `watermark_column`.

**5. Copy the source records.** `Copy_SQL_To_ADLS` builds the source query according to `load_type`:

```sql
-- Conceptual representation of configured FULL mode
SELECT *
FROM <schema_name>.<table_name>;

-- Conceptual representation of configured incremental mode
SELECT *
FROM <schema_name>.<table_name>
WHERE <watermark_column> > <last_watermark_value>
  AND <watermark_column> <= <new_watermark>;
```

The placeholders illustrate pipeline behavior; these statements are not standalone SQL scripts.

**6. Land data in Bronze.** The pipeline uses a dynamic ADLS dataset with parameters `p_container`, `p_directory` and `p_file_name`.

**7. Validate and update status.** The `If_Validate_Copy` activity checks `rowsRead == rowsCopied`. On success, the pipeline calls `[dbo].[usp_ingestion_success]` with the control ID and new watermark. Configured failure paths call `[dbo].[usp_ingestion_failure]` and explicit Fail activities.

### Example Bronze folder structure

```text
bronze-layer/
└── sql/
    └── <table_name>/
        └── <full_or_incremental>/
            └── year=YYYY/
                └── month=MM/
                    └── day=DD/
                        └── run_id=<ADF_RunId>/
                            └── <table_name>.csv
```

This folder layout is derived from the pipeline's dynamic output expression. The files are configured as **delimited text**, not Delta or Parquet.

## Repository Structure

```text
.
├── README.md
├── .gitignore
├── docs/
│   └── PROJECT_ROADMAP.md
├── dataset/
│   ├── DS_ADLS_DYNAMIC.json
│   ├── DS_SQL_CONTROL.json
│   └── DS_SQL_DYNAMIC.json
├── factory/
│   └── adf-e2e-uber.json
├── integrationRuntime/
│   └── on-prem-integrationRuntime1.json
├── linkedService/
│   ├── kv_AzureKeyVault1.json
│   ├── ls_AzureDataLakeStorage1.json
│   └── ls_SqlServer1.json
├── pipeline/
│   ├── 00_Master.json
│   ├── 01_SQL_Ingestion.json
│   ├── 02_File_Ingestion.json
│   ├── 03_API_Ingestion.json
│   ├── 04_Notifications.json
│   └── 05_Utility.json
└── publish_config.json
```

> This tree describes the **documentation branch**. The source repository's default `main` branch also contains a tracked `.vs/slnx.sqlite` IDE file, which should be removed from source control in a separate cleanup.

## Implementation Status

| Component | Current state | Notes |
| --- | --- | --- |
| SQL ingestion pipeline | 🟡 **Defined** | Functional-looking ADF JSON; runtime not verified |
| Dynamic SQL datasets | 🟢 **Present** | Schema and table parameters are configured |
| ADLS Bronze dataset | 🟢 **Present** | Dynamic container, folder and filename |
| SHIR configuration | 🟢 **Present** | Self-hosted integration runtime definition |
| Key Vault SQL secret reference | 🟢 **Present** | Environment-specific linked-service configuration |
| Watermark and validation | 🟡 **Defined** | Review known caveats and test all failure paths |
| CSV/file ingestion | ⚪ **Placeholder** | `02_File_Ingestion.json` has no activities |
| REST API ingestion | ⚪ **Placeholder** | `03_API_Ingestion.json` has no activities |
| Master, notifications and utilities | ⚪ **Placeholder** | JSON shells without activities |
| Databricks / Silver / Gold | ⚪ **Not added** | No Databricks notebooks currently in this repository |
| SQL control and stored procedure DDL | ⚪ **Not added** | Referenced by the pipeline, not committed |

**Status legend:** 🟢 Resource definition present · 🟡 Logic defined but unverified · ⚪ Planned/incomplete.

## Getting Started

### Prerequisites

You will need access to:

- A SQL Server instance reachable from the registered Self-hosted Integration Runtime
- An Azure subscription with Azure Data Factory, ADLS Gen2 and Azure Key Vault
- A dedicated SQL account with least-privilege read access and appropriate control procedure permissions
- An ADLS Gen2 filesystem/container for Bronze data
- Permission to configure linked services, datasets and ADF pipelines

### Configuration procedure

1. **Clone the repository:**

   ```bash
   git clone https://github.com/mohit-prajapati1/mohit-prajapati1-Azure_end_to_end_project_2.git
   cd mohit-prajapati1-Azure_end_to_end_project_2
   ```

2. **Set up SQL Server.** Provision source tables, `dbo.pipeline_control` and the three ingestion procedures (`usp_ingestion_start`, `usp_ingestion_success`, `usp_ingestion_failure`). The required SQL definitions are not yet provided in this repository.

3. **Register SHIR.** Install a Self-hosted Integration Runtime on a machine that can reach the on-premises SQL Server instance. Link it to your Azure Data Factory.

4. **Configure security.** Store SQL credentials in Azure Key Vault and configure the linked service to reference the secret. Grant only the necessary SQL and storage permissions.

5. **Configure linked services.** Update SQL Server, Key Vault and ADLS Gen2 connection settings for your subscription. Do not copy another environment's hostnames, resource IDs or encrypted credential blobs unchanged.

6. **Connect ADF to GitHub or deploy validated resources.** Use the existing JSON resources as a starting point. Validate pipeline expressions, dependencies, dataset references and runtime bindings in a development factory.

7. **Test and observe.** Run controlled full and incremental loads. Inspect the ADF Monitor output, Bronze storage paths, row-count reconciliation, stored procedure effects and watermark state.

### Validation checklist

- [ ] SQL connection succeeds through SHIR
- [ ] Only active control rows are selected
- [ ] Full load copies the expected source records
- [ ] Incremental load reads only the intended watermark interval
- [ ] Empty-source behavior is correct
- [ ] Output path includes the correct date and run ID
- [ ] Rows read and copied reconcile
- [ ] Watermark advances **only** after successful validation
- [ ] Failed operations record failures without skipping data
- [ ] Re-running the same interval does not create unhandled duplicates

## Known Limitations & Production Improvements

The following issues should be addressed before treating this project as production-ready:

1. **Watermark consistency:** `Lookup_New_Watermark` uses `MAX(updated_at)` rather than the metadata-defined `watermark_column`.
2. **SQL query safety:** Metadata values are concatenated into SQL identifiers and queries. Protect the metadata table and validate schema, table and column names.
3. **Data truncation:** `allowDataTruncation: true` can mask transformation issues. Prefer strict data typing and explicit exception handling.
4. **Data-quality depth:** `rowsRead == rowsCopied` does not prove the data is unique, valid or fully reconciled.
5. **Recovery semantics:** Review how failed validations, full loads, retries, same-watermark records and parallel execution affect state and idempotency.
6. **Exported configuration:** Environment-bound hostnames, endpoints, resource IDs and encrypted credential metadata require review before redistribution or deployment.
7. **Missing supporting assets:** The SQL schema, procedures, synthetic example data, execution screenshots and automated tests are not yet committed.

The Azure connection and pipeline JSON definitions have been inspected; this project has **not** been deployed or run as part of this documentation review.

## Development Roadmap

The target is to expand the repository toward a broader, multi-source Azure Data Engineering architecture.

| Phase | Scope | Planned outcome |
| --- | --- | --- |
| **1** | Harden SQL ingestion | Safer watermark logic, metadata DDL, auditability, retries and test cases |
| **2** | Add file ingestion | Metadata-driven CSV/JSON/XML ingestion into ADLS Bronze |
| **3** | Add REST ingestion | API authentication, pagination, checkpoints and retry/rate-limit handling |
| **4** | Add Databricks transformations | Original PySpark Bronze → Silver → Gold processing |
| **5** | Add data quality and operations | DQ tests, Delta merge strategies, monitoring and recovery |
| **6** | Add CI/CD and proof | Validation workflows, sanitized screenshots, runbook and architecture documentation |

For more detail, see [**Project Roadmap**](docs/PROJECT_ROADMAP.md).

### Proposed future target architecture (not implemented)

```mermaid
flowchart LR
    SQL[SQL Server] --> ADF[Azure Data Factory]
    FILES[CSV / JSON / XML] --> ADF
    API[REST API] --> ADF
    ADF --> B[(ADLS Bronze)]
    B --> DBX[Azure Databricks / PySpark]
    DBX --> S[(Delta Silver)]
    S --> G[(Delta Gold)]
    G --> BI[Analytics / BI]
```

The above diagram represents planned capabilities only. The current committed implementation supports the SQL Server → ADF → ADLS Bronze path.

## What This Project Demonstrates

For Azure Data Engineer interviews, the implemented pipeline provides a concrete foundation for explaining:

- Metadata-driven ADF orchestration and dynamic datasets
- On-premises data movement through SHIR
- Full versus watermark-based incremental ingestion
- Bronze landing-zone organization and run traceability
- Control/audit stored procedure patterns
- Row-count checks, failure paths and recovery trade-offs
- Secure linked services with Azure Key Vault

Further evidence, measured performance and test results should be added after running the solution in your own Azure environment.

## Author & Acknowledgements

**[Mohit Prajapati](https://github.com/mohit-prajapati1)** — Azure Data Engineering Portfolio Project

**Reference inspiration:** [Uber Eats End-to-End Azure Data Engineering Project by srirama9908-lang](https://github.com/srirama9908-lang/Uber-Eats-End-to-End-_Azure-Data-Engineering-Project).

This repository documents Mohit's independently configured ADF assets and roadmap. Reference concepts are credited; environment-specific configuration, notebooks, secrets and implementation code have not been copied.

---

<div align="center">

**Azure Data Factory · SQL Server · ADLS Gen2 · SHIR · Azure Key Vault**

[Back to top](#azure-end-to-end-data-engineering-project)

</div>
