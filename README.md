# Azure End-to-End Data Engineering | Metadata-Driven Ingestion

![Azure Data Factory](https://img.shields.io/badge/Azure-Data%20Factory-0078D4?logo=microsoftazure)
![ADLS Gen2](https://img.shields.io/badge/Storage-ADLS%20Gen2-0078D4)
![SQL Server](https://img.shields.io/badge/Source-SQL%20Server-CC2927?logo=microsoftsqlserver)
![Status](https://img.shields.io/badge/Status-In%20Development-orange)

> **Project by [Mohit Prajapati](https://github.com/mohit-prajapati1)**  
> An Azure Data Factory project implementing **metadata-driven SQL Server ingestion** into the **ADLS Gen2 Bronze layer**, with an incremental-loading design, orchestration, control procedures, and record-count validation.

## 1. Project overview

This portfolio project demonstrates an Azure data ingestion design for a **local SQL Server `UberEatsDB` source**. ADF uses a **Self-hosted Integration Runtime (SHIR)** to access the on-premises database and copies data to Azure Data Lake Storage Gen2. A SQL control table drives table selection and load type.

The folder organization takes inspiration from the [Uber Eats End-to-End Azure Data Engineering Project](https://github.com/srirama9908-lang/Uber-Eats-End-to-End-_Azure-Data-Engineering-Project), but this repository documents **this project's own implementation**. This is not a full copy of the reference project.

### What is actually implemented in source control?

| Area | Repository evidence | Status |
| --- | --- | --- |
| SQL Server ingestion | `pipeline/01_SQL_Ingestion.json` | **Implemented in ADF JSON; deployment/runtime not verified** |
| Metadata-driven processing | SQL control lookup + ForEach (batch count 10) | **Present** |
| Incremental/full loading | `load_type`, `last_watermark_value`, source MAX watermark | **Present; see caveats below** |
| Data-quality check | `rowsRead == rowsCopied` | **Present** |
| Run status logging | `usp_ingestion_start`, `usp_ingestion_success`, `usp_ingestion_failure` calls | **Referenced; SQL definitions not included** |
| CSV/file ingestion | `pipeline/02_File_Ingestion.json` | **Placeholder; not implemented** |
| REST API ingestion | `pipeline/03_API_Ingestion.json` | **Placeholder; not implemented** |
| Master orchestration, notifications, utilities | `00_Master.json`, `04_Notifications.json`, `05_Utility.json` | **Placeholders** |
| Databricks Bronze/Silver/Gold | No notebooks currently committed | **Future extension; not implemented** |

## 2. Architecture

```mermaid
flowchart LR
    SQL[(On-premises SQL Server\nUberEatsDB)]
    SHIR[Self-hosted\nIntegration Runtime]
    ADF[Azure Data Factory\n01_SQL_Ingestion]
    CTRL[(dbo.pipeline_control\nControl + watermarks)]
    KV[Azure Key Vault]
    ADLS[(ADLS Gen2\nbronze-layer)]
    SQL --> SHIR --> ADF
    CTRL --> ADF
    KV -. credentials .-> ADF
    ADF --> ADLS
    ADF -->|stored procedure calls| CTRL
```

**Confirmed from JSON:** the destination uses a parameterized delimited-text dataset with an ADLS Gen2 AzureBlobFS location. The sink file name is `<table>.csv`.

### SQL ingestion flow

```mermaid
flowchart TD
    A[Lookup_SQL_Metadata: active control rows] --> B[ForEach_SQL_Table: up to 10 in parallel]
    B --> C[SP_Start_Execution]
    C --> D[Lookup_New_Watermark]
    D --> E[Copy_SQL_To_ADLS]
    E --> F{rowsRead equals rowsCopied?}
    F -->|Yes| G[SP_Success_Execution: record watermark]
    F -->|No| H[Fail_Data_Validation]
    C -. failures monitored .-> I[Failure stored procedures / Fail activities]
    D -. failed .-> I
    E -. failed .-> I
    F -. failed .-> I
```

*The diagram is a simplified logical view of the configured activities, not proof of successful production runs.*

## 3. Technology stack

| Tool | Role |
| --- | --- |
| **SQL Server** | On-premises source data and ingestion control table |
| **Azure Data Factory** | Metadata lookup, ForEach orchestration, copy, condition checks, stored procedure execution |
| **Self-hosted Integration Runtime** | Connectivity from ADF to SQL Server |
| **Azure Data Lake Storage Gen2** | Raw/Bronze ingestion destination |
| **Azure Key Vault** | Secret reference for SQL Server authentication |
| **GitHub** | Version control of Azure Data Factory JSON resources |

## 4. Repository organization

```text
.
├── README.md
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

## 5. SQL Server → ADLS data flow

1. **Read active metadata.** `Lookup_SQL_Metadata` executes `SELECT * FROM dbo.pipeline_control WHERE is_active = 1`.
2. **Iterate tables.** `ForEach_SQL_Table` processes configured tables with `batchCount: 10`.
3. **Start tracking.** `SP_Start_Execution` invokes `dbo.usp_ingestion_start`.
4. **Find the source maximum watermark.** `Lookup_New_Watermark` queries MAX(`updated_at`) for the table.
5. **Choose a load strategy.** For `FULL`, copy all rows; otherwise filter records above `last_watermark_value` and at/below the new watermark.
6. **Land the data.** `Copy_SQL_To_ADLS` writes a delimited file to Bronze.
7. **Validate and update status.** Compare copied/read row counts and invoke the success stored procedure; failure branches invoke failure handling.

### Bronze output path

```text
abfss://bronze-layer@<storage-account>.dfs.core.windows.net/
  sql/<table-name>/<full-or-incremental>/
    year=YYYY/month=MM/day=DD/run_id=<ADF-run-id>/<table-name>.csv
```

The container and path construction above reflect the ADF JSON. Replace `<storage-account>` with your own environment's storage account.

### Metadata fields referenced by the pipeline

`control_id`, `schema_name`, `table_name`, `is_active`, `load_type`, `watermark_column`, `last_watermark_value`. The repository does **not** currently include the SQL DDL for `dbo.pipeline_control`.

### Design notes and limitations

- The watermark MAX lookup is currently hardcoded to `updated_at`, while the copy filter uses `watermark_column` from metadata. These should be consistent before deploying across multiple tables.
- SQL table/column identifiers are concatenated into dynamic queries. Restrict metadata changes to trusted administrators and validate identifiers.
- The copy transformation currently enables `allowDataTruncation: true`; consider disabling it for strict data-quality requirements.
- Row-count equality confirms transfer counts only; it does **not** establish full content integrity, uniqueness, or referential consistency.
- `FULL` runs still invoke the success procedure with a watermark value; confirm the intended semantics of this stored procedure.
- Failure paths and expression syntax should be validated and tested in ADF. No runtime screenshots, stored procedure definitions, or successful execution evidence are included.
- Local SQL Server hostnames, ADF factory IDs, and Azure endpoints in exported JSON are **environment specific**; do not expect these files to work unchanged in another Azure subscription.

## 6. Reproduce in your own environment

1. Provision or identify SQL Server, Azure Data Factory, Azure Data Lake Storage Gen2 and Azure Key Vault.
2. Install and register a self-hosted integration runtime with ADF.
3. Configure the SQL Server and ADLS linked services for **your** infrastructure. Store secrets in Key Vault and use least-privilege identities.
4. Create `dbo.pipeline_control` and the three `dbo.usp_ingestion_*` stored procedures according to your intended schema. Their definitions are **not** supplied here.
5. Import/connect the ADF resources under the `dataset`, `pipeline`, `linkedService`, and `integrationRuntime` folders.
6. Validate expressions, connectivity, permissions, full loads, incremental loads, empty loads, retries and failure handling.
7. Trigger the SQL ingestion pipeline and verify Bronze output, row counts, control table values and audit behavior.

**Do not publish passwords, access tokens, keys, sensitive customer records, or exported deployment credentials.** Before promoting this repository for production use, review environment-bound encrypted credential fields in linked services.

## 7. Reference-inspired extension roadmap

The reference repository contains separate CSV/REST ingestion pipelines, a FastAPI demo, metadata files and Databricks Silver notebooks. Those features are **not yet implemented in this repository**. See [PROJECT_ROADMAP.md](docs/PROJECT_ROADMAP.md) for a recommended sequence to build equivalent capabilities using original code and environment-neutral settings.

## 8. Interview talking points

- Why use **metadata-driven ingestion** instead of one ADF pipeline per table?
- How does **SHIR** connect an on-premises SQL Server to ADF?
- How do **FULL and incremental watermark loads** differ?
- When should a watermark advance, and what happens if the copy fails?
- What does row-count validation detect — and what does it miss?
- How would you extend Bronze to Databricks Silver and Gold using Delta Lake?

## Credits

- Repository owner: [Mohit Prajapati](https://github.com/mohit-prajapati1)
- Architectural reference: [srirama9908-lang — Uber Eats End-to-End Azure Data Engineering Project](https://github.com/srirama9908-lang/Uber-Eats-End-to-End-_Azure-Data-Engineering-Project)
- This documentation describes the **actual ADF resources currently committed here**; unimplemented stages are explicitly called out.
