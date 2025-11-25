# Reporting Factory Solution Accelerator on AWS Databricks

This repository is a **Solution Accelerator** for building a reusable, layered **Reporting Factory** on **AWS Databricks**.

It is intentionally **generic** so you can plug in any use case (e.g. PassIM payloads, KYC fraud detection, credit risk, operations KPIs, etc.) while reusing the same architecture and code patterns.

## Architecture & Layers

The accelerator implements six logical layers:

1. **Ingestion** (notebook: `pipelines/ingestion.py`)
2. **Enrichment** (notebook: `pipelines/enrichment.py`)
3. **Data Validation** (notebook: `pipelines/data_validation.py`)
4. **Report Generation Layer** – curated / semantic tables for reporting (notebook: `pipelines/report_generation.py`)
5. **Report Certification** (job notebook: `notebooks/report_certification.py`)
6. **Report Notification & Distribution** (job notebook: `notebooks/report_notification_distribution.py`)

Cross-cutting capabilities:

- **Databricks Asset Bundles (DAB)** for deployment and CI/CD
- **Delta Live Tables (DLT)** for ingestion, enrichment, validation, and report-ready layers
- **Unity Catalog** for consistent governance and access control
- **Feature Store / Feature Engineering Client** for reusable report variables
- Optional **ML scoring** (for example, a KYC fraud detection model) in the Enrichment layer
- A **metadata-driven reporting engine** for multi-format reports (Delta / CSV / views)

> The included transformations and ML references (e.g. “KYC fraud detection”) are **examples only**. You should adapt them to your own data model and models.

---

## 1. Prerequisites

- An AWS Databricks workspace with:
  - Unity Catalog enabled
  - Delta Live Tables enabled
  - Jobs and Repos access
- A personal access token (PAT) or OIDC/OAuth for Databricks CLI / DAB
- Access to an **S3 bucket** for source data
- A Unity Catalog **catalog** and **schemas** you will use, e.g.:

  - Catalog: `rf_dev`
  - Schemas:
    - `foundation_ingestion`
    - `foundation_enrichment`
    - `foundation_validation`
    - `usage_reporting`
    - `control`

- Python 3.10+ locally (if running DAB and packaging WHLs)

---

## 2. Import this accelerator into Databricks

1. Download the ZIP file and extract it locally.
2. In your Databricks workspace:
   - Go to **Repos → Add Repo → Upload** (or use Git if you want to host it in your own repo).
   - Upload the folder contents so that the structure looks like:

     ```text
     reporting-factory-solution-accelerator/
     ├─ databricks.yml
     ├─ README.md
     ├─ config/
     ├─ pipelines/
     ├─ notebooks/
     ├─ src/
     ├─ metadata/
     └─ tests/
     ```

3. Confirm that the notebooks (e.g. `pipelines/ingestion.py`) open correctly in the Databricks UI.

---

## 3. Configure Unity Catalog objects

In a SQL Warehouse or Notebook, run the following (adjust catalog/schema names as required):

```sql
-- Create catalog if needed (requires UC admin privileges)
CREATE CATALOG IF NOT EXISTS rf_dev;

CREATE SCHEMA IF NOT EXISTS rf_dev.foundation_ingestion;
CREATE SCHEMA IF NOT EXISTS rf_dev.foundation_enrichment;
CREATE SCHEMA IF NOT EXISTS rf_dev.foundation_validation;
CREATE SCHEMA IF NOT EXISTS rf_dev.usage_reporting;
CREATE SCHEMA IF NOT EXISTS rf_dev.control;
```

### 3.1 Control tables (metadata, subscriptions, certification log)

```sql
USE CATALOG rf_dev;
USE SCHEMA control;

CREATE TABLE IF NOT EXISTS report_catalog (
  report_id              STRING,
  report_name            STRING,
  description            STRING,
  enabled                BOOLEAN,
  base_object            STRING,
  filter_clause          STRING,
  metrics_sql            STRING,
  output_format          STRING,
  output_object          STRING,
  certification_required BOOLEAN
);

CREATE TABLE IF NOT EXISTS report_subscriptions (
  report_id   STRING,
  recipient   STRING,
  channel     STRING,
  frequency   STRING
);

CREATE TABLE IF NOT EXISTS report_certification_log (
  report_id       STRING,
  report_run_ts   TIMESTAMP,
  run_hash        STRING,
  certified_by    STRING,
  certified_ts    TIMESTAMP,
  status          STRING,
  comments        STRING
);
```

You can optionally seed these tables from the CSVs in `metadata/`:

```sql
COPY INTO rf_dev.control.report_catalog
FROM 'dbfs:/FileStore/reporting_factory/metadata/report_catalog_seed.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header'='true');

COPY INTO rf_dev.control.report_subscriptions
FROM 'dbfs:/FileStore/reporting_factory/metadata/report_subscriptions_seed.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header'='true');
```

(Upload the CSVs from `metadata/` into DBFS under `/FileStore/reporting_factory/metadata` using the Databricks UI or `dbutils.fs.cp`.)

---

## 4. Configure Databricks Asset Bundles (DAB)

The `databricks.yml` file defines:

- 4 DLT pipelines (generic, reusable layer names)
- 3 Jobs:
  - Report Generation
  - Report Certification
  - Report Notification & Distribution

### 4.1 Install Databricks CLI + DAB

On your local machine:

```bash
pip install databricks-cli databricks-sdk
```

Configure authentication (one-time):

```bash
databricks configure --host https://<your-workspace>.cloud.databricks.com --token
```

### 4.2 Validate and deploy the bundle

From the root of this project:

```bash
# Validate configuration
databricks bundle validate

# Deploy resources (pipelines + jobs) to dev target
databricks bundle deploy -t dev
```

After a successful deploy, you should see the pipelines and jobs in the Databricks UI with names like:

- `rf_ingestion`
- `rf_enrichment`
- `rf_data_validation`
- `rf_report_generation_layer`
- `rf_report_generation`
- `rf_report_certification`
- `rf_report_notification_distribution`

---

## 5. Configure S3 paths and ML model (per use case)

Edit the DLT notebooks under `pipelines/` to set:

- **Source S3 paths** (e.g. PassIM payloads, KYC events, transactions, etc.)
- Optional: other source systems (customer master, product reference, etc.)

In `pipelines/enrichment.py` you can optionally configure a **Unity Catalog model**:

```python
KYC_MODEL_NAME = "rf_dev.ml_kyc_fraud_detection"  # example UC model
```

Or rename this to match your own model and use case.

---

## 6. Running the Reporting Factory

1. **Start the DLT pipelines** (from UI or via Jobs):
   - `rf_ingestion` → ingestion / bronze
   - `rf_enrichment` → enrichment / features / ML scoring
   - `rf_data_validation` → validated semantic layer
   - `rf_report_generation_layer` → curated report-ready tables

2. **Generate reports**:
   - Configure reports in the `report_catalog` control table.
   - Run the **Report Generation** job (or `notebooks/report_generation.py` manually).
   - This will materialize outputs in:
     - Delta tables (for BI),
     - or CSV output paths (e.g. S3), depending on `output_format`.

3. **Certify reports**:
   - Use the `notebooks/report_certification.py` notebook or SQL to mark `status`
     in `report_certification_log` as `CERTIFIED` or `REJECTED`.

4. **Notify & distribute**:
   - Configure `report_subscriptions` with recipients and channels.
   - Run the **Report Notification & Distribution** job.
   - Stub functions exist for email/Slack; wire them to your internal systems or webhooks.

---

## 7. Customization guide

- **Schemas & Catalogs**: change `rf_dev` and schema names in:
  - `databricks.yml`
  - DLT notebooks in `pipelines/`
  - Reporting notebooks in `notebooks/`
- **Governance**:
  - Use Unity Catalog grants (e.g. `GRANT SELECT ON SCHEMA rf_dev.usage_reporting TO <group>`)
  - Restrict write access to the `control` schema.
- **Feature Store**:
  - Adapt `src/features/report_features.py` to create richer reusable metrics for reports.
- **Use-case-specific logic**:
  - Implement business logic and joins in `pipelines/ingestion.py` and `pipelines/enrichment.py`.
  - Replace the example ML scoring stub with real model inference (KYC fraud detection, credit risk, etc.).

---

## 8. Where to start editing

- `pipelines/ingestion.py` – configure sources & ingestion logic
- `pipelines/enrichment.py` – enrichment, joins, features, ML scoring
- `pipelines/data_validation.py` – expectations and data quality rules
- `pipelines/report_generation.py` – semantic/report-ready data marts
- `src/reporting/report_generator.py` – metadata-driven reporting logic
- `src/reporting/certification.py` – certification workflow
- `src/reporting/notifications.py` – integrate your email / Slack / API notification systems

This Solution Accelerator gives you a **reusable pattern** that you can clone per domain or use case while keeping a consistent Reporting Factory architecture across your Databricks estate.
