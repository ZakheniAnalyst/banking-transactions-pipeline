# End-to-End Fintech Banking Data Pipeline (`S3 → Databricks → dbt Core → Airflow`)

An end-to-end, cloud-native **Analytics Engineering & Data Engineering** pipeline built on a **5.87M-row, 10-table relational banking dataset**. Designed with a zero-local-footprint cloud workflow (**GitHub Codespaces**), this project implements a **Medallion Lakehouse Architecture** in **Databricks Unity Catalog**, **Slowly Changing Dimensions (SCD Type 2)**, **incremental Delta `MERGE` fact tables**, **automated fintech ledger reconciliation tests**, and **Apache Airflow orchestration**.

---

## Architecture Overview

```mermaid
flowchart LR
    A[Kaggle Banking Dataset<br/>10 CSVs / ~5.87M Rows] -->|Python + Boto3 + PyArrow<br/>Row & Byte Validation| B[(AWS S3 Data Lake<br/>Partitioned Parquet + Manifest)]
    B -->|Databricks SDK + Unity Catalog Volume<br/>CTAS + Count Assertions| C[(Databricks Bronze<br/>workspace.bronze)]
    C -->|dbt Core Views<br/>Type Casting & Standardization| D[(Databricks Silver<br/>workspace.silver)]
    D -->|dbt Snapshot<br/>SCD Type 2 History| E[(SCD2 Snapshots<br/>workspace.snapshots)]
    D & E -->|dbt Incremental MERGE<br/>Point-in-Time Joins & Tests| F[(Databricks Gold<br/>workspace.gold)]
    F -->|DirectQuery / Import| G[Power BI Executive Dashboards]
    H[Apache Airflow 3<br/>GitHub Codespaces] -.->|Orchestrates| A & B & C & D & E & F
```

### Tech Stack
* **Cloud Storage:** AWS S3 (`eu-north-1`) — Partitioned Parquet landing zone (`load_date=YYYY-MM-DD`) + CSV validation manifests
* **Ingestion & Validation:** Python (`boto3`, `pyarrow`, `pandas`, `kaggle`, `databricks-sdk`)
* **Data Warehouse / Lakehouse:** Databricks Unity Catalog (`workspace.bronze`, `workspace.silver`, `workspace.snapshots`, `workspace.gold`)
* **Transformations & Data Quality:** `dbt-core` + `dbt-databricks` (`dbt_utils`, SCD Type 2 `dbt snapshot`, incremental `MERGE` models, custom reconciliation tests)
* **Orchestration:** Apache Airflow 3 (`airflow standalone` running in GitHub Codespaces)
* **BI & Visualization:** Microsoft Power BI (connected to `workspace.gold`)

---

## Dataset & Scale (`5,868,950` Total Rows)

The pipeline ingests and models **10 normalized banking tables** spanning core retail banking, card payments, lending, branch operations, and customer support:

| Domain | Bronze Table | Row Count | Key Entities & Metrics |
| :--- | :--- | ---: | :--- |
| **Core Banking** | `customers` | 60,000 | Demographics, income, occupation, credit score |
| **Core Banking** | `accounts` | 95,000 | Account type, balance, open date, account status |
| **Core Banking** | `transactions` | 2,000,000 | Deposits, withdrawals, transfers, channel, merchant category |
| **Card Payments** | `cards` | 65,000 | Card type, issue/expiry dates, credit limit, status |
| **Card Payments** | `card_transactions` | 3,000,000 | Card spend timestamps, merchant category, fraud flags |
| **Lending** | `loans` | 22,000 | Loan type, principal amount, interest rate, term, status |
| **Lending** | `loan_payments` | 600,000 | Installment payments, principal/interest split, late flags |
| **Operations** | `branches` | 150 | Branch locations, city, state, IFSC codes |
| **Operations** | `employees` | 1,800 | Staff roles, branch assignments, hire dates, salaries |
| **Customer Care** | `support_tickets` | 25,000 | Issue types, open/resolution dates, CSAT scores |

---

## Data Modeling & Engineering Highlights

### 1. Automated S3 Parquet Ingestion & Manifest Validation (`scripts/ingest_to_s3.py`)
* Downloads raw CSVs into ephemeral `/tmp` storage, injects audit metadata (`_ingested_at_utc`, `_source_file`), and converts files to compressed **Parquet** in memory via `pyarrow`.
* Performs post-upload `head_object` byte checks and read-back Parquet row-count verification before writing a daily `_manifests/manifest_YYYY-MM-DD.csv` audit log to S3.

### 2. Medallion Transformations (`dbt_project/`)
* **Bronze (`workspace.bronze`):** Raw Delta tables loaded from Unity Catalog Volumes with automated source-to-target row-count assertions (`scripts/load_s3_to_databricks.py`).
* **Silver (`workspace.silver`):** 10 standardized staging views (`stg_*`) casting raw string dates to `DATE`/`TIMESTAMP` and financial figures to `DECIMAL(18, 2)`.
* **Snapshots (`workspace.snapshots`):** **SCD Type 2** history tracking (`strategy='check'`) on mutable entities:
  * `snap_customers` (tracks `city`, `state`, `occupation`, `annual_income`, `credit_score`)
  * `snap_accounts` (tracks `account_type`, `status`, `branch_id`)
  * `snap_cards` (tracks `credit_limit`, `status`)
  * `snap_loans` (tracks `interest_rate`, `status`)
* **Gold Star Schema (`workspace.gold`):**
  * **Dimensions:** `dim_customers`, `dim_accounts`, `dim_cards`, `dim_loans`, `dim_branches`, `dim_employees` (exposing surrogate `*_sk` keys, `valid_from`, `valid_to`, and `is_current` flags).
  * **Incremental Fact Tables (`MERGE`):** `fct_transactions`, `fct_card_transactions`, `fct_loan_payments`, and `fct_support_tickets`—each performing **point-in-time joins** (`txn_timestamp >= valid_from AND txn_timestamp < valid_to`) so historical events accurately reflect the customer's credit score, card limit, or loan interest rate active at the exact moment of the transaction.

### 3. Fintech Data Quality & Reconciliation Tests (`48` Automated Tests)
* **Source & Mart Integrity:** `unique` and `not_null` assertions on all natural primary keys and SCD Type 2 surrogate keys.
* **Custom Ledger Reconciliation (`tests/assert_loan_payment_reconciliation.sql`):** Verifies that `principal_component + interest_component = amount_paid` within a `$0.01` tolerance across all `600,000` loan payment records.

### 4. End-to-End Airflow Orchestration (`airflow/dags/banking_databricks_pipeline.py`)
Orchestrates the full pipeline sequentially inside GitHub Codespaces:
```text
extract_kaggle_to_s3_parquet >> load_s3_to_databricks_bronze >> dbt_install_packages >> dbt_build_silver_scd2_gold
```

---

## Repository Structure

```text
banking-transactions-pipeline/
├── airflow/
│   └── dags/
│       └── banking_databricks_pipeline.py   # Airflow 3 DAG orchestrating EL + dbt
├── dbt_project/
│   ├── macros/
│   │   └── generate_schema_name.sql         # Clean Unity Catalog schema routing
│   ├── models/
│   │   ├── staging/                         # 10 Silver views + sources.yml tests
│   │   └── marts/                           # 6 Gold dimensions + 4 incremental facts
│   ├── snapshots/
│   │   └── scd2_snapshots.yml               # 4 SCD Type 2 check-strategy snapshots
│   ├── tests/
│   │   └── assert_loan_payment_reconciliation.sql
│   ├── dbt_project.yml
│   ├── packages.yml
│   └── profiles.yml                         # Env-var driven Databricks connection
├── scripts/
│   ├── ingest_to_s3.py                      # Kaggle -> S3 Parquet + manifest validator
│   └── load_s3_to_databricks.py             # S3 -> Unity Catalog Volume -> Bronze Delta
├── requirements.txt
└── README.md
```

---

## How to Run (Zero-Local-Footprint Cloud Setup)

1. **Launch GitHub Codespaces** on this repository and configure repository Codespaces Secrets:
   * `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`
   * `KAGGLE_API_TOKEN`
   * `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_TOKEN`
2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```
3. **Run the pipeline manually or via Airflow:**
   ```bash
   python3 scripts/ingest_to_s3.py
   python3 scripts/load_s3_to_databricks.py
   cd dbt_project && dbt deps --profiles-dir . && dbt build --profiles-dir .
   ```
