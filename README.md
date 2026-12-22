# Enterprise Banking Data Engineering Pipeline

An end-to-end banking analytics project inspired by the data engineering requirements of a large financial institution such as JPMorgan Chase. The pipeline ingests synthetic banking datasets from Amazon S3 into Snowflake, transforms them with dbt Core using a warehouse-native Medallion Architecture, and prepares analytical fact, dimension, and reporting tables.

The project demonstrates ELT, warehouse modeling, SQL-based transformations, data quality, lineage, incremental data handling, and workflow orchestration with Apache Airflow.

> **Disclaimer:** This is an independent portfolio project using entirely synthetic data. It is not affiliated with JPMorgan Chase and does not represent the bank's actual data, systems, architecture, or business results.

## Table of contents

- [Business problem](#business-problem)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Dataset](#dataset)
- [Data model](#data-model)
- [Project structure](#project-structure)
- [Getting started](#getting-started)
- [Airflow orchestration](#airflow-orchestration)
- [Data quality and incremental processing](#data-quality-and-incremental-processing)
- [Reporting](#reporting)
- [Security and cost controls](#security-and-cost-controls)
- [Implementation status](#implementation-status)

## Business problem

A banking platform receives transactional and operational data from multiple systems: customer onboarding, accounts, debit cards, branches, merchants, loans, repayments, and fraud monitoring.

Common engineering challenges include:

- Duplicate and replayed transactions from source systems.
- Inconsistent date formats and missing business identifiers.
- Changing customer risk profiles and transaction statuses.
- Fragmented datasets that must be joined for business reporting.
- Manual ingestion and transformation processes.
- Limited visibility into data quality and dependencies.

This project creates a centralized Snowflake analytics warehouse with reusable SQL models and a structured orchestration workflow.

## Architecture

```mermaid
flowchart TB
    subgraph SRC["Synthetic banking sources"]
        A["Customers · Accounts · Branches"]
        B["Cards · Merchants · Transactions"]
        C["Loans · Loan Payments · Fraud Alerts"]
    end

    S3["Amazon S3<br/>Historical and incremental CSV files"]
    IAM["AWS IAM role<br/>Read-only access and trust policy"]
    A --> S3
    B --> S3
    C --> S3

    subgraph SF["Snowflake · JPMORGAN database · COMPUTE_WH"]
        STAGE["External stage<br/>Storage integration + CSV file format"]
        RAW["STAGING · Raw / Bronze<br/>9 landing tables"]
        SILVER["SILVER<br/>9 cleaned dbt views"]
        GOLD["GOLD<br/>6 dimensions · 3 facts · 3 reporting marts"]
        STAGE -->|"COPY INTO / Snowpipe (planned)"| RAW
        RAW -->|"dbt SQL · standardization & deduplication"| SILVER
        SILVER -->|"dbt ref() · joins, calculations & aggregation"| GOLD
    end

    S3 --> STAGE
    IAM -. "Authorize S3 access" .-> STAGE

    subgraph ORCH["Apache Airflow · Docker Desktop"]
        AF1["Run Silver models"]
        AF2["Run Gold models"]
        AF3["Execute dbt tests"]
        AF1 --> AF2 --> AF3
    end

    DBT["dbt Core<br/>VS Code project · SQL · YAML · Jinja"]
    DBT -. "Model definitions" .-> SILVER
    DBT -. "Model definitions" .-> GOLD
    AF1 -. "Execute dbt" .-> SILVER
    AF2 -. "Execute dbt" .-> GOLD
    AF3 -. "Validate models" .-> GOLD

    GOLD --> PBI["Power BI · planned<br/>Banking analytics and reporting"]

    classDef source fill:#fff7ed,stroke:#c56b19,color:#40230d;
    classDef snow fill:#e7f6ff,stroke:#1976a9,color:#12354f;
    classDef silver fill:#eef2f5,stroke:#8294a8,color:#263849;
    classDef gold fill:#fff3ce,stroke:#bc8f19,color:#493404;
    classDef orchestration fill:#e6f4ef,stroke:#25866a,color:#173e32;
    class A,B,C,S3,IAM source;
    class STAGE,RAW snow;
    class SILVER silver;
    class GOLD,PBI gold;
    class AF1,AF2,AF3,DBT orchestration;
```

**Solid arrows** represent file/data flow or task sequence. **Dashed arrows** represent authorization, model definitions, and orchestration.

The warehouse uses ELT: extract and load source files first, then execute transformations using Snowflake compute. dbt compiles and submits SQL; Snowflake performs the transformations.

The diagram includes the target architecture. Automated Snowpipe ingestion, scheduled Airflow execution, advanced data tests, and Power BI are planned unless verified in the deployed environment.

### Architecture image

To include the presentation-ready architecture image in this repository, save the generated image as `docs/architecture.png` and replace or supplement the Mermaid diagram with:

```markdown
![Enterprise Banking Data Pipeline](docs/architecture.png)
```

## Technology stack

| Technology | Responsibility |
|---|---|
| Amazon S3 | Raw CSV object storage |
| AWS IAM | Scoped permissions and trusted Snowflake access |
| Snowflake | Data warehouse, storage integration, external stage and compute |
| dbt Core 1.11.11 | Transformation, dependencies, tests and documentation |
| dbt Snowflake 1.11.5 | Snowflake adapter |
| SQL / Jinja / YAML | Models, reusable logic and configuration |
| Python 3.12 | Local environment and Airflow DAG development |
| Apache Airflow | Task orchestration (local Docker setup) |
| Docker Desktop / Compose | Containerized development environment |
| Power BI | Planned business intelligence and reporting |
| Git / GitHub | Version control |

## Dataset

The synthetic source package contains 304,018 CSV records across historical and incremental batches. Counts include duplicate deliveries and updated records, not only distinct entities.

| Source | Business key | Historical rows | Incremental rows |
|---|---|---:|---:|
| Branches | `branch_id` | 75 | 0 |
| Customers | `customer_id` | 20,000 | 850 |
| Accounts | `account_id` | 30,000 | 500 |
| Cards | `card_id` | 16,000 | 300 |
| Merchants | `merchant_id` | 1,000 | 0 |
| Transactions | `transaction_id` | 120,100 | 15,350 |
| Loans | `loan_id` | 4,500 | 0 |
| Loan payments | `payment_id` | 90,027 | 3,936 |
| Fraud alerts | `alert_id` | 1,200 | 180 |

Historical transactions cover January 2025 through November 2026. The incremental batch covers December 1–21, 2026, and also contains updates to historical records.

Notable source issues:

- 100 exact historical transaction duplicates.
- 60 valid transaction dates in an alternate format.
- 30 malformed dates, 20 missing account IDs, and 20 invalid transaction statuses.
- 350 existing customers with modified risk tiers.
- 300 existing pending transactions updated to posted.
- 15,000 newly generated transaction IDs and 50 exact replay duplicates in the incremental batch.

The source contains fictional identifiers and contact addresses; it contains no live bank records.

## Data model

### STAGING — raw / Bronze

Raw files are loaded into nine source tables in `JPMORGAN.STAGING`. Original field values are retained as text where practical to allow dbt to identify malformed records instead of rejecting them during ingestion.

### SILVER — standardization

Nine dbt views implement source-specific cleaning:

- Trim and normalize text.
- Convert dates, timestamps, numeric amounts, and risk scores.
- Resolve mixed transaction date formats with `TRY_TO_DATE`.
- Deduplicate by business key using `ROW_NUMBER`, retaining the latest `updated_at` record.
- Reject invalid transactions while preserving legitimate nullable merchant/card relationships.
- Retain consistent business identifiers for Gold joins.

### GOLD — dimensional model

| Model | Grain |
|---|---|
| `dim_customers` | One customer |
| `dim_accounts` | One account |
| `dim_branches` | One branch |
| `dim_cards` | One debit card |
| `dim_merchants` | One merchant |
| `dim_loans` | One loan |
| `fct_transactions` | One transaction |
| `fct_loan_payments` | One scheduled payment record |
| `fct_fraud_alerts` | One fraud alert |
| `daily_transaction_summary` | Date, branch, channel, currency |
| `monthly_loan_performance` | Due month, branch, loan type, currency |
| `monthly_fraud_summary` | Alert month, branch, rule code |

```mermaid
erDiagram
    DIM_CUSTOMERS ||--o{ DIM_ACCOUNTS : owns
    DIM_BRANCHES ||--o{ DIM_ACCOUNTS : services
    DIM_ACCOUNTS ||--o{ DIM_CARDS : issues
    DIM_ACCOUNTS ||--o{ FCT_TRANSACTIONS : records
    DIM_CUSTOMERS ||--o{ FCT_TRANSACTIONS : attributed_to
    DIM_BRANCHES ||--o{ FCT_TRANSACTIONS : attributed_to
    DIM_CARDS o|--o{ FCT_TRANSACTIONS : optional_card
    DIM_MERCHANTS o|--o{ FCT_TRANSACTIONS : optional_merchant
    DIM_CUSTOMERS ||--o{ DIM_LOANS : borrows
    DIM_BRANCHES ||--o{ DIM_LOANS : originates
    DIM_LOANS ||--o{ FCT_LOAN_PAYMENTS : schedules
    FCT_TRANSACTIONS ||--o{ FCT_FRAUD_ALERTS : flags
```

The current dimensions are latest-state dimensions. SCD Type 2 customer history and as-of reporting are future extensions. The diagram describes intended relationships; dbt relationship tests should verify them rather than assuming database-enforced foreign keys.

## Project structure

```text
jpmorgan_snowflake_dbt/
├── README.md
├── .gitignore
├── dbt_project.yml
├── macros/
│   └── generate_schema_name.sql
├── models/
│   ├── silver/
│   │   ├── sources.yml
│   │   ├── accounts.sql
│   │   ├── branches.sql
│   │   ├── cards.sql
│   │   ├── customers.sql
│   │   ├── fraud_alerts.sql
│   │   ├── loan_payments.sql
│   │   ├── loans.sql
│   │   ├── merchants.sql
│   │   └── transactions.sql
│   └── gold/
│       ├── dimensions/
│       │   ├── dim_accounts.sql
│       │   ├── dim_branches.sql
│       │   ├── dim_cards.sql
│       │   ├── dim_customers.sql
│       │   ├── dim_loans.sql
│       │   └── dim_merchants.sql
│       ├── facts/
│       │   ├── fct_transactions.sql
│       │   ├── fct_loan_payments.sql
│       │   └── fct_fraud_alerts.sql
│       └── reporting/
│           ├── daily_transaction_summary.sql
│           ├── monthly_loan_performance.sql
│           └── monthly_fraud_summary.sql
├── tests/                         # Add custom data quality tests
├── snapshots/                     # Planned historical tracking
└── airflow/                       # Orchestration setup
    ├── Dockerfile
    ├── docker-compose.yaml
    ├── dags/
    │   └── banking_pipeline.py
    └── config/
```

This is the intended repository layout. Do not commit the local virtual environment, credentials, generated logs, or Docker secrets.

## Getting started

### 1. Prerequisites

- Python 3.12, VS Code, Git and Docker Desktop.
- Access to an AWS S3 bucket with the synthetic CSVs.
- A Snowflake account, a virtual warehouse, and a role authorized to read source tables and build models.
- The synthetic source dataset and the dbt SQL models.

### 2. Connect S3 and Snowflake

1. Upload the CSV files to the private S3 bucket, keeping the historical and incremental batches separate.
2. Create an AWS IAM role with read access restricted to the relevant S3 prefix.
3. Create a Snowflake storage integration with the role ARN and allowed S3 location.
4. Use `DESC INTEGRATION` to retrieve the Snowflake AWS IAM identity and external ID, then update the IAM role trust policy.
5. Create a named external stage and CSV file format.
6. Load historical files into the corresponding STAGING tables with `COPY INTO`.

Example Snowflake verification, replacing the stage name when needed:

```sql
USE DATABASE JPMORGAN;
USE SCHEMA STAGING;

LIST @BANKING_S3_STAGE;
SHOW TABLES IN SCHEMA JPMORGAN.STAGING;
SELECT COUNT(*) FROM JPMORGAN.STAGING.CUSTOMERS;
```

Historical customer count should be 20,000 if the original CSV was loaded once.

### 3. Install the dbt environment (Windows PowerShell)

From the repository root:

```powershell
py -3.12 -m venv venv
.\venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install dbt-core==1.11.11 dbt-snowflake==1.11.5
dbt --version
```

### 4. Configure the Snowflake profile

Create `profiles.yml` in `$HOME\.dbt\` outside the repository. Match the profile name used by the dbt project.

Example for interactive development using Snowflake-managed password and MFA, if enabled for the user:

```yaml
First_snowflake:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: YOUR_ORGANIZATION-YOUR_ACCOUNT
      user: YOUR_SNOWFLAKE_USERNAME
      password: "{{ env_var('SNOWFLAKE_PASSWORD') }}"
      authenticator: username_password_mfa
      role: YOUR_AUTHORIZED_ROLE
      database: JPMORGAN
      warehouse: COMPUTE_WH
      schema: DEV
      threads: 4
```

Set the password only in the active local environment and never in Git:

```powershell
$secret = Read-Host "Snowflake password" -AsSecureString
$env:SNOWFLAKE_PASSWORD = [System.Net.NetworkCredential]::new("", $secret).Password
dbt debug
```

For unattended execution, use a separate service identity with restricted permissions and RSA key-pair authentication. Do not bypass MFA or store a personal password in the DAG.

### 5. Configure models

`dbt_project.yml`:

```yaml
name: 'jpmorgan_banking'
version: '1.0.0'
profile: 'First_snowflake'
model-paths: ["models"]

models:
  jpmorgan_banking:
    silver:
      +schema: silver
      +materialized: view
    gold:
      +schema: gold
      +materialized: table
```

dbt normally combines the target and custom schemas, producing `DEV_SILVER` and `DEV_GOLD`. The optional `generate_schema_name.sql` override used by this single-developer project maps custom schemas directly to `SILVER` and `GOLD`.

Retain environment-specific schemas in multi-developer and production deployments to avoid overwriting shared objects.

`sources.yml` registers the nine existing Snowflake source tables. For example:

```yaml
version: 2
sources:
  - name: banking
    database: JPMORGAN
    schema: STAGING
    tables:
      - name: customers
      - name: accounts
      - name: branches
      - name: cards
      - name: merchants
      - name: transactions
      - name: loans
      - name: loan_payments
      - name: fraud_alerts
```

Source models use `source('banking', 'customers')`, while downstream models use `ref('customers')`. This establishes the dependency graph without hardcoding model destinations.

### 6. Build and validate

Run from the directory containing `dbt_project.yml`:

```powershell
dbt debug
dbt show --select transactions --limit 10
dbt run --select path:models/silver
dbt run --select path:models/gold
dbt test
```

After defining the required data tests, `dbt build` can execute models and tests in dependency order.

```powershell
dbt build
dbt docs generate
dbt docs serve
```

The documentation site includes dependencies, descriptions and lineage for configured models.

## Airflow orchestration

Local development uses the official Apache Airflow Docker Compose environment (3.3.0). Its Dockerfile installs dbt Core and the Snowflake adapter into a separate Linux virtual environment. The Windows virtual environment is not reused inside the Linux containers.

Mount the repository root into the Airflow containers:

```yaml
volumes:
  # Preserve the existing Airflow volume mappings.
  - ../:/opt/airflow/dbt_project
```

From the `airflow/` folder, after creating the Dockerfile and enabling `build: .` in Compose:

```powershell
docker compose build
docker compose up airflow-init
docker compose up -d
docker compose ps
```

Access the local Airflow UI at **http://localhost:8080**. For local-only development, restrict the published port to localhost and replace default credentials if the environment is exposed.

Verify that the project and dbt are available:

```powershell
docker compose exec airflow-worker ls /opt/airflow/dbt_project
docker compose exec airflow-worker /home/airflow/dbt-venv/bin/dbt --version
```

DAG: `jpmorgan_banking_pipeline`

```mermaid
flowchart LR
    S["Silver transformations"] --> G["Gold transformations"]
    G --> T["Data quality tests"]
```

Before running the DAG, mount a separate Snowflake service profile and private key securely, confirm that `dbt debug` succeeds from inside the worker, and verify the role can access the existing schemas and models. Start with manual DAG triggers; add scheduling, retries, notifications and observability after validation.

The current DAG design orchestrates transformations and tests after ingestion. Snowpipe or an additional ingestion task can automate loading.

## Data quality and incremental processing

### Expected historical reconciliation

| Check | Expected result |
|---|---:|
| Raw historical transaction rows | 120,100 |
| After transaction ID deduplication | 120,000 |
| After invalid date rejection | 119,970 |
| After missing account rejection | 119,950 |
| After invalid transaction status rejection | 119,930 |

The 60 alternate-format dates are corrected rather than discarded. Expected counts assume all original files were successfully loaded once and the specified Silver rules are used.

Recommended data tests:

- `unique` and `not_null` for cleaned business keys.
- Accepted values for statuses, currencies, directions and categories.
- Foreign-key relationship tests between accounts, customers, transactions, loans, and alerts.
- Custom tests for positive transaction amounts and valid date ranges.
- Source freshness checks and rejected-record auditing.

The raw layer can append new deliveries; Silver views resolve duplicate and changed records by business key. Gold tables are rebuilt by dbt when the pipeline runs.

The next milestone is incremental Gold materialization using `MERGE`, explicit unique keys and an ingestion watermark, plus handling late-arriving updates, replayed files and record invalidation. dbt snapshots can preserve customer risk-tier changes as SCD Type 2 history. These mechanisms should be validated against the incremental batch before treating them as implemented.

## Reporting

Gold models support:

| Area | Example metrics |
|---|---|
| Transactions | Posted credit and debit flows, total volume, declined transactions |
| Branch analytics | Transaction volumes and payment performance by branch |
| Customer analysis | Customer segments, account types, KYC and risk profiles |
| Loan performance | Scheduled and paid amounts, missed payments, collection rate |
| Fraud operations | Alert volumes, rule categories, review status, risk-score distribution |
| Channel analytics | ATM, mobile, online, branch and point-of-sale activity |

Example query:

```sql
SELECT
  transaction_date,
  SUM(total_credit_amount) AS credit_volume,
  SUM(total_debit_amount) AS debit_volume,
  SUM(net_transaction_flow) AS net_flow
FROM JPMORGAN.GOLD.DAILY_TRANSACTION_SUMMARY
WHERE currency = 'USD'
GROUP BY transaction_date
ORDER BY transaction_date;
```

Transaction flow is not bank revenue. Fraud alerts do not represent confirmed fraud. Payment collections are grouped by scheduled due month, and the simulated dataset is not a double-entry ledger or contractual loan amortization system.

## Security and cost controls

- Keep the source S3 bucket private and use least-privilege IAM permissions.
- Use a Snowflake storage integration instead of long-lived AWS keys.
- Restrict dbt to an authorized role; avoid ACCOUNTADMIN for routine model execution.
- Protect Snowflake credentials and private keys with local secret storage or a secrets manager.
- Use an appropriately sized development warehouse, auto-suspend, and monitor warehouse credits.
- Preserve original raw data and quarantine rejected records for reproducibility.
- Keep development and production schemas isolated for shared environments.

Suggested `.gitignore`:

```gitignore
venv/
.venv/
.env
**/.env
profiles.yml
**/profiles.yml
*.pem
*.p8
*.key
*.p12
*.pfx
target/
dbt_packages/
logs/
**/__pycache__/
airflow/logs/
airflow/config/airflow.cfg
airflow/config/webserver_config.py
```

Always review staged files with `git status` and `git diff --cached` before committing. Rotate any credentials that have been exposed.

## Implementation status

| Component | Status |
|---|---|
| Synthetic CSV source datasets | Generated |
| AWS S3 storage integration and Snowflake raw layer | Configured in the project workflow |
| Local dbt connection and Silver models | Connection and model execution confirmed during development |
| Gold dimensions, facts and reporting SQL | Designed; verify all models build successfully |
| Docker / Airflow integration | Setup in progress |
| Snowpipe automation | Planned |
| Expanded dbt data quality tests and quarantine | Planned |
| Incremental Gold MERGE and SCD Type 2 | Planned |
| Power BI dashboards | Planned |

Status reflects the documented development workflow, not a live verification of the GitHub repository or Snowflake account.

## References

- [Snowflake storage integration for Amazon S3](https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration)
- [dbt documentation](https://docs.getdbt.com/)
- [dbt custom schema names](https://docs.getdbt.com/docs/build/custom-schemas)
- [Apache Airflow Docker Compose quickstart](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/)
- [Snowflake key-pair authentication](https://docs.snowflake.com/en/user-guide/key-pair-auth)

---

**Author:** Shoeb Khan

Data engineering portfolio project demonstrating Snowflake ELT, dimensional modeling, SQL transformations with dbt, and Airflow orchestration.
