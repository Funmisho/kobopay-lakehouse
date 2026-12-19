# KoboPay Lakehouse

An incremental Databricks lakehouse for KoboPay, built on the medallion architecture. The platform ingests transaction data, applies data quality and standardisation rules, and produces analytics for payment reliability, transfer patterns, transaction activity and suspicious-account screening.

## 1. Business Problem

KoboPay is a fictional Nigerian mobile money provider experiencing payment reliability and operational challenges.

Its leadership needs better visibility into:

- Payment failure rates across banks and the reasons behind failed transactions.
- Inter-state transfer corridors and changes in transaction activity during December.
- Peak transaction hours using Lagos local time.
- Accounts exhibiting unusual transaction behaviour.
- Potential duplicate charges and failed transactions where wallets were debited.

The project builds a data platform to transform fragmented, inconsistent transaction records into reliable analytical datasets that support these decisions.


## 2. Architecture

KoboPay uses a medallion architecture implemented with Databricks, Unity Catalog and Lakeflow Spark Declarative Pipelines.

![KoboPay Lakehouse Architecture](docs/images/kobopay_architecture.png)

The platform separates raw ingestion, data refinement and business-level analytics:

- **Bronze:** Auto Loader ingests CSV and JSONL transaction files, preserving source metadata and combining the two formats.
- **Silver:** Standardises transaction fields, parses timestamps, deduplicates records, enriches reference data and applies data quality checks.
- **Gold:** Produces analytical datasets for payment reliability, transfer corridors, hourly activity, account screening and financial reconciliation.

### Pipeline Execution

The Lakeflow Spark Declarative Pipeline orchestrates the processing flow across the Bronze, Silver and Gold layers, with dependencies between the pipeline's data processing steps shown below.

![Lakeflow Pipeline Run](docs/images/lakeflow_pipeline_run.png)

### Technology Stack

| Technology | Purpose |
|---|---|
| Databricks | Lakehouse development and execution |
| Apache Spark / PySpark | Distributed data processing |
| Delta Lake | Analytical storage |
| Unity Catalog | Data organisation and governance |
| Auto Loader | Incremental file ingestion |
| Lakeflow Spark Declarative Pipelines | Declarative data transformations |
| Databricks SQL | Analytics, validation and dashboarding |

## 3. Data Sources

The project uses synthetic KoboPay operational data covering 1 November to 18 December 2026.

| Dataset | Description |
|---|---|
| Transaction batches | Transaction records supplied as CSV and JSONL |
| Users | Customer reference information |
| Wallets | Wallet-to-customer relationships |
| Banks | Bank reference information |
| Failed payment reasons | Failure codes, descriptions and categories |

The transaction data contains deliberate quality issues, including duplicate records, missing and invalid amounts, inconsistent naming conventions, multiple timestamp formats and unmatched reference IDs.

## 4. Medallion Implementation

### Bronze: Raw Ingestion

The Bronze layer ingests transaction files while retaining their source-level information.

- CSV and JSONL data are ingested separately.
- Auto Loader supports incremental file discovery.
- Source file metadata is retained for traceability.
- A unified Bronze dataset combines both transaction formats.

### Silver: Standardisation and Data Quality

The Silver layer converts inconsistent source records into a consistent analytical structure.

Key transformations include:

- Standardising transaction statuses, bank names and state names.
- Parsing multiple timestamp formats.
- Converting monetary fields into decimal types.
- Identifying duplicate transactions using transaction identifiers and business attributes.
- Enriching transactions with user, wallet and failure-reason reference data.
- Checking wallet ownership against customer records.
- Classifying missing, zero and negative transaction amounts.
- Flagging failed or pending transactions where the wallet was debited.

### Gold: Business Analytics

The Gold layer produces datasets for business reporting and investigation.

| Analytical dataset | Purpose |
|---|---|
| Bank performance | Success and failure rates by bank |
| Bank failure reasons | Distribution of failure categories by bank |
| Transfer corridors | Successful transfers between states |
| Corridor trends | November-to-December corridor changes |
| Hourly activity | Transaction volume and failure rates by hour |
| Suspicious accounts | Accounts flagged by velocity-based screening |
| Potential duplicates transactions | Potential duplicate transaction candidates |
| Debit exposure | Failed or pending transactions with wallet debit indicators |

## 5. Dashboard

The interactive KoboPay dashboard is built in Databricks AI/BI. Access requires permission to the Databricks workspace. The dashboard definition is available in the `dashboard/` directory.

### Executive Overview
![Executive Overview](docs/images/dashboard_executive.png)

*Transaction volumes, outcomes, failure rate and total recorded value.*

### Bank Performance
![Bank Performance](docs/images/dashboard_bank_performance.png)

*Bank-level failure rates and the distribution of transaction failure reasons.*

### Transfer Corridors
![Transfer Corridors](docs/images/dashboard_corridors_activity.png)

*Transfer volumes and corridor-level movement between November and December.*

### Transaction Activity
![Transaction Activity](docs/images/dashboard_transaction_activity.png)

*Hourly transaction patterns and failure rates.*

### Risk and Reconciliation
![Risk and Reconciliation](docs/images/dashboard_risk_reconciliation.png)

*Suspicious-account flags, potential duplicate transactions and failed-but-debited exposure.*

## 6. Data Quality and Validation

Data quality controls are applied throughout the transformation process.

Examples include:

- Non-null transaction identifiers and timestamps.
- Valid transaction status checks.
- Duplicate transaction identification.
- Monetary amount classification.
- Wallet and customer reference integrity.
- Wallet ownership validation.
- Final Silver-layer record and uniqueness checks.

### Data Quality Results

| Metric | Result |
|---|---:|
| Raw transaction records | 217,815 |
| Deduplicated Silver records | 216,087 |
| Unique transaction identifiers | 216,087 |
| Missing transaction identifiers | 0 |
| Missing timestamps | 0 |
| Invalid transaction statuses | 0 |
| Invalid or unavailable amounts | 2,052 |

The Silver layer retains records with data quality issues where appropriate, rather than silently discarding potentially useful operational information.

## 7. Key Business Findings

### Payment Reliability

- Wema Bank recorded the highest resolved-payment failure rate at approximately 13.85%.
- Moniepoint recorded the largest absolute number of failed transactions, with 1,571.
- Beneficiary bank timeout was the dominant failure reason for Wema, Polaris and Union Bank.

### Transfer Activity

- Lagos-to-Lagos was the largest transfer corridor by volume.
- Lagos-to-Enugu, Lagos-to-Anambra and Lagos-to-Imo experienced substantial increases in daily average transfer volume between November and December.
- Comparing daily averages accounts for the different lengths of the two reporting periods.

### Peak Transaction Activity

- 20:00 was the busiest transaction hour in Lagos time, with 20,265 transactions.
- Activity was particularly high between 19:00 and 21:59.

### Account Screening

The notebook-based investigation identified 65 flagged wallets out of 5,287 evaluated wallets using transaction velocity and repeat-pattern indicators.

The production Lakeflow pipeline currently identifies 52 wallets using velocity-based screening.

These are investigation signals, not confirmed cases of fraud.

### Financial Reconciliation

- 911 potential duplicate-charge candidates were identified, involving 727 customers.
- Failed and pending transactions with wallet debit indicators represented approximately ₦45.27 million in valid-amount reconciliation exposure.

These figures require settlement and reversal reconciliation. They should not be interpreted as confirmed financial losses or duplicate charges.

## 8. Repository Structure

```text
kobopay-lakehouse/
│
├── notebooks/
│   ├── 00_kobopay_starter
│   ├── 01_bronze_ingestion
│   ├── 02_silver_transformation
│   └── 03_gold_analytics
│
├── pipelines/
│   └── kobopay_pipeline.py
│
├── sql/
│   ├── analytics/
│   └── validation/
│
├── tests/
│
├── docs/
│
├── dashboard/
│
├── .gitignore
└── README.md
```

The notebooks support transformation development, profiling and analytical investigation. The declarative Lakeflow pipeline provides a repeatable implementation of the medallion processing flow.

## 9. Running the Project

### Prerequisites

- A Databricks workspace with Unity Catalog enabled.
- Access to a serverless compute environment.
- Permissions to create and manage the required catalog objects.
- The KoboPay dataset supplied with the hackathon.

### Setup

1. Clone or import this repository into a Databricks workspace.
2. Create the `kobopay` catalog and the required schemas.
3. Create a Unity Catalog Volume for raw landing files.
4. Upload the supplied transaction batches and reference datasets to the landing volume.
5. Configure the notebook and pipeline source paths to match the workspace.
6. Run the Bronze ingestion, Silver transformation and Gold analytics workflows.
7. Configure and execute the Lakeflow pipeline.

Raw source data is maintained in the Unity Catalog Volume rather than committed to GitHub.

## 10. Design Considerations and Limitations

- The solution uses incremental ingestion to support the arrival of new transaction files.
- Bronze preserves source-level information for traceability.
- Silver applies standardisation and data quality controls without treating every imperfect record as disposable.
- Reporting periods and transaction hours are interpreted using the `Africa/Lagos` timezone.
- Suspicious-account rules are heuristic screening mechanisms and require further investigation before action.
- Potential duplicate charges require confirmation against payment references, recipient details and settlement records.
- Failed-but-debited amounts represent reconciliation exposure, not confirmed losses.
- The implementation is designed around the constraints of Databricks Free Edition.

## 11. Project Status

Developed as part of the Lagos Databricks User Group (LDUG) HackDecember 2026 Databricks hackathon.

The project demonstrates an end-to-end lakehouse workflow, from raw transaction ingestion through data quality processing to business-focused analytics.