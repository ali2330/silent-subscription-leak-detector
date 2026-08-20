# Silent Subscription Leak Detector

A Big Data project for detecting silent financial leakage caused by forgotten subscriptions, gradual price increases, failed payment patterns, cancelled subscriptions that continue charging, and low-usage paid services.

The implementation follows the supplied architecture exactly:

```mermaid
flowchart TD
    A[CSV] --> B[HDFS]
    B --> C[Spark / PySpark]
    C --> D[Data Cleaning & Transformation]
    D --> E[Feature Engineering]
    E --> F[Leak Detection & Risk Scoring]
    F --> G[Curated Dataset]
    G --> H[Hive / SQL]
    G --> I[Dashboard]
```

> The raw CSV is stored in HDFS first. Spark/PySpark is the only processing layer in the main architecture. Hive/SQL and the dashboard consume the curated outputs produced by Spark; they do not read the raw CSV directly.

## Project Objectives

The project processes subscription transaction data at scale and produces interpretable risk scores for both subscriptions and customers. The purpose of the score is to prioritize investigation. It is not a legal, accounting, or fraud verdict.

The supplied dataset contains 1.5 million transaction records, 50,000 customers, 85,000 subscription identifiers, 23 merchants, and 19 columns. The data contains no account or card identifier, so cross-account or cross-card leakage cannot be proven. The analysis is performed at `customer_id` and `subscription_id` level.

## Architecture Layers

| Layer | Implementation | Output |
|---|---|---|
| CSV | Input transaction file | Original raw data |
| HDFS | Hadoop Distributed File System | Durable raw data zone |
| Spark / PySpark | `src/pipeline.py` | Distributed processing |
| Data Cleaning / Transformation | `clean_and_transform()` | Typed, deduplicated, valid transactions |
| Feature Engineering | `engineer_features()` | Price, usage, payment, and cancellation features |
| Leak Detection & Risk Scoring | `detect_leak_and_score()` | Subscription risk signals and scores |
| Curated Dataset | `build_customer_curated()` plus curated outputs | Dashboard- and SQL-ready datasets |
| Hive / SQL | `hive/curated_tables.sql` | External tables and analytical views |
| Dashboard | CSV extracts in `dashboard/output` | Power BI-ready data |

## Detection Rules

| Rule | Condition | Interpretation |
|---|---|---|
| `PRICE_CREEP` | Current amount is at least 10% above original price | Possible gradual price increase or unexplained charge difference |
| `UNUSED_SUBSCRIPTION` | Last usage was at least 60 days before the transaction | Paid service with weak or absent recent usage |
| `CANCELLED_BILLING` | Subscription is cancelled and transaction status is successful | Possible billing after cancellation |
| `FAILED_PAYMENTS` | At least three failed transactions for the subscription | Repeated payment failure requiring review |

Subscription risk score weights are intentionally transparent: price creep contributes 30 points, unused subscription contributes 30 points, cancelled billing contributes 40 points, and repeated failed payments contribute 20 points. The score maps to `LOW`, `MEDIUM`, or `HIGH`.

Customer risk is calculated from independent indicators rather than blindly summing every transaction. This avoids incorrectly classifying every customer as high risk simply because a customer has many monthly transactions.

## Repository Structure

```text
silent-subscription-leak-detector/
├── data/
│   ├── raw/                         # Raw CSV landing area
│   └── curated/                     # Local curated output area
├── src/
│   └── pipeline.py                  # Main architecture-aligned PySpark pipeline
├── hive/
│   └── curated_tables.sql           # Hive external tables and SQL views
├── dashboard/
│   └── README.md                    # Dashboard design and Power BI instructions
├── scripts/
│   ├── upload_to_hdfs.ps1           # CSV -> HDFS on Windows
│   ├── export_powerbi.py            # Curated Parquet -> Power BI CSV
│   ├── local_prototype.py            # Local fallback when Spark is not installed
│   └── run_pipeline.ps1             # Convenience runner
├── spark/                            # Earlier streaming and batch jobs
├── producer/                         # Optional Kafka producer
├── docker-compose.yml                # Kafka, HDFS, Spark, Hive metastore services
├── requirements.txt
└── README.md
```

## Windows Setup

The recommended Windows setup is Docker Desktop plus Python. Install Docker Desktop, Python 3.11 or newer, Java 8 or 11, and Power BI Desktop. Docker Desktop should be running before starting the infrastructure.

Open PowerShell in the project directory:

```powershell
cd C:\bigdata\silent-subscription-leak-detector
python -m pip install -r requirements.txt
docker compose up -d
docker compose ps
```

The compose file provides Kafka, Zookeeper, NameNode, DataNode, Spark, PostgreSQL, and Hive Metastore. The project is designed for an academic local cluster, not a production deployment.

## Step 1: CSV to HDFS

Upload the raw CSV into HDFS:

```powershell
.\scripts\upload_to_hdfs.ps1 `
  -InputCsv "C:\bigdata\silent-subscription-leak-detector\subscription_transactions_1_5M.csv"
```

Verify the HDFS upload:

```powershell
docker exec namenode hdfs dfs -ls -h /data/silent_leak/raw
```

## Step 2: Run Spark / PySpark

Run the main pipeline against the raw file in HDFS:

```powershell
docker exec spark spark-submit `
  --master local[*] `
  /opt/project/src/pipeline.py `
  --input hdfs://namenode:9000/data/silent_leak/raw/subscription_transactions.csv `
  --input-format csv `
  --output hdfs://namenode:9000/data/silent_leak/curated
```

If the Spark image does not contain the project source mount in your Docker version, run Spark locally after installing PySpark:

```powershell
spark-submit `
  --master local[*] `
  src\pipeline.py `
  --input "C:\bigdata\silent-subscription-leak-detector\subscription_transactions_1_5M.csv" `
  --input-format csv `
  --output "C:\bigdata\silent-subscription-leak-detector\data\curated"
```

## Step 3: Create Hive Tables

The curated Parquet output is registered in Hive using:

```powershell
hive -f hive\curated_tables.sql
```

The key Hive views are:

```sql
SELECT * FROM silent_subscription_leaks.v_customer_risk_summary;
SELECT * FROM silent_subscription_leaks.v_top_leak_subscriptions;
```

## Step 4: Prepare the Dashboard

Export curated Parquet datasets to UTF-8 CSV files for Power BI:

```powershell
python scripts\export_powerbi.py `
  --input data\curated `
  --outdir dashboard\output
```

In Power BI Desktop, import these files:

```text
dashboard/output/curated_customers.csv
dashboard/output/curated_subscriptions.csv
dashboard/output/curated_merchants.csv
```

Recommended dashboard pages are Executive Overview, Customer Risk, Subscription Investigation, and Merchant Overview. Use `customer_id` to relate customer and subscription tables, and use `merchant` for merchant analysis.

## Local Fallback

If Spark, Hadoop, or Hive cannot be installed before the presentation, run the local fallback. It uses the same business rules on the real CSV and produces Power BI files:

```powershell
python scripts\local_prototype.py `
  --input "C:\bigdata\silent-subscription-leak-detector\subscription_transactions_1_5M.csv" `
  --outdir dashboard\output
```

This fallback does not replace the Big Data architecture. It is only a practical way to produce dashboard outputs while demonstrating the distributed architecture separately.

## Limitations and Data Quality Notes

The dataset is monthly-only and all records are from Egypt. The `amount` field is greater than `original_price` in many records, but the dataset does not provide tax, discount, promotion, currency, or upgrade columns. Therefore, `PRICE_CREEP` must be presented as a review signal rather than proven price fraud.

The dataset also contains historical usage dates earlier than subscription start dates. The Spark cleaning stage preserves the financial transaction but nulls an invalid usage date. This is safer than deleting the entire transaction.

## Presentation Storyline

Start with the business problem: subscription leakage is distributed across many recurring transactions and is difficult to inspect manually. Then show the architecture: CSV lands in HDFS, Spark performs distributed cleaning and feature engineering, the scoring layer creates explainable risk attributes, and the curated layer feeds Hive/SQL and the dashboard. Finish with the dashboard showing high-risk customers, recoverable amounts, top merchants, and the reasons behind every flagged subscription.
