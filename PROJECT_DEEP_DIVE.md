# FinStream: Critical Project & Use-Case Guide

## 1. Executive Summary

FinStream is a small, reproducible financial data-engineering system that demonstrates how a realistic transaction feed moves from an untrusted source to an analytics-ready PostgreSQL warehouse.

The repository intentionally uses a narrow technology stack:

- Python 3.11-compatible scripts
- PySpark 3.5 for distributed processing in AWS mode
- PostgreSQL for dimensions, facts, indexes, views, and reconciliation
- S3 for durable object storage in AWS mode
- RDS PostgreSQL for the warehouse in AWS mode
- EC2, IAM, security groups, boto3, and JDBC for AWS deployment
- Bash for lightweight orchestration

This is a synthetic project, but the design solves real operational problems: duplicate transactions, malformed source records, merchant enrichment, warehouse loading, join performance, post-load auditing, and analytical reporting.

## 2. Real-World Business Problem

A bank, payment processor, e-commerce company, or fintech platform may receive transactions from cards, ACH systems, mobile applications, merchant systems, and third-party providers.

The source data is not automatically reliable. One or more upstream systems may provide:

- Missing customer IDs
- Missing transaction timestamps
- Negative or zero payment amounts
- Values outside the accepted currency or channel lists
- Duplicate `transaction_id` values
- Delayed, repeated, or partially delivered records
- Merchant IDs that require descriptive attributes

These records cannot be loaded directly into a financial reporting database. Incorrect data could inflate revenue, break joins, produce false fraud alerts, or create reconciliation differences.

## 3. Real-World Use Cases

### Revenue and GMV reporting

Analysts need daily posted gross merchandise value by currency and a count and average of transactions.

The `vw_daily_gmv` view is the reporting interface for this use case.

### Customer spending analysis

Risk, loyalty, and finance teams need to know how much a customer spends over a rolling period.

The `vw_customer_7d_spend` view uses a window function to calculate seven-day customer spend and moving spend average.

### Merchant anomaly detection

A payment or fraud team wants transactions that are unusual relative to other transactions from the same merchant.

The `vw_high_spend_anomalies` view calculates a Z-score and returns transactions at least three standard deviations from the merchant mean.

### Data-quality operations

The system preserves invalid records separately instead of silently discarding them. The quarantine layer supports debugging, operator review, source-system correction, and audit evidence.

### Reconciliation

After loading, the warehouse reports dimensions, fact count, amount total, and orphan counts. This helps detect incomplete or incorrect loads before downstream reports consume the data.

## 4. Project Objective

The objective is to turn three kinds of synthetic raw data into one query-ready star schema:

```text
Raw transactions -----> Validation and dedupe -----> Fact table
             \
              +---------> Merchant enrichment ----> Merchant dimension

Raw customers ---------> Customer dimension
Raw merchants ---------> Merchant dimension

Processed fact and dimensions -> PostgreSQL -> Analytical views
```

The project demonstrates the complete basic data-engineering lifecycle:

1. Generate or ingest source data.
2. Store source data without modifying the original copy.
3. Validate and classify records.
4. Quarantine invalid records.
5. Deduplicate valid records.
6. Enrich fact records with descriptive dimensions.
7. Load cleaned data into an analytical warehouse.
8. Reconcile and expose reporting views.

## 5. Folder Structure and Purpose

```text
finstream/
├── README.md                     High-level setup and run instructions
├── PROJECT_DEEP_DIVE.md          Critical use-case and implementation guide
├── requirements.txt              Python runtime dependencies
├── .env.example                  Safe environment-variable template
├── infra/
│   ├── aws_setup_steps.md        EC2, S3, RDS, IAM, and security setup
│   └── iam_ec2_policy.json       Least-privilege AWS role policy
├── src/
│   ├── 01_generate_raw.py        Raw data generation
│   ├── 02_spark_etl.py           Validation, dedupe, quarantine, enrichment
│   └── 03_load_rds.py            Join benchmark and warehouse loading
├── sql/
│   └── warehouse_and_views.sql   Warehouse DDL, views, indexes, reconciliation
├── data/                         Local-only runtime data, intentionally gitignored
│   ├── raw/
│   ├── processed/
│   └── quarantine/
└── run_pipeline.sh               Single-command orchestration
```

### `README.md`

Provides an architectural overview, local and AWS commands, benchmark discussion, and AWS setup pointers.

### `requirements.txt`

Defines the Python dependencies: PySpark, boto3, psycopg2, python-dotenv, and Faker.

### `.env.example`

Documents environment values. Actual `.env` credentials must not be committed.

### `infra/aws_setup_steps.md`

Gives operational AWS instructions. It is documentation rather than infrastructure-as-code.

### `infra/iam_ec2_policy.json`

Grants access to the configured FinStream S3 object prefixes and CloudWatch operations. It avoids embedding AWS access keys.

### `run_pipeline.sh`

Creates local directories, loads `.env`, runs generation, transformation, loading, and SQL setup, and stops when a command fails.

## 6. Detailed Code Review

## `src/01_generate_raw.py`

### Responsibility

This file creates synthetic source data for repeatable testing. In AWS mode it is designed to generate PySpark DataFrames and write to S3. In local mode it writes CSV files into `data/raw` using standard Python and Faker to avoid Windows-Hadoop dependencies.

### `spark_session()`

Creates a local or EC2 SparkSession.

What it does:

- Names the Spark application.
- Sets 64 shuffle partitions.
- Enables adaptive query execution.
- Uses dynamic partition overwrite behavior.
- Configures Hadoop binary environment variables for Windows when available.

Why:

- Predictable Spark configuration makes local and AWS runs easier to compare.
- Windows Hadoop binaries prevent local filesystem failures when they are available.
- AQE allows Spark to adjust shuffle and join behavior at runtime.

Trade-offs:

- 64 partitions is suitable for a demo, not every production cluster.
- Windows native configuration is a portability workaround, not a recommendation for production.

### `root_uri()`

Converts the target storage path to either:

- A local `file` URI
- An `s3a://` URI

It uses `ENV_MODE` to determine behavior.

Why:

- The pipeline can run against different storage backends without separate application branches for the entire workflow.

Trade-off:

- A raw environment-variable check is simple but should be centralized in a production configuration system.

### `generate_customers(spark, count)`

Creates 10,000 synthetic customer rows with names, emails, risk scores, loyalty tiers, countries, and membership dates.

Why:

- Customer dimensions need realistic identifiers and attributes for joins and reporting.

Trade-off:

- This data is deterministic only in structure, not necessarily in generated fake names.

### `generate_merchants(spark, count)`

Creates 500 merchant records with merchant names, categories, and countries.

Why:

- Fact transactions only store merchant IDs; descriptive fields belong in a dimension.

Trade-off:

- Merchant data is synthetic and does not include SCD history or real merchant identifiers.

### `main()`

Parses `--rows`, selects local or AWS mode, generates defects, and writes raw data.

Local behavior:

- Clears runtime folders.
- Writes `customers.csv`, `merchants.csv`, and `transactions.csv`.
- Adds approximately 2% null customer IDs.
- Adds negative amounts at the specified interval.
- Adds duplicate transaction rows every 500 records.

AWS behavior:

- Uses PySpark `spark.range()` to create a scalable synthetic fact feed.
- Creates skewed merchant references.
- Writes partitioned CSV source files under S3 raw prefixes.

Why:

- Fault injection allows the quality engine to be demonstrated and tested consistently.
- Partitioned raw data resembles incremental lakehouse ingestion.

Trade-offs:

- CSV is simple for demos but slower and less type-safe than Parquet for analytical processing.
- The 30% skew in the AWS branch is useful for join and benchmark exercises but not a real source guarantee.
- Local generation no longer uses distributed PySpark by design, so it is useful for Windows and small local runs rather than demonstrating scale.

## `src/02_spark_etl.py`

### Responsibility

This file validates raw transactions, removes duplicate transaction IDs, routes invalid records to quarantine, enriches facts with merchant attributes, and writes processed dimensions and facts.

### `build_spark()`

Creates the ETL SparkSession with adaptive execution, AQE skew joining, 64 partitions, and Snappy Parquet configuration.

Why:

- Consistent settings allow repeatable local and AWS execution.
- Snappy reduces storage and read time compared with uncompressed files.

Trade-off:

- AQE tuning does not replace proper capacity planning or data partition selection.

### `uri(path)`

Returns a local or S3 processed/raw location based on `ENV_MODE`.

Why:

- It centralizes storage path selection.

Trade-off:

- The file does not validate that required S3 bucket environment variables exist before use.

### `read_csv(spark, path)`

Reads an input CSV with a header and inferred schema.

Why:

- It is easy to execute for a CSV-based source.

Trade-off:

- Inferred schemas can silently choose incorrect types. Production pipelines should use explicit schema contracts.

### `classify_quality(df)`

Adds an `error_reason` and splits the DataFrame into valid and invalid collections.

Checks:

- Null transaction ID
- Null customer ID
- Null merchant ID
- Null transaction timestamp
- Null amount
- Amount less than or equal to zero
- Amount above 1,000,000
- Unsupported currency
- Unsupported channel
- Unsupported status

Why:

- Quarantining preserves bad source records and prevents corrupt facts from entering the warehouse.
- Explicit reason codes improve operations and debugging.

Trade-off:

- It records only the first matching reason. A row with several problems is not given a complete list of every defect.
- It has no explicit threshold or circuit breaker to stop the pipeline when bad-row volume becomes abnormally high.

### AWS branch data flow

1. Read raw transactions, customers, and merchants.
2. Cast amount and timestamp types.
3. Classify quality failures.
4. Window-partition valid rows by `transaction_id`.
5. Order duplicates by latest transaction timestamp.
6. Keep only row number 1.
7. Derive `transaction_date`.
8. Select merchant attributes.
9. Broadcast the merchant dimension.
10. Join facts to merchants.
11. Write processed facts and dimensions as Parquet.
12. Write invalid records to CSV quarantine.

### `row_number()` deduplication

The window function chooses one version of a repeated transaction. Ordering by timestamp descending keeps the newest valid version.

Why:

- Payment systems frequently resend the same transaction.
- One primary-key row in the warehouse prevents double counting.

Trade-off:

- If timestamps are equal or unreliable, another dedupe tie-breaker is required.
- No source ingestion timestamp is present, so freshness may be represented incorrectly.

### `broadcast(dim_merchant)`

Sends a small merchant DataFrame to Spark executors for a hash join instead of requiring a shuffle of both large sides.

Why:

- The merchant dimension has only 500 synthetic rows.
- Broadcast joins are generally faster for tiny dimensions.

Trade-off:

- Broadcasting a large dimension can cause executor memory pressure.
- Spark's threshold and actual broadcast mode should be observed under real data volumes.

### Local branch

The local implementation reads CSV files with Python's standard library instead of Spark.

It:

- Reads customers and merchants.
- Copies dimension CSV files.
- Uses a dictionary to keep the latest unique transaction ID.
- Checks null and amount conditions.
- Enriches facts with merchant attributes.
- Writes processed fact and dimension CSV files.
- Writes quarantine CSV files.

Why:

- It allows immediate Windows/VS Code testing without Hadoop native dependencies.

Trade-off:

- It is not horizontally scalable and does not exercise PySpark in local mode.
- AWS mode and local mode are therefore implemented by two different processing engines. This is useful for portability but can create behavior drift.

## `src/03_load_rds.py`

### Responsibility

This file loads the dimensional model into PostgreSQL and benchmarks join approaches.

### `build_spark()`

Creates the AWS/local Spark reader session and optionally adds a PostgreSQL JDBC jar.

Why:

- JDBC loading requires the PostgreSQL driver on the Spark classpath.

Trade-off:

- The jar is external state and must be deployed alongside EC2 or the Spark environment.

### `uri(path)`

Maps processed paths to S3 or local data.

### `jdbc_url()`

Builds a PostgreSQL JDBC URL from environment variables.

Why:

- Credentials and endpoint values change between environments without code changes.

Trade-off:

- The password comes from environment variables, which is acceptable for the demo but should be replaced with a secret manager for production.

### `jdbc_properties()`

Returns JDBC user, password, and PostgreSQL driver properties.

Why:

- Centralizes connection metadata used by every table write.

### `create_and_truncate_tables()`

Creates the dimensions and fact table when absent and truncates all fact and dimension tables before loading.

Why:

- A truncation-based demo is simple and makes reruns reproducible.

Trade-off:

- It destroys existing warehouse data.
- Dimensions and facts are not loaded transactionally as a whole.
- It has no incremental CDC or rollback for partial JDBC failures.
- Foreign-key-safe truncation order is important when constraints are active.

### `jdbc_write(df, table, batch_size)`

Writes a Spark DataFrame to PostgreSQL by JDBC with a configured batch size and read-committed isolation.

Why:

- JDBC allows distributed Spark data to reach PostgreSQL.
- Batch insertion reduces round trips.

Trade-off:

- PostgreSQL can become a throughput bottleneck.
- Too-large batches consume memory; too-small batches slow the load.
- It does not implement upsert or conflict handling.

### `benchmark_join(spark, fact, customers)`

Executes the fact/customer join twice:

1. Broadcast threshold disabled: forces a shuffle join.
2. Broadcast threshold enabled: uses a broadcast join for the customer dimension.

Why:

- Demonstrates that join strategy changes execution cost.
- Provides a measurable reason to keep the customer dimension small or broadcastable.

Trade-off:

- Timing a cold local Spark job is sensitive to JVM startup and cache state.
- Median times across repeated runs are more useful than one result.

### Local branch

The local branch:

- Reads processed dimension and fact CSV files.
- Creates an in-memory customer dictionary.
- Performs two lookup-based benchmark repetitions.
- Opens a PostgreSQL connection.
- Truncates and inserts all three tables.

Why:

- It lets developers validate loading without Spark JDBC or AWS resources.

Trade-off:

- The local benchmark is a Python dictionary lookup, not an actual Spark shuffle-versus-broadcast benchmark.
- The label can be interpreted as a demonstration only, not a distributed join benchmark.

### AWS branch

The AWS branch:

- Reads processed Parquet files from S3.
- Benchmarks Spark joins.
- Creates and truncates warehouse tables.
- Selects warehouse columns.
- Writes dimensions and facts through JDBC.

Why:

- This is the production-oriented path represented by the project architecture.

## `sql/warehouse_and_views.sql`

### `dim_customer`

Stores customer attributes and a unique customer ID.

Constraints:

- Primary key on `customer_id`
- Risk score between 0 and 100

### `dim_merchant`

Stores merchant name, category, country, and a unique merchant ID.

### `fact_transactions`

Stores transaction details and foreign-key relationships to the dimensions.

Primary key:

```text
(transaction_id, transaction_date)
```

Composite because the project chose to partition or distinguish records by date while retaining transaction IDs.

Trade-off:

- A pure globally unique `transaction_id` should normally be the primary key unless source records intentionally contain multiple versions for the same ID.

### Composite indexes

- `(customer_id, transaction_ts)` supports customer timelines.
- `(merchant_id, transaction_date)` supports merchant reporting and date filtering.

Why:

- Index order should match query filters and sort columns.

Trade-off:

- Indexes consume storage and can slow inserts. They should be retained only if the measured workload benefits from them.

### `vw_daily_gmv`

Groups posted transactions by date and currency and calculates:

- Transaction count
- Posted GMV
- Average transaction amount

Why:

- It creates a simple business-facing revenue view.

### `vw_customer_7d_spend`

Uses a common table expression to aggregate daily customer spend, then a window function to sum the previous six days and the current day.

Why:

- It supports loyalty, retention, and risk monitoring.

### `vw_high_spend_anomalies`

Calculates merchant mean and sample standard deviation, then computes a Z-score.

Why:

- It is a simple baseline for detecting transactions that differ sharply from normal merchant behavior.

Trade-off:

- Z-scores assume stable, approximately symmetric data and are a statistical heuristic, not a fraud verdict.

### Reconciliation query

Reports:

- Customer row count
- Merchant row count
- Fact row count
- Fact amount total
- Facts missing a customer
- Facts missing a merchant

Why:

- It catches incomplete dimension loading and broken referential quality.

Trade-off:

- Row and amount totals validate completeness only for the current database state. They do not prove correctness relative to the source unless a source-side reconciliation is added.

## 7. End-to-End What-and-Why Flow

```text
01_generate_raw.py
  What: creates source defects and records
  Why: provides repeatable data and realistic failure conditions

02_spark_etl.py
  What: validates, deduplicates, quarantines, and enriches
  Why: prevents bad records from contaminating the analytics warehouse

03_load_rds.py
  What: benchmarks joins and loads the dimensional model
  Why: demonstrates distributed join strategy and database integration

warehouse_and_views.sql
  What: creates tables, constraints, indexes, views, and reconciliation
  Why: provides stable analytical interfaces

run_pipeline.sh
  What: executes the pipeline in sequence
  Why: provides simple EC2 cron or manual orchestration
```

## 8. Advantages

### Easy to understand

A reviewer can follow the complete data path in a small number of files.

### Reproducible

Synthetic generation and environment settings permit repeatable local runs.

### Dual operating modes

Local mode enables no-AWS testing. AWS mode demonstrates S3, RDS, EC2, IAM, and JDBC integration.

### Quarantine separation

Invalid records are retained instead of silently lost.

### Star-schema design

Dimensions separate descriptive attributes from measurable transaction facts.

### Analytical SQL

Views demonstrate grouping, CTEs, window functions, and anomaly calculations.

### Lightweight orchestration

A Bash runner is sufficient for a demo, scheduled EC2 job, or learning environment.

## 9. Limitations and Risks

### Synthetic data

The project does not prove behavior with real production volume or production-grade upstream variation.

### Duplicate and quality logic

AWS and local implementations do not share a single rule engine. This can cause drift.

### No formal schema contract

CSV inference and ad-hoc types are less reliable than a catalog or explicit schema.

### Truncate-and-load semantics

The warehouse is replaced rather than incrementally loaded. Partial failure handling and transaction-level atomicity are limited.

### No SCD Type 2

Customer and merchant history are not preserved. Attribute changes overwrite or replace the current dimension state rather than retaining old versions.

### No orchestration framework

Bash can run the pipeline but does not provide retry state, lineage, alerting, dependency graphs, or backfills.

### No test suite

The repository does not currently contain dedicated unit or integration tests for quality rules, dedupe behavior, SQL views, or JDBC loading.

### Security

RDS password values are environment variables rather than AWS Secrets Manager. IAM is more appropriate for EC2 credentials, and production secrets need encryption and rotation.

### Performance

CSV local processing and unrestricted fact writes do not represent a high-volume production lakehouse. AWS Parquet and S3 should be benchmarked with real partitioning, file sizing, shuffle data, and workload sizes.

### Local versus AWS divergence

Local mode performs CSV/dictionary processing; AWS mode performs distributed Spark processing. The outputs should match, but they are not yet guaranteed by a shared implementation or test suite.

## 10. Critical Improvements for a Production Version

1. Add explicit schema contracts and typed readers.
2. Extract shared quality rules into a reusable module.
3. Add quality thresholds and circuit breakers.
4. Implement incremental ingestion and idempotent upserts.
5. Add data tests and reconciliation against source totals.
6. Use SCD Type 2 for slowly changing dimensions.
7. Add AWS Secrets Manager or Parameter Store for credentials.
8. Partition lakehouse data by transaction date and use appropriate file sizes.
9. Add monitoring, metrics, logs, alerts, lineage, and retries.
10. Use Airflow or AWS native orchestration for dependency and backfill management.
11. Publish data contracts and maintain an S3 inventory or catalog.
12. Add integration tests for local and AWS modes.

## 11. What This Project Demonstrates in an Interview

An interview candidate can explain:

- Raw, processed, quarantine, dimension, and fact architecture
- Why data quality belongs before analytical loading
- Why duplicate transaction IDs should not become multiple warehouse facts
- How window functions deduplicate and how SQL windows support analytics
- Why broadcast joins can reduce shuffle cost for small dimensions
- Why JDBC batch loading must be tuned
- How environment variables separate local and AWS execution
- Why row counts and amount totals are useful reconciliation signals
- The difference between a local demo and a production distributed system
- The limitations and operational risks of the current implementation
