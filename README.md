# FinStream

Lightweight AWS/PySpark financial lakehouse project for generating, cleaning, enriching, loading, and analyzing synthetic financial transactions.

```text
                         FinStream Pipeline

  Faker + Spark Range                 PySpark ETL                    PostgreSQL
+----------------------+       +----------------------+       +----------------------+
| 01_generate_raw.py   |------>| 02_spark_etl.py      |------>| 03_load_rds.py       |
| raw/customers        |       | schema & null rules  |       | JDBC star load       |
| raw/merchants        |       | row_number dedupe    |       | dim_customer         |
| raw/transactions     |       | broadcast merchant   |       | dim_merchant         |
+----------+-----------+       | quarantine invalid   |       | fact_transactions    |
           |                   +----------+-----------+       +----------+-----------+
           v                              v                              v
      local/data/raw/  or S3 raw/*   processed/* & quarantine/*   analytical views
```

## Stack

- Python 3.11
- PySpark 3.5
- PostgreSQL 15/16
- AWS S3, RDS, EC2, IAM, VPC security groups, boto3/JDBC
- A single Bash orchestration script

## Repository

- `src/01_generate_raw.py`: 1M+ transactions, 10K customers, 500 merchants, null/negative/duplicate defects.
- `src/02_spark_etl.py`: explicit quality rules, row-number dedupe, quarantine, and broadcast merchant enrichment.
- `src/03_load_rds.py`: broadcast-vs-shuffle join timing and JDBC warehouse load.
- `sql/warehouse_and_views.sql`: DDL, indexes, reconciliation, and three analytical views.

## Local Setup

Requires Java 11, Python 3.11, and PostgreSQL 15/16.

```powershell
cd finstream
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
```

Create a local database and user:

```sql
CREATE USER finstream WITH PASSWORD 'finstream-dev-password';
CREATE DATABASE finstream OWNER finstream;
```

Set `ENV_MODE=local` in `.env`, then run:

```bash
bash run_pipeline.sh
```

On Windows PowerShell, execute equivalent steps:

```powershell
python src/01_generate_raw.py
python src/02_spark_etl.py
python src/03_load_rds.py
psql -h localhost -U finstream -d finstream -f sql/warehouse_and_views.sql
```

Data is written under `data/raw`, `data/processed`, and `data/quarantine`.

## AWS Setup

Follow `infra/aws_setup_steps.md`. Set `ENV_MODE=aws` and configure `.env` with the bucket and RDS endpoint. The EC2 role supplies credentials through Instance Metadata; no access keys are required.

Download PostgreSQL JDBC:

```bash
sudo mkdir -p /opt/jdbc
sudo curl -L -o /opt/jdbc/postgresql.jar https://jdbc.postgresql.org/download/postgresql-42.7.4.jar
export POSTGRES_JDBC_JAR=/opt/jdbc/postgresql.jar
./run_pipeline.sh
```

PySpark packages may also be launched with `--jars`; `POSTGRES_JDBC_JAR` is read by `03_load_rds.py`.

## AWS Cron

```bash
chmod +x run_pipeline.sh
(crontab -l 2>/dev/null; echo '0 2 * * * cd /home/ubuntu/finstream && /bin/bash ./run_pipeline.sh >> /var/log/finstream.log 2>&1') | crontab -
```

## Benchmarks

The join timing is printed by `src/03_load_rds.py` using the same fact and customer DataFrames. A broadcast is fastest for the 10K-row customer dimension. Replace the customer count or fact size and rerun to produce environment-specific metrics.

Example for 1M transactions on a local 8-core machine:

| Join | Relative result |
|---|---|
| Standard shuffle join | Slower; executes shuffle over fact/customer keys |
| Broadcast Hash Join | Faster; customer dimension is sent to executors |

Always capture median of three runs for a final resume or interview figure.

## Analytical SQL

Use `vw_daily_gmv`, `vw_customer_7d_spend`, and `vw_high_spend_anomalies` after the pipeline loads. Re-run the reconciliation `SELECT` at the bottom of `sql/warehouse_and_views.sql` after each load.
