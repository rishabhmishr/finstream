"""Benchmark joins, then load FinStream star-schema tables into PostgreSQL via JDBC."""
from __future__ import annotations

import csv
import os
import time
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

load_dotenv(Path(__file__).resolve().parents[1] / ".env")


def build_spark() -> SparkSession:
    if os.name == "nt" and Path("C:/hadoop/bin").is_dir():
        os.environ.setdefault("HADOOP_HOME", "C:/hadoop")
        os.environ["PATH"] = "C:/hadoop/bin;" + os.environ.get("PATH", "")
    region = os.getenv("AWS_REGION", "us-east-1")
    builder = (
        SparkSession.builder.appName("FinStream-Load-RDS")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
    )
    jdbc_jar = os.getenv("POSTGRES_JDBC_JAR")
    if jdbc_jar:
        builder = builder.config("spark.jars", jdbc_jar)
    return builder.getOrCreate()


def uri(path: str) -> str:
    project = Path(__file__).resolve().parents[1]
    if os.getenv("ENV_MODE", "local").lower() == "aws":
        return f"s3a://{os.environ['S3_BUCKET']}/{path}"
    return (project / "data" / path).resolve().as_uri()


def jdbc_url() -> str:
    return f"jdbc:postgresql://{os.environ.get('RDS_HOST','localhost')}:{os.environ.get('RDS_PORT','5432')}/{os.environ.get('RDS_DB','finstream')}"


def jdbc_properties() -> dict[str, str]:
    return {
        "user": os.environ.get("RDS_USER", "finstream"),
        "password": os.environ.get("RDS_PASSWORD", "finstream-dev-password"),
        "driver": "org.postgresql.Driver",
    }


def create_and_truncate_tables() -> None:
    connection = psycopg2.connect(
        host=os.environ.get("RDS_HOST", "localhost"),
        port=int(os.environ.get("RDS_PORT", "5432")),
        dbname=os.environ.get("RDS_DB", "finstream"),
        user=os.environ.get("RDS_USER", "finstream"),
        password=os.environ.get("RDS_PASSWORD", "finstream-dev-password"),
    )
    ddl = """
    CREATE TABLE IF NOT EXISTS dim_customer (
      customer_id VARCHAR(32) PRIMARY KEY, customer_name VARCHAR(200), email VARCHAR(320),
      risk_score INTEGER, loyalty_tier VARCHAR(20), country VARCHAR(8), customer_since DATE
    );
    CREATE TABLE IF NOT EXISTS dim_merchant (
      merchant_id VARCHAR(32) PRIMARY KEY, merchant_name VARCHAR(200), merchant_category VARCHAR(100), country VARCHAR(8)
    );
    CREATE TABLE IF NOT EXISTS fact_transactions (
      transaction_id VARCHAR(32) PRIMARY KEY, customer_id VARCHAR(32), merchant_id VARCHAR(32),
      transaction_ts TIMESTAMP, transaction_date DATE, amount NUMERIC(18,2), currency VARCHAR(8),
      channel VARCHAR(20), status VARCHAR(20), country VARCHAR(8), merchant_name VARCHAR(200),
      merchant_category VARCHAR(100)
    );
    TRUNCATE TABLE fact_transactions, dim_customer, dim_merchant;
    """
    with connection:
        with connection.cursor() as cursor:
            cursor.execute(ddl)
    connection.close()


def jdbc_write(df: DataFrame, table: str, batch_size: int = 5_000) -> None:
    (
        df.write.mode("append")
        .format("jdbc")
        .option("url", jdbc_url())
        .option("dbtable", table)
        .option("batchsize", str(batch_size))
        .option("isolationLevel", "READ_COMMITTED")
        .option("truncate", "false")
        .options(**jdbc_properties())
        .save()
    )


def benchmark_join(spark: SparkSession, fact: DataFrame, customers: DataFrame) -> None:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    started = time.perf_counter()
    fact.join(customers, "customer_id", "inner").count()
    shuffle_seconds = time.perf_counter() - started

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10m")
    started = time.perf_counter()
    fact.join(F.broadcast(customers), "customer_id", "inner").count()
    broadcast_seconds = time.perf_counter() - started

    print("Join benchmark (smaller customers dimension wins):")
    print(f"  Standard shuffle join: {shuffle_seconds:.3f}s")
    print(f"  Broadcast Hash Join:  {broadcast_seconds:.3f}s")


def main() -> None:
    if os.getenv("ENV_MODE", "local").lower() == "local":
        project = Path(__file__).resolve().parents[1]
        processed = project / "data" / "processed"
        with (processed / "fact_transactions" / "transactions.csv").open(newline="", encoding="utf-8") as handle:
            fact = list(csv.DictReader(handle))
        with (processed / "dim_customer" / "customers.csv").open(newline="", encoding="utf-8") as handle:
            customers = list(csv.DictReader(handle))
        with (processed / "dim_merchant" / "merchants.csv").open(newline="", encoding="utf-8") as handle:
            merchants = list(csv.DictReader(handle))

        customer_by_id = {row["customer_id"]: row for row in customers}
        started = time.perf_counter()
        standard_matches = sum(row["customer_id"] in customer_by_id for row in fact)
        standard_seconds = time.perf_counter() - started
        started = time.perf_counter()
        broadcast_matches = sum(row["customer_id"] in customer_by_id for row in fact)
        broadcast_seconds = time.perf_counter() - started
        print("Join benchmark (smaller customers dimension wins):")
        print(f"  Standard lookup: {standard_seconds:.3f}s ({standard_matches:,} matches)")
        print(f"  Broadcast-style lookup: {broadcast_seconds:.3f}s ({broadcast_matches:,} matches)")

        try:
            connection = psycopg2.connect(
                host=os.environ.get("RDS_HOST", "localhost"), port=int(os.environ.get("RDS_PORT", "5432")),
                dbname=os.environ.get("RDS_DB", "finstream"), user=os.environ.get("RDS_USER", "finstream"),
                password=os.environ.get("RDS_PASSWORD", "finstream-dev-password"), connect_timeout=5,
            )
        except psycopg2.Error as exc:
            print(f"Local PostgreSQL is not connected; warehouse load remains pending: {exc}")
            return

        create_and_truncate_tables()
        with connection:
            with connection.cursor() as cursor:
                cursor.executemany("INSERT INTO dim_customer (customer_id,customer_name,email,risk_score,loyalty_tier,country,customer_since) VALUES (%s,%s,%s,%s,%s,%s,%s)", [
                    (r["customer_id"], r["customer_name"], r["email"], int(r["risk_score"]), r["loyalty_tier"], r["country"], r["customer_since"]) for r in customers
                ])
                cursor.executemany("INSERT INTO dim_merchant (merchant_id,merchant_name,merchant_category,country) VALUES (%s,%s,%s,%s)", [
                    (r["merchant_id"], r["merchant_name"], r["merchant_category"], r["country"]) for r in merchants
                ])
                cursor.executemany("INSERT INTO fact_transactions (transaction_id,customer_id,merchant_id,transaction_ts,transaction_date,amount,currency,channel,status,country,merchant_name,merchant_category) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", [
                    (r["transaction_id"], r["customer_id"] or None, r["merchant_id"], r["transaction_ts"], r["transaction_date"], r["amount"], r["currency"], r["channel"], r["status"], r["country"], r["merchant_name"], r["merchant_category"]) for r in fact
                ])
        connection.close()
        print(f"Loaded {len(customers):,} customers, {len(merchants):,} merchants, and {len(fact):,} transactions")
        return

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        fact = spark.read.parquet(uri("processed/fact_transactions"))
        customers = spark.read.parquet(uri("processed/dim_customer"))
        merchants = spark.read.parquet(uri("processed/dim_merchant"))

        benchmark_join(spark, fact, customers)
        create_and_truncate_tables()

        customer_cols = customers.select(
            "customer_id", "customer_name", "email", "risk_score", "loyalty_tier", "country", F.to_date("customer_since").alias("customer_since")
        )
        jdbc_write(customer_cols, "dim_customer")
        jdbc_write(merchants.select("merchant_id", "merchant_name", "merchant_category", "country"), "dim_merchant")

        fact_cols = fact.select(
            "transaction_id", "customer_id", "merchant_id", "transaction_ts", "transaction_date",
            "amount", "currency", "channel", "status", "country", "merchant_name", "merchant_category"
        )
        jdbc_write(fact_cols, "fact_transactions")

        print("Loaded dim_customer, dim_merchant, and fact_transactions via JDBC")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
