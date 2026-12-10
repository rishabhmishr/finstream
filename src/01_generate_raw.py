"""Generate synthetic FinStream raw data for local filesystem or S3."""
from __future__ import annotations

import argparse
import os
from pathlib import Path

from dotenv import load_dotenv
from faker import Faker
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

load_dotenv(Path(__file__).resolve().parents[1] / ".env")


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("FinStream-Generate-Raw")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def root_uri() -> str:
    project = Path(__file__).resolve().parents[1]
    mode = os.getenv("ENV_MODE", "local").lower()
    if mode == "aws":
        bucket = os.environ["S3_BUCKET"]
        return f"s3a://{bucket}"
    return (project / "data").resolve().as_uri()


def generate_customers(spark: SparkSession, count: int = 10_000) -> DataFrame:
    fake = Faker("en_US")
    rows = [
        (f"CUST-{i:06d}", fake.name(), fake.email(), i % 101,
         ("BRONZE", "SILVER", "GOLD", "PLATINUM")[i % 4],
         ("US", "GB", "CA", "DE", "FR")[i % 5],
         f"2025-{(i % 12) + 1:02d}-01")
        for i in range(count)
    ]
    return spark.createDataFrame(rows, ["customer_id", "customer_name", "email", "risk_score", "loyalty_tier", "country", "customer_since"])


def generate_merchants(spark: SparkSession, count: int = 500) -> DataFrame:
    fake = Faker("en_US")
    rows = [(f"MERCH-{i:04d}", fake.company(), ("Retail", "Travel", "Digital", "Dining", "Utilities")[i % 5], ("US", "GB", "CA", "DE", "FR")[i % 5]) for i in range(count)]
    return spark.createDataFrame(rows, ["merchant_id", "merchant_name", "merchant_category", "country"])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=1_000_000)
    args = parser.parse_args()

    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        root = root_uri()
        customers = generate_customers(spark)
        merchants = generate_merchants(spark)

        tx = spark.range(args.rows).select(
            F.concat(F.lit("TXN-"), F.lpad(F.col("id").cast("string"), 10, "0")).alias("transaction_id"),
            F.concat(F.lit("CUST-"), F.lpad(F.pmod(F.col("id") + 7, F.lit(10_000)).cast("string"), 6, "0")).alias("customer_id"),
            F.concat(F.lit("MERCH-"), F.lpad(F.when(F.col("id") % 100 < 25, F.pmod(F.col("id"), F.lit(15))).otherwise(F.pmod(F.col("id") * 37, F.lit(500))).cast("string"), 4, "0")).alias("merchant_id"),
            F.to_timestamp(F.lit("2025-01-01 00:00:00") + F.expr("INTERVAL 1 SECOND") * F.pmod(F.col("id"), F.lit(31_536_000))).alias("transaction_ts"),
            F.round(F.lit(5.0) + F.pmod(F.col("id") * 137, F.lit(99500)).cast("double") / 10.0, 2).cast("decimal(18,2)").alias("amount"),
            F.element_at(F.array(*[F.lit(v) for v in ("USD", "EUR", "GBP", "CAD")]), F.pmod(F.col("id"), F.lit(4)).cast("int") + 1).alias("currency"),
            F.element_at(F.array(*[F.lit(v) for v in ("CARD", "ACH", "WIRE", "MOBILE")]), F.pmod(F.col("id"), F.lit(4)).cast("int") + 1).alias("channel"),
            F.when(F.pmod(F.col("id"), F.lit(50)) == 0, "FAILED").when(F.pmod(F.col("id"), F.lit(17)) == 0, "PENDING").otherwise("POSTED").alias("status"),
            F.element_at(F.array(*[F.lit(v) for v in ("US", "GB", "CA", "DE", "FR")]), F.pmod(F.col("id"), F.lit(5)).cast("int") + 1).alias("country"),
        )
        tx = tx.withColumn("amount", F.when(F.pmod(F.col("transaction_id").substr(5, 20).cast("long"), F.lit(50_000)) == 0, F.lit(-10.00).cast("decimal(18,2)")).otherwise(F.col("amount")))
        tx = tx.withColumn("customer_id", F.when(F.pmod(F.col("transaction_id").substr(5, 20).cast("long"), F.lit(50)) == 0, F.lit(None).cast("string")).otherwise(F.col("customer_id")))
        tx = tx.withColumn("transaction_date", F.to_date("transaction_ts"))
        duplicate_count = max(1, args.rows // 500)
        duplicates = tx.limit(duplicate_count)
        tx = tx.unionByName(duplicates)

        tx.write.mode("overwrite").partitionBy("transaction_date").option("header", "true").csv(f"{root}/raw/transactions")
        customers.write.mode("overwrite").option("header", "true").csv(f"{root}/raw/customers")
        merchants.write.mode("overwrite").option("header", "true").csv(f"{root}/raw/merchants")
        print(f"Generated {tx.count():,} raw transaction rows (including duplicates)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
