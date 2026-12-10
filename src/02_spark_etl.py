"""Clean and enrich raw FinStream data into partitioned Silver-style processed Parquet."""
from __future__ import annotations

import csv
import os
import shutil
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType
from pyspark.sql.window import Window

load_dotenv(Path(__file__).resolve().parents[1] / ".env")


def build_spark() -> SparkSession:
    if os.name == "nt" and Path("C:/hadoop/bin").is_dir():
        os.environ.setdefault("HADOOP_HOME", "C:/hadoop")
        os.environ["PATH"] = "C:/hadoop/bin;" + os.environ.get("PATH", "")
    return (
        SparkSession.builder.appName("FinStream-Spark-ETL")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def uri(path: str) -> str:
    project = Path(__file__).resolve().parents[1]
    mode = os.getenv("ENV_MODE", "local").lower()
    if mode == "aws":
        return f"s3a://{os.environ['S3_BUCKET']}/{path}"
    return (project / "data" / path).resolve().as_uri()


def read_csv(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.option("header", "true").option("inferSchema", "true").csv(path)


def classify_quality(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    reason = (
        F.when(F.col("transaction_id").isNull(), F.lit("null:transaction_id"))
        .when(F.col("customer_id").isNull(), F.lit("null:customer_id"))
        .when(F.col("merchant_id").isNull(), F.lit("null:merchant_id"))
        .when(F.col("transaction_ts").isNull(), F.lit("null:transaction_ts"))
        .when(F.col("amount").isNull(), F.lit("null:amount"))
        .when(F.col("amount") <= 0, F.lit("invalid:negative_or_zero_amount"))
        .when(F.col("amount") > 1_000_000, F.lit("invalid:amount_out_of_range"))
        .when(~F.col("currency").isin("USD", "EUR", "GBP", "CAD"), F.lit("invalid:currency"))
        .when(~F.col("channel").isin("CARD", "ACH", "WIRE", "MOBILE"), F.lit("invalid:channel"))
        .when(~F.col("status").isin("POSTED", "PENDING", "FAILED", "REVERSED"), F.lit("invalid:status"))
        .otherwise(F.lit(None).cast("string"))
    )
    classified = df.withColumn("error_reason", reason)
    invalid = classified.filter(F.col("error_reason").isNotNull())
    valid = classified.filter(F.col("error_reason").isNull()).drop("error_reason")
    return valid, invalid


def main() -> None:
    if os.getenv("ENV_MODE", "local").lower() == "local":
        project = Path(__file__).resolve().parents[1]
        raw = project / "data" / "raw"
        processed = project / "data" / "processed"
        quarantine = project / "data" / "quarantine"
        for directory in (processed, quarantine):
            directory.mkdir(parents=True, exist_ok=True)
            for root, dirs, files in os.walk(directory, topdown=False):
                root_path = Path(root)
                for name in files:
                    (root_path / name).unlink(missing_ok=True)
                for name in dirs:
                    try:
                        (root_path / name).rmdir()
                    except OSError:
                        pass

        with (raw / "customers" / "customers.csv").open(newline="", encoding="utf-8") as handle:
            customers = list(csv.DictReader(handle))
        with (raw / "merchants" / "merchants.csv").open(newline="", encoding="utf-8") as handle:
            merchants = list(csv.DictReader(handle))
        merchant_by_id = {row["merchant_id"]: row for row in merchants}

        (processed / "dim_customer").mkdir(parents=True, exist_ok=True)
        (processed / "dim_merchant").mkdir(parents=True, exist_ok=True)
        (quarantine / "transactions").mkdir(parents=True, exist_ok=True)
        shutil.copy2(raw / "customers" / "customers.csv", processed / "dim_customer" / "customers.csv")
        shutil.copy2(raw / "merchants" / "merchants.csv", processed / "dim_merchant" / "merchants.csv")

        local_deduped: dict[str, dict[str, str]] = {}
        local_invalid: list[dict[str, str]] = []
        with (raw / "transactions" / "transactions.csv").open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                reason = None
                if not row["transaction_id"]:
                    reason = "null:transaction_id"
                elif not row["customer_id"]:
                    reason = "null:customer_id"
                elif not row["merchant_id"]:
                    reason = "null:merchant_id"
                else:
                    try:
                        amount = float(row["amount"])
                        if amount <= 0:
                            reason = "invalid:negative_or_zero_amount"
                        elif amount > 1_000_000:
                            reason = "invalid:amount_out_of_range"
                    except ValueError:
                        reason = "invalid:amount"
                if reason:
                    invalid_row = dict(row)
                    invalid_row["error_reason"] = reason
                    local_invalid.append(invalid_row)
                    continue
                local_deduped[row["transaction_id"]] = row

        fact_fields = ["transaction_id", "customer_id", "merchant_id", "transaction_ts", "transaction_date", "amount", "currency", "channel", "status", "country", "merchant_name", "merchant_category"]
        (processed / "fact_transactions").mkdir(parents=True, exist_ok=True)
        with (processed / "fact_transactions" / "transactions.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=fact_fields)
            writer.writeheader()
            for row in local_deduped.values():
                merchant = merchant_by_id.get(row["merchant_id"], {})
                enriched = {
                    "transaction_id": row["transaction_id"], "customer_id": row["customer_id"], "merchant_id": row["merchant_id"],
                    "transaction_ts": row["transaction_ts"], "transaction_date": row["transaction_date"], "amount": row["amount"],
                    "currency": row["currency"], "channel": row["channel"], "status": row["status"], "country": row["country"],
                    "merchant_name": merchant.get("merchant_name", ""), "merchant_category": merchant.get("merchant_category", ""),
                }
                writer.writerow(enriched)

        if local_invalid:
            invalid_fields = list(local_invalid[0].keys())
            with (quarantine / "transactions" / "transactions.csv").open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=invalid_fields)
                writer.writeheader()
                writer.writerows(local_invalid)

        print(f"Valid deduplicated transactions: {len(local_deduped):,}")
        print(f"Quarantined rows: {len(local_invalid):,}")
        return

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw_transactions = read_csv(spark, uri("raw/transactions"))
        raw_customers = read_csv(spark, uri("raw/customers"))
        raw_merchants = read_csv(spark, uri("raw/merchants"))

        raw_transactions = raw_transactions.withColumn("amount", F.col("amount").cast("decimal(18,2)")).withColumn("transaction_ts", F.col("transaction_ts").cast("timestamp"))
        valid, invalid = classify_quality(raw_transactions)

        dedupe_window = Window.partitionBy("transaction_id").orderBy(F.col("transaction_ts").desc_nulls_last())
        deduped = (
            valid.withColumn("duplicate_rank", F.row_number().over(dedupe_window))
            .filter(F.col("duplicate_rank") == 1)
            .drop("duplicate_rank")
        )
        deduped = deduped.withColumn("transaction_date", F.to_date("transaction_ts"))

        dim_merchant = raw_merchants.select("merchant_id", "merchant_name", "merchant_category", "country")
        broadcast_merchant = F.broadcast(dim_merchant)
        fact = deduped.join(broadcast_merchant, "merchant_id", "left")

        fact.write.mode("overwrite").partitionBy("transaction_date").option("compression", "snappy").parquet(uri("processed/fact_transactions"))
        raw_customers.write.mode("overwrite").option("compression", "snappy").parquet(uri("processed/dim_customer"))
        dim_merchant.write.mode("overwrite").option("compression", "snappy").parquet(uri("processed/dim_merchant"))
        invalid.write.mode("overwrite").option("header", "true").partitionBy("error_reason").csv(uri("quarantine/transactions"))

        print(f"Valid deduplicated transactions: {deduped.count():,}")
        print(f"Quarantined rows: {invalid.count():,}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
