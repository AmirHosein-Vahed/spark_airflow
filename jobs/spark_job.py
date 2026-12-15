import argparse
import json
import os
import socket
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


INPUT_PATH = "/opt/course/data/shrinked.csv"
OUTPUT_ROOT = Path("/opt/course/output")
PARQUET_OUTPUT_PATH = OUTPUT_ROOT / "payment_window_summary"
CSV_OUTPUT_PATH = OUTPUT_ROOT / "payment_window_summary_csv"
WINDOW_MINUTES = 5

NORMALIZED_COLUMNS = [
    "timestamp",
    "from_bank",
    "from_account",
    "to_bank",
    "to_account",
    "amount_received",
    "receiving_currency",
    "amount_paid",
    "payment_currency",
    "payment_format",
    "is_laundering",
]

OUTPUT_COLUMNS = [
    "window_start",
    "window_end",
    "payment_currency",
    "payment_format",
    "transaction_count",
    "total_amount_paid",
    "transaction_share",
    "amount_share",
]


def parse_args():
    parser = argparse.ArgumentParser(
        description="Aggregate banking payments into 5-minute event-time windows."
    )
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()
    if not 1 <= args.partitions <= 64:
        parser.error("--partitions must be between 1 and 64")
    if not args.run_id:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        args.run_id = f"manual-{stamp}-{uuid.uuid4().hex[:8]}"
    return args


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName(f"BankingPaymentFlowMonitoring-{args.partitions}p")
        .config("spark.sql.shuffle.partitions", str(args.partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    try:
        print("=" * 70)
        print("APPLICATION:", spark.sparkContext.appName)
        print("SPARK VERSION:", spark.version)
        print("MASTER:", spark.sparkContext.master)
        print("DRIVER HOST:", socket.gethostname())
        print("RUN ID:", args.run_id)
        print("PARTITIONS:", args.partitions)
        print("INPUT:", INPUT_PATH)
        print("OUTPUT:", PARQUET_OUTPUT_PATH)
        print("=" * 70)

        raw = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("mode", "PERMISSIVE")
            .csv(INPUT_PATH)
        )

        if len(raw.columns) != len(NORMALIZED_COLUMNS):
            raise ValueError(
                f"Expected {len(NORMALIZED_COLUMNS)} columns, "
                f"but found {len(raw.columns)}: {raw.columns}"
            )

        df = raw.toDF(*NORMALIZED_COLUMNS)

        df = (
            df
            .withColumn(
                "amount_received",
                F.regexp_replace(
                    F.trim(F.col("amount_received")), ",", ""
                ).cast("double")
            )
            .withColumn(
                "amount_paid",
                F.regexp_replace(
                    F.trim(F.col("amount_paid")), ",", ""
                ).cast("double")
            )
            .withColumn(
                "event_time",
                F.to_timestamp(
                    F.trim(F.col("timestamp")), "yyyy/MM/dd HH:mm"
                )
            )
        )

        invalid_timestamps = df.filter(F.col("event_time").isNull()).count()
        if invalid_timestamps:
            raise ValueError(
                f"Found {invalid_timestamps} rows with invalid timestamps"
            )

        total_rows = df.count()
        print("TOTAL TRANSACTIONS:", total_rows)

        df = df.repartition(args.partitions)
        print("PARTITIONS AFTER REPARTITION:", df.rdd.getNumPartitions())

        print("\n--- SCHEMA ---")
        df.printSchema()

        print("\n--- FIRST FIVE TRANSACTIONS ---")
        df.select(
            "event_time",
            "payment_currency",
            "receiving_currency",
            "amount_paid",
            "payment_format",
        ).show(5, truncate=False)

        windowed = df.withColumn(
            "window",
            F.window("event_time", f"{WINDOW_MINUTES} minutes"),
        )

        grouped = (
            windowed
            .groupBy("window", "payment_currency", "payment_format")
            .agg(
                F.count("*").alias("transaction_count"),
                F.sum("amount_paid").alias("_total_amount_paid"),
            )
            .select(
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "payment_currency",
                "payment_format",
                "transaction_count",
                "_total_amount_paid",
            )
        )

        window_totals = Window.partitionBy("window_start", "window_end")
        summary = (
            grouped
            .withColumn(
                "_window_transaction_count",
                F.sum("transaction_count").over(window_totals),
            )
            .withColumn(
                "_window_total_amount_paid",
                F.sum("_total_amount_paid").over(window_totals),
            )
            .withColumn(
                "total_amount_paid",
                F.round(F.col("_total_amount_paid"), 2),
            )
            .withColumn(
                "transaction_share",
                F.when(
                    F.col("_window_transaction_count") > 0,
                    F.round(
                        F.col("transaction_count")
                        / F.col("_window_transaction_count"),
                        6,
                    ),
                ).otherwise(F.lit(0.0)),
            )
            .withColumn(
                "amount_share",
                F.when(
                    F.col("_window_total_amount_paid") > 0,
                    F.round(
                        F.col("_total_amount_paid")
                        / F.col("_window_total_amount_paid"),
                        6,
                    ),
                ).otherwise(F.lit(0.0)),
            )
            .select(*OUTPUT_COLUMNS)
            .orderBy("window_start", "payment_currency", "payment_format")
        )

        summary.printSchema()
        print("\n--- 5-MINUTE PAYMENT FLOW SUMMARY ---")
        summary.show(100, truncate=False)

        row_count = summary.count()
        window_count = summary.select("window_start").distinct().count()
        if row_count == 0 or window_count == 0:
            raise ValueError("Window aggregation produced no rows")

        summary.write.mode("overwrite").parquet(str(PARQUET_OUTPUT_PATH))

        (
            summary
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(str(CSV_OUTPUT_PATH))
        )

        manifest = {
            "run_id": args.run_id,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "window_minutes": WINDOW_MINUTES,
            "partitions": args.partitions,
            "row_count": row_count,
            "window_count": window_count,
            "columns": OUTPUT_COLUMNS,
            "source": INPUT_PATH,
            "outputs": {
                "parquet": str(PARQUET_OUTPUT_PATH),
                "csv": str(CSV_OUTPUT_PATH),
            },
        }
        manifest_path = PARQUET_OUTPUT_PATH / "_manifest.json"
        temp_manifest_path = PARQUET_OUTPUT_PATH / ".manifest.json.tmp"
        temp_manifest_path.write_text(
            json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
        )
        os.replace(temp_manifest_path, manifest_path)

        print("\nSUCCESS: Banking payment flow window summary completed.")
        print("WINDOWS:", window_count)
        print("ROWS:", row_count)
        print("PARQUET OUTPUT:", PARQUET_OUTPUT_PATH)
        print("CSV OUTPUT:", CSV_OUTPUT_PATH)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
