
import socket
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


INPUT_PATH = "/opt/course/data/shrinked.csv"
OUTPUT_PATH = "/opt/course/output/payment_channel_summary"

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
    "is_laundering"
]


def main():

    spark = (
        SparkSession.builder
        .appName("BankingTransactionSummary")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    try:
        print("=" * 70)
        print("APPLICATION:", spark.sparkContext.appName)
        print("SPARK VERSION:", spark.version)
        print("MASTER:", spark.sparkContext.master)
        print("DRIVER HOST:", socket.gethostname())
        print("INPUT:", INPUT_PATH)
        print("OUTPUT:", OUTPUT_PATH)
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
        )

        print("\n--- SCHEMA ---")
        df.printSchema()

        print("\n--- FIRST FIVE TRANSACTIONS ---")
        df.select(
            "payment_currency",
            "receiving_currency",
            "amount_paid",
            "payment_format"
        ).show(5, truncate=False)

        total_rows = df.count()
        print("TOTAL TRANSACTIONS:", total_rows)
        df = df.repartition(4)

        print(
            "PARTITIONS AFTER REPARTITION:",
            df.rdd.getNumPartitions()
        )
        print("\n--- ROWS PER PARTITION ---")

        (
            df.withColumn(
                "_partition_id",
                F.spark_partition_id()
            )
            .groupBy("_partition_id")
            .count()
            .orderBy("_partition_id")
            .show(truncate=False)
        )


        df = df.withColumn(
            "is_cross_currency",
            F.when(
                F.col("payment_currency") !=
                F.col("receiving_currency"),
                F.lit(1)
            ).otherwise(F.lit(0))
        )


        payment_summary = (
            df.groupBy(
                "payment_currency",
                "payment_format"
            )
            .agg(
                F.count("*").alias("transaction_count"),

                F.round(
                    F.sum("amount_paid"), 2
                ).alias("total_amount_paid"),

                F.round(
                    F.avg("amount_paid"), 2
                ).alias("average_amount_paid"),

                F.max(
                    "amount_paid"
                ).alias("maximum_amount_paid"),

                F.sum(
                    "is_cross_currency"
                ).alias("cross_currency_count")
            )
            .orderBy(
                "payment_currency",
                "payment_format"
            )
        )

        print(
            "\n--- TRANSACTION SUMMARY BY CURRENCY "
            "AND PAYMENT FORMAT ---"
        )

        payment_summary.show(100, truncate=False)

        payment_summary.write.mode("overwrite").parquet(
            OUTPUT_PATH
        )

        CSV_OUTPUT_PATH = ("/opt/course/output/payment_channel_summary_csv")

        (
            payment_summary
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(CSV_OUTPUT_PATH)
        )

        print("\nSUCCESS: Banking transaction summary completed.")
        print("OUTPUT:", OUTPUT_PATH)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
