#!/usr/bin/env python3
"""Compare row counts and schemas between HDFS CSV and Parquet tables."""

from pyspark.sql import SparkSession

TABLES = [
    "agency",
    "calendar",
    "fare_attributes",
    "fare_rules",
    "frequencies",
    "routes",
    "shapes",
    "stop_times",
    "stops",
    "ticketing_deep_links",
    "ticketing_identifiers",
    "transfers",
    "trips",
]

HDFS_BASE = "hdfs://localhost:9000/user/suryahanjaya/transjakarta"
CSV_DIR = f"{HDFS_BASE}/gtfs_clean/csv"
PARQUET_DIR = f"{HDFS_BASE}/gtfs_clean/parquet"


def main():
    spark = (
        SparkSession.builder
        .appName("TransJakarta-GTFS-Parquet-Validation")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    total_csv = 0
    total_parquet = 0
    all_passed = True

    try:
        print(f"{'TABLE':28} {'CSV ROWS':>14} {'PARQUET ROWS':>14} {'STATUS':>10}")
        print("-" * 72)

        for table in TABLES:
            csv_df = (
                spark.read.option("header", "true")
                .option("inferSchema", "true")
                .csv(f"{CSV_DIR}/{table}.csv")
            )
            parquet_df = spark.read.parquet(f"{PARQUET_DIR}/{table}")

            csv_count = csv_df.count()
            parquet_count = parquet_df.count()
            same_columns = set(csv_df.columns) == set(parquet_df.columns)
            passed = csv_count == parquet_count and same_columns

            total_csv += csv_count
            total_parquet += parquet_count
            all_passed = all_passed and passed

            status = "PASS" if passed else "CHECK"
            print(f"{table:28} {csv_count:14,} {parquet_count:14,} {status:>10}")

        print("-" * 72)
        print(f"{'TOTAL':28} {total_csv:14,} {total_parquet:14,}")
        print("OVERALL:", "PASS" if all_passed else "CHECK FAILED")

        if not all_passed:
            raise SystemExit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
