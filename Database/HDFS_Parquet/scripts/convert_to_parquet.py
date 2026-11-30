#!/usr/bin/env python3
"""Convert the 13 cleaned GTFS CSV tables in HDFS into separate Parquet tables."""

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
        .appName("TransJakarta-GTFS-CSV-to-Parquet")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        for table in TABLES:
            source = f"{CSV_DIR}/{table}.csv"
            destination = f"{PARQUET_DIR}/{table}"

            print(f"\nProcessing table: {table}")
            df = (
                spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(source)
            )

            rows = df.count()
            columns = len(df.columns)
            print(f"Rows: {rows:,} | Columns: {columns}")

            # overwrite is scoped to this table's Parquet directory only.
            df.write.mode("overwrite").parquet(destination)
            print(f"Written to: {destination}")

        print("\nAll GTFS tables have been converted to Parquet.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
