
#!/usr/bin/env python3

from pyspark.sql import SparkSession
import time

HDFS_BASE = "hdfs://localhost:9000/user/suryahanjaya/transjakarta/100x"

INPUT_DIR = f"{HDFS_BASE}/csv"
OUTPUT_DIR = f"{HDFS_BASE}/parquet"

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
    "trips"
]


def main():
    spark = (
        SparkSession.builder
        .appName("Convert-TransJakarta-100x-to-Parquet")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    total_rows = 0
    start_time = time.perf_counter()

    try:
        print("=" * 60)
        print("CSV TO PARQUET CONVERSION - DATASET 100X")
        print("=" * 60)

        for table in TABLES:
            print(f"\nProcessing: {table}")

            csv_path = f"{INPUT_DIR}/{table}.csv"
            parquet_path = f"{OUTPUT_DIR}/{table}"

            df = (
                spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(csv_path)
            )

            row_count = df.count()
            total_rows += row_count

            df.write.mode("overwrite").parquet(parquet_path)

            print(f"Rows converted: {row_count:,}")
            print(f"Output: {parquet_path}")

        elapsed = time.perf_counter() - start_time

        print("\n" + "=" * 60)
        print("CONVERSION COMPLETED")
        print("=" * 60)
        print(f"Tables converted : {len(TABLES)}")
        print(f"Total rows       : {total_rows:,}")
        print(f"Conversion time  : {elapsed:.3f} seconds")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
