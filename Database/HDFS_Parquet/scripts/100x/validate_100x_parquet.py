
#!/usr/bin/env python3

from pyspark.sql import SparkSession

HDFS_BASE = "hdfs://localhost:9000/user/suryahanjaya/transjakarta/100x"

CSV_DIR = f"{HDFS_BASE}/csv"
PARQUET_DIR = f"{HDFS_BASE}/parquet"

TABLES = [
    "agency", "calendar", "fare_attributes",
    "fare_rules", "frequencies", "routes",
    "shapes", "stop_times", "stops",
    "ticketing_deep_links", "ticketing_identifiers",
    "transfers", "trips"
]


def main():
    spark = (
        SparkSession.builder
        .appName("Validate-Parquet-100x")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    total_csv = 0
    total_parquet = 0
    all_passed = True

    try:
        print("=" * 60)
        print("PARQUET VALIDATION - DATASET 100X")
        print("=" * 60)

        for table in TABLES:
            csv_path = f"{CSV_DIR}/{table}.csv"
            parquet_path = f"{PARQUET_DIR}/{table}"

            csv_count = (
                spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(csv_path)
                .count()
            )

            parquet_count = (
                spark.read
                .parquet(parquet_path)
                .count()
            )

            total_csv += csv_count
            total_parquet += parquet_count

            status = "PASS" if csv_count == parquet_count else "FAIL"

            if status == "FAIL":
                all_passed = False

            print(
                f"{table:25} | "
                f"CSV: {csv_count:>12,} | "
                f"Parquet: {parquet_count:>12,} | "
                f"{status}"
            )

        print("\n" + "=" * 60)
        print(f"Total CSV     : {total_csv:,}")
        print(f"Total Parquet : {total_parquet:,}")
        print(f"Overall       : {'PASS' if all_passed else 'FAIL'}")
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
