
#!/usr/bin/env python3

import csv
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession

# =====================================
# CONFIGURATION
# =====================================

HDFS_BASE = "hdfs://localhost:9000/user/suryahanjaya/transjakarta/100x"

CSV_PATH = f"{HDFS_BASE}/csv/shapes.csv"
PARQUET_PATH = f"{HDFS_BASE}/parquet/shapes"

REPEATS = 6
OUTPUT_DIR = Path("results/100x")


# =====================================
# SPARK SESSION
# =====================================

def make_spark(app_name):
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )


# =====================================
# SAVE RESULTS
# =====================================

def write_results(filename, csv_times, parquet_times):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    path = OUTPUT_DIR / filename

    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["run", "csv_seconds", "parquet_seconds"])

        for index, (csv_time, parquet_time) in enumerate(
            zip(csv_times, parquet_times), 1
        ):
            writer.writerow([
                index,
                f"{csv_time:.9f}",
                f"{parquet_time:.9f}"
            ])

    print(f"Detailed results saved to: {path}")


# =====================================
# REPORT
# =====================================

def report(csv_times, parquet_times):
    csv_avg = statistics.mean(csv_times)
    parquet_avg = statistics.mean(parquet_times)

    speedup = csv_avg / parquet_avg if parquet_avg else float("inf")

    reduction = (
        (csv_avg - parquet_avg) / csv_avg * 100
        if csv_avg else 0.0
    )

    print(f"\nCSV average:     {csv_avg:.6f} seconds")
    print(f"Parquet average: {parquet_avg:.6f} seconds")
    print(f"Speedup:         {speedup:.3f}x")
    print(f"Time reduction:  {reduction:.2f}%")

    if len(csv_times) > 1:
        print(f"CSV std dev:     {statistics.stdev(csv_times):.6f} seconds")
        print(f"Parquet std dev: {statistics.stdev(parquet_times):.6f} seconds")


# =====================================
# COUNT OPERATION
# =====================================

def count_rows(df):
    return df.count()


# =====================================
# MAIN BENCHMARK
# =====================================

def main():

    spark = make_spark("Benchmark-Count-100x-CSV-vs-Parquet")
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("=" * 60)
        print("COUNT BENCHMARK - DATASET 100X")
        print("=" * 60)

        csv_df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(CSV_PATH)
        )

        parquet_df = spark.read.parquet(PARQUET_PATH)

        print("\nWarm-up execution...")

        csv_rows = count_rows(csv_df)
        parquet_rows = count_rows(parquet_df)

        if csv_rows != parquet_rows:
            raise RuntimeError(
                f"Count mismatch: CSV={csv_rows}, Parquet={parquet_rows}"
            )

        csv_times = []
        parquet_times = []

        for run in range(1, REPEATS + 1):

            if run % 2 == 1:
                start = time.perf_counter()
                csv_rows = count_rows(csv_df)
                csv_time = time.perf_counter() - start

                start = time.perf_counter()
                parquet_rows = count_rows(parquet_df)
                parquet_time = time.perf_counter() - start

            else:
                start = time.perf_counter()
                parquet_rows = count_rows(parquet_df)
                parquet_time = time.perf_counter() - start

                start = time.perf_counter()
                csv_rows = count_rows(csv_df)
                csv_time = time.perf_counter() - start

            if csv_rows != parquet_rows:
                raise RuntimeError(
                    f"Count mismatch on run {run}: "
                    f"CSV={csv_rows}, Parquet={parquet_rows}"
                )

            csv_times.append(csv_time)
            parquet_times.append(parquet_time)

            print(
                f"Run {run} | "
                f"CSV: {csv_time:.6f} s | "
                f"Parquet: {parquet_time:.6f} s | "
                f"Rows: {csv_rows:,}"
            )

        report(csv_times, parquet_times)

        write_results(
            "benchmark_count_100x.csv",
            csv_times,
            parquet_times
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
