#!/usr/bin/env python3
"""
Unified HDFS + Spark query benchmark.
Compares CSV and Parquet for Clean, 10x, and 100x datasets.
Operations: COUNT, FILTER, GROUP_BY.
"""

import csv
import json
import statistics
import time
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# ============================================================
# 1. CONFIGURATION
# ============================================================

HDFS_ROOT = (
    "hdfs://localhost:9000/user/suryahanjaya/transjakarta"
)

DATASETS = {
    "Clean": "gtfs_clean",
    "10x": "10x",
    "100x": "100x",
}

TABLE_NAME = "shapes"
CSV_RELATIVE_PATH = f"csv/{TABLE_NAME}.csv"
PARQUET_RELATIVE_PATH = f"parquet/{TABLE_NAME}"

WARMUP = 1
REPETITIONS = 6

# Expected location:
# BIG DATA/Database/HDFS_Parquet/scripts/benchmark_hdfs.py
SCRIPT_PATH = Path(__file__).resolve()
PROJECT_ROOT = SCRIPT_PATH.parents[3]
OUTPUT_DIR = PROJECT_ROOT / "Benchmark" / "HDFS"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# ============================================================
# 2. SPARK SESSION
# ============================================================

def make_spark():
    return (
        SparkSession.builder
        .appName("HDFS-Benchmark-All-Scales-CSV-vs-Parquet")
        .master("local[*]")
        .getOrCreate()
    )


# ============================================================
# 3. QUERY OPERATIONS
# ============================================================

def execute_count(dataframe):
    return dataframe.count()


def execute_filter(dataframe):
    return dataframe.filter(
        col("shape_pt_lat") < -6.2
    ).count()


def execute_group_by(dataframe):
    return (
        dataframe
        .groupBy("shape_id")
        .count()
        .collect()
    )


QUERIES = {
    "COUNT": execute_count,
    "FILTER": execute_filter,
    "GROUP_BY": execute_group_by,
}


def normalize_result(query_name, result):
    """Normalize query output to validate CSV and Parquet equivalence."""
    if query_name == "GROUP_BY":
        return sorted(
            (row["shape_id"], row["count"])
            for row in result
        )
    return int(result)


def result_count(query_name, normalized_result):
    """Return a compact result value for reports."""
    if query_name == "GROUP_BY":
        return len(normalized_result)
    return normalized_result


def measure(query_function, dataframe):
    start = time.perf_counter()
    result = query_function(dataframe)
    elapsed = time.perf_counter() - start
    return result, elapsed


# ============================================================
# 4. DATASET LOADING
# ============================================================

def load_dataset(spark, dataset_label, folder_name):
    base_path = f"{HDFS_ROOT}/{folder_name}"
    csv_path = f"{base_path}/{CSV_RELATIVE_PATH}"
    parquet_path = f"{base_path}/{PARQUET_RELATIVE_PATH}"

    print(f"\nLoading {dataset_label} dataset")
    print(f"CSV     : {csv_path}")
    print(f"Parquet : {parquet_path}")

    csv_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(csv_path)
    )

    parquet_df = spark.read.parquet(parquet_path)

    required_columns = {"shape_id", "shape_pt_lat"}
    for format_name, dataframe in (
        ("CSV", csv_df),
        ("Parquet", parquet_df),
    ):
        missing = required_columns.difference(dataframe.columns)
        if missing:
            raise RuntimeError(
                f"{dataset_label} {format_name} is missing columns: "
                f"{sorted(missing)}"
            )

    return csv_df, parquet_df, csv_path, parquet_path


# ============================================================
# 5. BENCHMARK ONE DATASET
# ============================================================

def benchmark_dataset(
    dataset_label,
    csv_df,
    parquet_df,
    raw_results,
    summary_results,
):
    dataframes = {
        "CSV": csv_df,
        "Parquet": parquet_df,
    }

    print("\n" + "=" * 88)
    print(f"DATASET: {dataset_label.upper()}")
    print("=" * 88)

    for query_name, query_function in QUERIES.items():
        print("\n" + "-" * 88)
        print(f"QUERY: {query_name}")
        print("-" * 88)

        # Warm-up and validation. Warm-up execution is excluded from timing.
        warmup_signatures = {}
        for format_name, dataframe in dataframes.items():
            warmup_result = query_function(dataframe)
            warmup_signatures[format_name] = normalize_result(
                query_name,
                warmup_result,
            )

        if warmup_signatures["CSV"] != warmup_signatures["Parquet"]:
            raise RuntimeError(
                f"Warm-up validation FAILED for {dataset_label} "
                f"{query_name}: CSV and Parquet results differ."
            )

        expected_result = warmup_signatures["CSV"]
        compact_result = result_count(query_name, expected_result)

        print(
            f"Warm-up validation: PASS | "
            f"Result: {compact_result:,}"
            + (" groups" if query_name == "GROUP_BY" else " rows")
        )

        times = {
            "CSV": [],
            "Parquet": [],
        }

        for run_number in range(1, REPETITIONS + 1):
            # Alternate execution order to reduce order-related bias.
            execution_order = (
                ["CSV", "Parquet"]
                if run_number % 2 == 1
                else ["Parquet", "CSV"]
            )

            run_times = {}
            run_signatures = {}

            for format_name in execution_order:
                result, elapsed = measure(
                    query_function,
                    dataframes[format_name],
                )

                signature = normalize_result(query_name, result)
                run_signatures[format_name] = signature
                run_times[format_name] = elapsed
                times[format_name].append(elapsed)

            if run_signatures["CSV"] != run_signatures["Parquet"]:
                raise RuntimeError(
                    f"Validation FAILED for {dataset_label} "
                    f"{query_name}, run {run_number}: "
                    "CSV and Parquet results differ."
                )

            if run_signatures["CSV"] != expected_result:
                raise RuntimeError(
                    f"Result consistency FAILED for {dataset_label} "
                    f"{query_name}, run {run_number}: "
                    "result differs from warm-up."
                )

            csv_seconds = run_times["CSV"]
            parquet_seconds = run_times["Parquet"]

            raw_results.append({
                "dataset": dataset_label,
                "query": query_name,
                "run": run_number,
                "csv_seconds": round(csv_seconds, 9),
                "parquet_seconds": round(parquet_seconds, 9),
                "result_count": compact_result,
                "validation": "PASS",
            })

            print(
                f"Run {run_number}/{REPETITIONS} | "
                f"CSV: {csv_seconds:.6f} s | "
                f"Parquet: {parquet_seconds:.6f} s | "
                f"Result: {compact_result:,} | PASS"
            )

        csv_mean = statistics.mean(times["CSV"])
        parquet_mean = statistics.mean(times["Parquet"])

        # Speedup > 1 means Parquet is faster.
        speedup = (
            csv_mean / parquet_mean
            if parquet_mean > 0
            else None
        )

        # Positive percentage means Parquet reduces execution time.
        time_reduction = (
            ((csv_mean - parquet_mean) / csv_mean) * 100
            if csv_mean > 0
            else 0.0
        )

        summary_results.append({
            "dataset": dataset_label,
            "query": query_name,
            "repetitions": REPETITIONS,
            "result_count": compact_result,
            "csv_mean_seconds": round(csv_mean, 9),
            "csv_median_seconds": round(
                statistics.median(times["CSV"]), 9
            ),
            "csv_min_seconds": round(min(times["CSV"]), 9),
            "csv_max_seconds": round(max(times["CSV"]), 9),
            "csv_stddev_seconds": round(
                statistics.stdev(times["CSV"]), 9
            ),
            "parquet_mean_seconds": round(parquet_mean, 9),
            "parquet_median_seconds": round(
                statistics.median(times["Parquet"]), 9
            ),
            "parquet_min_seconds": round(min(times["Parquet"]), 9),
            "parquet_max_seconds": round(max(times["Parquet"]), 9),
            "parquet_stddev_seconds": round(
                statistics.stdev(times["Parquet"]), 9
            ),
            "parquet_speedup": (
                round(speedup, 6)
                if speedup is not None
                else None
            ),
            "parquet_time_reduction_percent": round(
                time_reduction, 4
            ),
            "validation": "PASS",
        })

        print(f"\n{dataset_label} - {query_name} SUMMARY")
        print(f"CSV mean       : {csv_mean:.6f} s")
        print(f"Parquet mean   : {parquet_mean:.6f} s")
        print(
            f"Parquet speedup: {speedup:.3f}x"
            if speedup is not None
            else "Parquet speedup: N/A"
        )
        print(f"Time reduction : {time_reduction:.2f}%")


# ============================================================
# 6. SAVE OUTPUT FILES
# ============================================================

def save_reports(
    timestamp,
    raw_results,
    summary_results,
    dataset_paths,
):
    raw_path = OUTPUT_DIR / (
        f"hdfs_benchmark_raw_{timestamp}.csv"
    )
    summary_path = OUTPUT_DIR / (
        f"hdfs_benchmark_summary_{timestamp}.csv"
    )
    json_path = OUTPUT_DIR / (
        f"hdfs_benchmark_report_{timestamp}.json"
    )

    raw_fields = [
        "dataset",
        "query",
        "run",
        "csv_seconds",
        "parquet_seconds",
        "result_count",
        "validation",
    ]

    summary_fields = [
        "dataset",
        "query",
        "repetitions",
        "result_count",
        "csv_mean_seconds",
        "csv_median_seconds",
        "csv_min_seconds",
        "csv_max_seconds",
        "csv_stddev_seconds",
        "parquet_mean_seconds",
        "parquet_median_seconds",
        "parquet_min_seconds",
        "parquet_max_seconds",
        "parquet_stddev_seconds",
        "parquet_speedup",
        "parquet_time_reduction_percent",
        "validation",
    ]

    with raw_path.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=raw_fields,
        )
        writer.writeheader()
        writer.writerows(raw_results)

    with summary_path.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=summary_fields,
        )
        writer.writeheader()
        writer.writerows(summary_results)

    report = {
        "timestamp": timestamp,
        "system": "HDFS with Apache Spark",
        "comparison": "CSV vs Parquet",
        "dataset_scales": list(DATASETS.keys()),
        "table": TABLE_NAME,
        "operations": list(QUERIES.keys()),
        "warmup": WARMUP,
        "repetitions": REPETITIONS,
        "total_measurements": len(raw_results),
        "expected_measurements": (
            len(DATASETS) * len(QUERIES) * REPETITIONS
        ),
        "dataset_paths": dataset_paths,
        "measurement_method": (
            "Client-side Spark action execution time measured with "
            "time.perf_counter(). DataFrame loading is outside the "
            "measured interval; Spark actions trigger actual execution."
        ),
        "validation_method": (
            "CSV and Parquet results are compared during warm-up and "
            "every measured run. Each measured result is also compared "
            "with the warm-up result."
        ),
        "validation_status": (
            "ALL PASSED"
            if all(row["validation"] == "PASS" for row in raw_results)
            else "FAILED"
        ),
        "raw_results": raw_results,
        "summary": summary_results,
    }

    with json_path.open("w", encoding="utf-8") as file:
        json.dump(report, file, indent=4)

    return raw_path, summary_path, json_path


# ============================================================
# 7. MAIN
# ============================================================

def main():
    spark = make_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw_results = []
    summary_results = []
    dataset_paths = {}

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    try:
        print("=" * 88)
        print("HDFS + SPARK QUERY BENCHMARK: ALL DATASET SCALES")
        print("=" * 88)
        print(f"HDFS root      : {HDFS_ROOT}")
        print(f"Table          : {TABLE_NAME}")
        print(f"Warm-up        : {WARMUP}")
        print(f"Repetitions    : {REPETITIONS}")
        print(f"Scales         : {', '.join(DATASETS.keys())}")
        print(f"Formats        : CSV, Parquet")
        print(f"Output folder  : {OUTPUT_DIR}")
        print(
            f"Expected tests : "
            f"{len(DATASETS) * len(QUERIES) * REPETITIONS}"
        )

        for dataset_label, folder_name in DATASETS.items():
            csv_df, parquet_df, csv_path, parquet_path = load_dataset(
                spark,
                dataset_label,
                folder_name,
            )

            dataset_paths[dataset_label] = {
                "csv": csv_path,
                "parquet": parquet_path,
            }

            benchmark_dataset(
                dataset_label,
                csv_df,
                parquet_df,
                raw_results,
                summary_results,
            )

            # Release references before loading the next scale.
            del csv_df
            del parquet_df

        raw_path, summary_path, json_path = save_reports(
            timestamp,
            raw_results,
            summary_results,
            dataset_paths,
        )

        print("\n" + "=" * 88)
        print("HDFS STORAGE FORMAT QUERY BENCHMARK COMPLETED")
        print("=" * 88)
        print(f"Datasets tested   : {len(DATASETS)}")
        print(f"Operations tested : {len(QUERIES)}")
        print(f"Repetitions       : {REPETITIONS}")
        print(f"Total measurements: {len(raw_results)}")
        print(f"Validation        : ALL PASSED")
        print(f"Raw results       : {raw_path}")
        print(f"Summary results   : {summary_path}")
        print(f"JSON report       : {json_path}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
