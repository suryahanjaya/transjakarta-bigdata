import csv
import getpass
import json
import statistics
import time
from datetime import datetime
from pathlib import Path

import psycopg2
from psycopg2 import sql

# =====================================================
# 1. CONFIGURATION
# =====================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

OUTPUT_DIR = PROJECT_ROOT / "Benchmark" / "PostgreSQL"

DATABASE = "transjakarta"
USER = "postgres"
HOST = "localhost"
PORT = 5432

REPEATS = 6
WARMUP = 1

DATASETS = {
    "clean": {
        "schema": "gtfs_clean",
        "expected_rows": 244302,
    },
    "10x": {
        "schema": "gtfs_10x",
        "expected_rows": 2443020,
    },
    "100x": {
        "schema": "gtfs_100x",
        "expected_rows": 25407408,
    },
}

OPERATIONS = ["COUNT", "FILTER", "AGGREGATION"]


# =====================================================
# 2. QUERY BUILDER
# =====================================================

def build_query(schema, operation):
    table = sql.Identifier(schema, "shapes_points")

    if operation == "COUNT":
        return sql.SQL("""
            SELECT COUNT(*)
            FROM {}
        """).format(table)

    if operation == "FILTER":
        return sql.SQL("""
            SELECT COUNT(*)
            FROM {}
            WHERE shape_pt_lat < -6.2
        """).format(table)

    if operation == "AGGREGATION":
        return sql.SQL("""
            SELECT shape_id, COUNT(*)
            FROM {}
            GROUP BY shape_id
        """).format(table)

    raise ValueError(f"Unknown operation: {operation}")


# =====================================================
# 3. QUERY EXECUTION
# =====================================================

def execute_query(cursor, query, operation):
    start = time.perf_counter()

    cursor.execute(query)
    rows = cursor.fetchall()

    elapsed = time.perf_counter() - start

    if operation == "AGGREGATION":
        result_total = sum(int(row[1]) for row in rows)
        signature = (len(rows), result_total)
        returned_rows = len(rows)
    else:
        result_total = int(rows[0][0])
        signature = result_total
        returned_rows = len(rows)

    return {
        "execution_seconds": elapsed,
        "returned_rows": returned_rows,
        "result_total": result_total,
        "signature": signature,
    }


# =====================================================
# 4. DATASET VALIDATION
# =====================================================

def validate_dataset(cursor, schema, expected_rows):
    query = sql.SQL("""
        SELECT COUNT(*)
        FROM {}
    """).format(sql.Identifier(schema, "shapes_points"))

    cursor.execute(query)
    actual_rows = cursor.fetchone()[0]

    if actual_rows != expected_rows:
        raise RuntimeError(
            f"Row mismatch in {schema}: "
            f"expected {expected_rows}, got {actual_rows}"
        )

    print(f"{schema}: {actual_rows:,} rows validated.")


# =====================================================
# 5. MAIN BENCHMARK
# =====================================================

def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    password = getpass.getpass("PostgreSQL password: ")

    connection = psycopg2.connect(
        host=HOST,
        port=PORT,
        dbname=DATABASE,
        user=USER,
        password=password,
    )

    raw_results = []
    summary_results = []

    try:
        with connection.cursor() as cursor:
            print("=" * 75)
            print("POSTGRESQL QUERY BENCHMARK")
            print("=" * 75)
            print(f"Warm-up repetitions : {WARMUP}")
            print(f"Measured repetitions: {REPEATS}")
            print(f"Output directory    : {OUTPUT_DIR}")

            # Validate all datasets before benchmark
            for dataset, config in DATASETS.items():
                validate_dataset(
                    cursor,
                    config["schema"],
                    config["expected_rows"],
                )

            # Execute all benchmark workloads
            for dataset, config in DATASETS.items():
                schema = config["schema"]

                print("\n" + "=" * 75)
                print(f"DATASET: {dataset.upper()}")
                print("=" * 75)

                for operation in OPERATIONS:
                    query = build_query(schema, operation)

                    print(f"\nQuery: {operation}")

                    # Warm-up executions are excluded from measurements
                    warmup_results = []

                    for warmup_run in range(1, WARMUP + 1):
                        warmup = execute_query(
                            cursor,
                            query,
                            operation,
                        )
                        warmup_results.append(warmup)

                        print(f"Warm-up {warmup_run}: completed")

                    reference_signature = warmup_results[-1]["signature"]

                    measured = []

                    for run in range(1, REPEATS + 1):
                        result = execute_query(
                            cursor,
                            query,
                            operation,
                        )

                        if result["signature"] != reference_signature:
                            raise RuntimeError(
                                f"Result mismatch: {dataset} - "
                                f"{operation} - Run {run}"
                            )

                        measured.append(result)

                        raw_results.append({
                            "dataset": dataset,
                            "schema": schema,
                            "operation": operation,
                            "run": run,
                            "execution_seconds": round(
                                result["execution_seconds"], 9
                            ),
                            "returned_rows": result["returned_rows"],
                            "result_total": result["result_total"],
                            "status": "PASS",
                        })

                        print(
                            f"Run {run}/{REPEATS} | "
                            f"Result: {result['result_total']:,} | "
                            f"Time: {result['execution_seconds']:.6f} s | "
                            f"PASS"
                        )

                    times = [
                        item["execution_seconds"]
                        for item in measured
                    ]

                    summary_results.append({
                        "dataset": dataset,
                        "schema": schema,
                        "operation": operation,
                        "repetitions": len(times),
                        "result_total": measured[-1]["result_total"],
                        "mean_execution_seconds": round(
                            statistics.mean(times), 9
                        ),
                        "median_execution_seconds": round(
                            statistics.median(times), 9
                        ),
                        "min_execution_seconds": round(min(times), 9),
                        "max_execution_seconds": round(max(times), 9),
                        "std_dev_seconds": round(
                            statistics.stdev(times), 9
                        ) if len(times) > 1 else 0,
                        "status": "PASS",
                    })

        # =================================================
        # 6. SAVE THREE REPORT FILES
        # =================================================

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        raw_filename = OUTPUT_DIR / (
            f"postgresql_benchmark_raw_{timestamp}.csv"
        )
        summary_filename = OUTPUT_DIR / (
            f"postgresql_benchmark_summary_{timestamp}.csv"
        )
        json_filename = OUTPUT_DIR / (
            f"postgresql_benchmark_report_{timestamp}.json"
        )

        # Raw measurements CSV
        with raw_filename.open(
            "w",
            newline="",
            encoding="utf-8",
        ) as file:
            writer = csv.DictWriter(
                file,
                fieldnames=list(raw_results[0].keys()),
            )
            writer.writeheader()
            writer.writerows(raw_results)

        # Summary statistics CSV
        with summary_filename.open(
            "w",
            newline="",
            encoding="utf-8",
        ) as file:
            writer = csv.DictWriter(
                file,
                fieldnames=list(summary_results[0].keys()),
            )
            writer.writeheader()
            writer.writerows(summary_results)

        # Complete JSON report
        with json_filename.open(
            "w",
            encoding="utf-8",
        ) as file:
            json.dump(
                {
                    "timestamp": timestamp,
                    "system": "PostgreSQL",
                    "database": DATABASE,
                    "warmup": WARMUP,
                    "repetitions": REPEATS,
                    "total_measurements": len(raw_results),
                    "validation_status": "ALL PASSED",
                    "raw_results": raw_results,
                    "summary": summary_results,
                },
                file,
                indent=4,
            )

        # =================================================
        # 7. FINAL OUTPUT
        # =================================================

        print("\n" + "=" * 75)
        print("POSTGRESQL BENCHMARK SUMMARY")
        print("=" * 75)

        for item in summary_results:
            print(
                f"{item['dataset']:6} | "
                f"{item['operation']:12} | "
                f"Mean: {item['mean_execution_seconds']:.6f} s | "
                f"Median: {item['median_execution_seconds']:.6f} s"
            )

        print("\n" + "=" * 75)
        print("BENCHMARK COMPLETED")
        print("=" * 75)
        print(f"Total measurements: {len(raw_results)}")
        print(f"Raw results       : {raw_filename}")
        print(f"Summary results   : {summary_filename}")
        print(f"JSON report       : {json_filename}")

    finally:
        connection.close()


if __name__ == "__main__":
    main()
