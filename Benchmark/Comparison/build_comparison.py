
from pathlib import Path
import csv
import statistics

ROOT = Path(__file__).resolve().parents[2]

HDFS = ROOT / "Database" / "HDFS_Parquet" / "results"
PG_FILE = ROOT / "Benchmark" / "PostgreSQL" / "postgresql_comparable_benchmark.csv"
OUTPUT = ROOT / "Benchmark" / "Comparison"

FILES = {
    ("clean", "COUNT"): HDFS / "benchmark_count.csv",
    ("clean", "FILTER"): HDFS / "benchmark_filter.csv",
    ("clean", "AGGREGATION"): HDFS / "benchmark_aggregation.csv",

    ("10x", "COUNT"): HDFS / "10x" / "benchmark_count_10x.csv",
    ("10x", "FILTER"): HDFS / "10x" / "benchmark_filter_10x.csv",
    ("10x", "AGGREGATION"): HDFS / "10x" / "benchmark_aggregation_10x.csv",

    ("100x", "COUNT"): HDFS / "100x" / "benchmark_count_100x.csv",
    ("100x", "FILTER"): HDFS / "100x" / "benchmark_filter_100x.csv",
    ("100x", "AGGREGATION"): HDFS / "100x" / "benchmark_aggregation_100x.csv",
}

OUTPUT.mkdir(parents=True, exist_ok=True)


def read_csv(path):
    with open(path, "r", newline="", encoding="utf-8-sig") as file:
        return list(csv.DictReader(file))


def mean(values):
    return statistics.mean(values)


# Read PostgreSQL benchmark
pg_data = read_csv(PG_FILE)
pg_summary = {}

for row in pg_data:
    key = (row["dataset"], row["operation"])
    pg_summary.setdefault(key, []).append(
        float(row["execution_seconds"])
    )


# Read HDFS benchmark
results = []

for (dataset, operation), path in FILES.items():
    if not path.exists():
        raise FileNotFoundError(f"File tidak ditemukan: {path}")

    data = read_csv(path)

    if len(data) != 6:
        raise ValueError(
            f"{path.name}: ditemukan {len(data)} pengukuran, "
            "seharusnya 6."
        )

    csv_times = [float(row["csv_seconds"]) for row in data]
    parquet_times = [float(row["parquet_seconds"]) for row in data]

    pg_times = pg_summary[(dataset, operation)]

    if len(pg_times) != 6:
        raise ValueError(
            f"PostgreSQL {dataset} {operation}: "
            f"ditemukan {len(pg_times)} pengukuran."
        )

    csv_avg = mean(csv_times)
    parquet_avg = mean(parquet_times)
    pg_avg = mean(pg_times)

    results.append({
        "dataset": dataset,
        "operation": operation,
        "postgresql_seconds": pg_avg,
        "hdfs_csv_seconds": csv_avg,
        "hdfs_parquet_seconds": parquet_avg,
        "csv_std": statistics.stdev(csv_times),
        "parquet_std": statistics.stdev(parquet_times),
        "csv_vs_parquet_speedup": csv_avg / parquet_avg,
        "parquet_time_reduction_pct": (
            (csv_avg - parquet_avg) / csv_avg * 100
        ),
        "pg_vs_parquet_speedup": pg_avg / parquet_avg,
        "pg_vs_csv_speedup": pg_avg / csv_avg,
    })


# Sort results
dataset_order = {"clean": 0, "10x": 1, "100x": 2}
operation_order = {"COUNT": 0, "FILTER": 1, "AGGREGATION": 2}

results.sort(
    key=lambda row: (
        dataset_order[row["dataset"]],
        operation_order[row["operation"]]
    )
)


# Save CSV
output_file = OUTPUT / "final_comparison.csv"

with open(output_file, "w", newline="", encoding="utf-8-sig") as file:
    writer = csv.DictWriter(
        file,
        fieldnames=list(results[0].keys())
    )
    writer.writeheader()

    for row in results:
        writer.writerow({
            key: (
                f"{value:.6f}"
                if isinstance(value, float)
                else value
            )
            for key, value in row.items()
        })


# Display summary
print("\nFINAL BENCHMARK COMPARISON")
print("=" * 100)

for row in results:
    print(
        f'{row["dataset"]:6} | '
        f'{row["operation"]:12} | '
        f'PG: {row["postgresql_seconds"]:.6f}s | '
        f'CSV: {row["hdfs_csv_seconds"]:.6f}s | '
        f'Parquet: {row["hdfs_parquet_seconds"]:.6f}s | '
        f'Speedup: {row["csv_vs_parquet_speedup"]:.2f}x'
    )

print("\nFile berhasil dibuat:")
print(output_file)
