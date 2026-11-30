import csv
import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession

# ============================================================
# 1. CONFIGURATION
# ============================================================

HDFS_ROOT = "hdfs://localhost:9000/user/suryahanjaya/transjakarta"

DATASETS = {
    "Clean": "gtfs_clean",
    "10x": "gtfs_10x",
    "100x": "gtfs_100x",
}

# Each dataset is expected to contain:
#   gtfs_<scale>/csv/
#   gtfs_<scale>/parquet/
#
# The script scans these directories recursively and records
# every physical file, including Parquet part files.

FORMATS = ["csv", "parquet"]

OUTPUT_DIR = Path(
    r"C:\Users\N7N0L\Documents\BIG DATA\Benchmark\HDFS"
)


# ============================================================
# 2. SPARK AND HDFS FILESYSTEM
# ============================================================

def create_spark():
    return (
        SparkSession.builder
        .appName("HDFS-Storage-Size-Analysis")
        .master("local[*]")
        .getOrCreate()
    )


def get_hadoop_filesystem(spark, hdfs_uri):
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(hdfs_uri)
    filesystem = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
    path_class = jvm.org.apache.hadoop.fs.Path
    return filesystem, path_class


# ============================================================
# 3. FILE SIZE UTILITIES
# ============================================================

def format_bytes(size):
    units = ["B", "KB", "MB", "GB", "TB"]
    value = float(size)

    for unit in units:
        if value < 1024 or unit == units[-1]:
            return f"{value:.2f} {unit}"
        value /= 1024

    return f"{value:.2f} TB"


def scan_directory(filesystem, path_class, root_path):
    """
    Recursively return every physical file under root_path.
    Directory sizes are calculated from the sum of their files.
    """
    root = path_class(root_path)

    if not filesystem.exists(root):
        return None, []

    file_records = []
    stack = [root]

    while stack:
        current = stack.pop()

        for status in filesystem.listStatus(current):
            if status.isDirectory():
                stack.append(status.getPath())
            elif status.isFile():
                file_path = status.getPath().toString()
                file_size = int(status.getLen())

                file_records.append({
                    "file_path": file_path,
                    "file_name": status.getPath().getName(),
                    "size_bytes": file_size,
                    "size_kb": round(file_size / 1024, 3),
                    "size_mb": round(file_size / (1024 ** 2), 6),
                    "size_gb": round(file_size / (1024 ** 3), 9),
                })

    total_bytes = sum(item["size_bytes"] for item in file_records)
    return total_bytes, sorted(file_records, key=lambda item: item["file_path"])


# ============================================================
# 4. STORAGE ANALYSIS
# ============================================================

def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    all_file_results = []
    summary_results = []
    missing_paths = []

    try:
        filesystem, path_class = get_hadoop_filesystem(
            spark,
            HDFS_ROOT,
        )

        print("=" * 80)
        print("HDFS STORAGE SIZE ANALYSIS")
        print("=" * 80)
        print(f"HDFS root    : {HDFS_ROOT}")
        print(f"Output folder: {OUTPUT_DIR}")

        for dataset_label, dataset_folder in DATASETS.items():
            print("\n" + "=" * 80)
            print(f"DATASET: {dataset_label.upper()}")
            print("=" * 80)

            dataset_base = f"{HDFS_ROOT}/{dataset_folder}"

            for storage_format in FORMATS:
                format_path = f"{dataset_base}/{storage_format}"

                total_bytes, files = scan_directory(
                    filesystem,
                    path_class,
                    format_path,
                )

                if total_bytes is None:
                    missing_paths.append({
                        "dataset": dataset_label,
                        "format": storage_format,
                        "path": format_path,
                        "status": "NOT_FOUND",
                    })

                    print(
                        f"{storage_format.upper():8} | "
                        f"NOT FOUND | {format_path}"
                    )
                    continue

                for item in files:
                    all_file_results.append({
                        "dataset": dataset_label,
                        "format": storage_format.upper(),
                        **item,
                    })

                summary_results.append({
                    "dataset": dataset_label,
                    "format": storage_format.upper(),
                    "directory_path": format_path,
                    "file_count": len(files),
                    "total_size_bytes": total_bytes,
                    "total_size_kb": round(total_bytes / 1024, 3),
                    "total_size_mb": round(total_bytes / (1024 ** 2), 6),
                    "total_size_gb": round(total_bytes / (1024 ** 3), 9),
                    "total_size_readable": format_bytes(total_bytes),
                    "status": "FOUND",
                })

                print(
                    f"{storage_format.upper():8} | "
                    f"Files: {len(files):5,} | "
                    f"Total: {format_bytes(total_bytes)}"
                )

                for item in files:
                    print(
                        f"  {item['file_name']} | "
                        f"{format_bytes(item['size_bytes'])}"
                    )

        # ----------------------------------------------------
        # Compare CSV and Parquet storage for each scale
        # ----------------------------------------------------

        comparison_results = []

        summary_lookup = {
            (item["dataset"], item["format"]): item
            for item in summary_results
        }

        for dataset_label in DATASETS:
            csv_item = summary_lookup.get((dataset_label, "CSV"))
            parquet_item = summary_lookup.get((dataset_label, "PARQUET"))

            if not csv_item or not parquet_item:
                comparison_results.append({
                    "dataset": dataset_label,
                    "csv_size_bytes": (
                        csv_item["total_size_bytes"] if csv_item else None
                    ),
                    "parquet_size_bytes": (
                        parquet_item["total_size_bytes"] if parquet_item else None
                    ),
                    "storage_reduction_percent": None,
                    "parquet_to_csv_ratio": None,
                    "status": "INCOMPLETE",
                })
                continue

            csv_bytes = csv_item["total_size_bytes"]
            parquet_bytes = parquet_item["total_size_bytes"]

            reduction = (
                (csv_bytes - parquet_bytes) / csv_bytes * 100
                if csv_bytes else 0.0
            )

            ratio = (
                parquet_bytes / csv_bytes
                if csv_bytes else None
            )

            comparison_results.append({
                "dataset": dataset_label,
                "csv_size_bytes": csv_bytes,
                "csv_size_mb": round(csv_bytes / (1024 ** 2), 6),
                "parquet_size_bytes": parquet_bytes,
                "parquet_size_mb": round(parquet_bytes / (1024 ** 2), 6),
                "storage_reduction_percent": round(reduction, 3),
                "parquet_to_csv_ratio": round(ratio, 6) if ratio is not None else None,
                "status": "PASS",
            })

        # ----------------------------------------------------
        # Save 3 output files
        # ----------------------------------------------------

        raw_file = OUTPUT_DIR / f"hdfs_storage_raw_{timestamp}.csv"
        summary_file = OUTPUT_DIR / f"hdfs_storage_summary_{timestamp}.csv"
        report_file = OUTPUT_DIR / f"hdfs_storage_report_{timestamp}.json"

        raw_fields = [
            "dataset",
            "format",
            "file_path",
            "file_name",
            "size_bytes",
            "size_kb",
            "size_mb",
            "size_gb",
        ]

        with raw_file.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=raw_fields)
            writer.writeheader()
            writer.writerows(all_file_results)

        summary_fields = [
            "dataset",
            "format",
            "directory_path",
            "file_count",
            "total_size_bytes",
            "total_size_kb",
            "total_size_mb",
            "total_size_gb",
            "total_size_readable",
            "status",
        ]

        with summary_file.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=summary_fields)
            writer.writeheader()
            writer.writerows(summary_results)

        report_data = {
            "timestamp": timestamp,
            "system": "HDFS",
            "hdfs_root": HDFS_ROOT,
            "datasets": DATASETS,
            "formats": FORMATS,
            "measurement_unit": "bytes",
            "raw_file_count": len(all_file_results),
            "summary": summary_results,
            "csv_vs_parquet_comparison": comparison_results,
            "missing_paths": missing_paths,
            "raw_files": all_file_results,
        }

        with report_file.open("w", encoding="utf-8") as file:
            json.dump(report_data, file, indent=4)

        # ----------------------------------------------------
        # Final summary
        # ----------------------------------------------------

        print("\n" + "=" * 80)
        print("CSV VS PARQUET STORAGE COMPARISON")
        print("=" * 80)

        for item in comparison_results:
            if item["status"] == "PASS":
                print(
                    f"{item['dataset']:6} | "
                    f"CSV: {format_bytes(item['csv_size_bytes'])} | "
                    f"Parquet: {format_bytes(item['parquet_size_bytes'])} | "
                    f"Reduction: {item['storage_reduction_percent']:.2f}%"
                )
            else:
                print(
                    f"{item['dataset']:6} | "
                    f"Comparison incomplete. Check HDFS paths."
                )

        print("\n" + "=" * 80)
        print("HDFS STORAGE ANALYSIS COMPLETED")
        print("=" * 80)
        print(f"Physical files scanned: {len(all_file_results)}")
        print(f"Raw file details      : {raw_file}")
        print(f"Storage summary       : {summary_file}")
        print(f"JSON report           : {report_file}")

        if missing_paths:
            print("\nDirectories not found:")
            for item in missing_paths:
                print(f"- {item['path']}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
