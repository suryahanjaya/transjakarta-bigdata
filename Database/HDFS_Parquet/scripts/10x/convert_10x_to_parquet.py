
from pyspark.sql import SparkSession
from pathlib import Path
import time

# =====================================
# CONFIGURATION
# =====================================

INPUT_DIR = (
    "hdfs://localhost:9000/user/suryahanjaya/"
    "transjakarta/10x/csv"
)

OUTPUT_DIR = (
    "hdfs://localhost:9000/user/suryahanjaya/"
    "transjakarta/10x/parquet"
)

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

# =====================================
# SPARK SESSION
# =====================================

spark = (
    SparkSession.builder
    .appName("TransJakarta_10x_CSV_to_Parquet")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

results = []

print("=" * 60)
print("CSV TO PARQUET CONVERSION - DATASET 10X")
print("=" * 60)

start_total = time.time()

# =====================================
# CONVERSION PROCESS
# =====================================

for table in TABLES:

    print(f"\nProcessing: {table}")

    start = time.time()

    input_path = f"{INPUT_DIR}/{table}.csv"
    output_path = f"{OUTPUT_DIR}/{table}"

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(input_path)
    )

    row_count = df.count()

    df.write \
        .mode("overwrite") \
        .parquet(output_path)

    elapsed = time.time() - start

    results.append({
        "table": table,
        "rows": row_count,
        "columns": len(df.columns),
        "conversion_time_seconds": round(elapsed, 3)
    })

    print(f"Rows             : {row_count:,}")
    print(f"Columns          : {len(df.columns)}")
    print(f"Conversion time  : {elapsed:.3f} seconds")
    print("Status           : SUCCESS")

# =====================================
# SUMMARY
# =====================================

total_time = time.time() - start_total

print("\n" + "=" * 60)
print("CONVERSION SUMMARY")
print("=" * 60)

for result in results:
    print(
        f"{result['table']:<25} "
        f"{result['rows']:>12,} rows"
    )

print("-" * 60)
print(f"Total tables      : {len(results)}")
print(f"Total rows        : {sum(r['rows'] for r in results):,}")
print(f"Total time        : {total_time:.3f} seconds")
print("Overall status    : SUCCESS")

spark.stop()
