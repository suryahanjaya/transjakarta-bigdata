
from pyspark.sql import SparkSession

BASE = "hdfs://localhost:9000/user/suryahanjaya/transjakarta/10x"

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

spark = (
    SparkSession.builder
    .appName("Validate_TransJakarta_10x_Parquet")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

results = []
total_rows = 0
all_valid = True

print("=" * 65)
print("PARQUET VALIDATION - DATASET 10X")
print("=" * 65)

for table in TABLES:

    csv_path = f"{BASE}/csv/{table}.csv"
    parquet_path = f"{BASE}/parquet/{table}"

    csv_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(csv_path)
    )

    parquet_df = spark.read.parquet(parquet_path)

    csv_rows = csv_df.count()
    parquet_rows = parquet_df.count()

    status = "PASS" if csv_rows == parquet_rows else "FAIL"

    if status == "FAIL":
        all_valid = False

    total_rows += parquet_rows

    results.append((table, csv_rows, parquet_rows, status))

    print(
        f"{table:<25} "
        f"CSV: {csv_rows:>10,} | "
        f"Parquet: {parquet_rows:>10,} | "
        f"{status}"
    )

print("=" * 65)
print(f"TOTAL PARQUET ROWS: {total_rows:,}")
print(f"TOTAL TABLES: {len(TABLES)}")
print(f"OVERALL STATUS: {'PASS' if all_valid else 'FAIL'}")

spark.stop()
