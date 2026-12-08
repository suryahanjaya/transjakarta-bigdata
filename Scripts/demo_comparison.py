from pyspark.sql import SparkSession
import time

spark = (
    SparkSession.builder
    .appName("TransJakarta-Demo")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

BASE = "hdfs://localhost:9000/user/suryahanjaya/transjakarta/100x"

csv_path = f"{BASE}/csv/shapes.csv"
parquet_path = f"{BASE}/parquet/shapes"

# COUNT CSV
csv_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(csv_path)
)

start = time.perf_counter()
csv_count = csv_df.count()
csv_time = time.perf_counter() - start

# COUNT PARQUET
parquet_df = spark.read.parquet(parquet_path)

start = time.perf_counter()
parquet_count = parquet_df.count()
parquet_time = time.perf_counter() - start

print("\n===== HASIL DEMO =====")
print(f"CSV Count      : {csv_count}")
print(f"CSV Time       : {csv_time:.4f} seconds")

print(f"Parquet Count  : {parquet_count}")
print(f"Parquet Time   : {parquet_time:.4f} seconds")

print(
    "\nValidasi:",
    "PASS" if csv_count == parquet_count else "FAIL"
)

spark.stop()