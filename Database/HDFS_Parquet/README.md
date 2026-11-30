# HDFS-Parquet experiment scripts

These scripts reproduce the HDFS + Parquet steps for the cleaned TransJakarta GTFS dataset.

## Assumptions

- Run inside WSL Ubuntu.
- Hadoop and Spark are already installed and configured.
- HDFS is running at `hdfs://localhost:9000`.
- The 13 cleaned CSV files are in `~/datasets/transjakarta/gtfs_clean/csv`.
- The HDFS source directory is `/user/suryahanjaya/transjakarta/gtfs_clean/csv`.
- The Parquet destination is `/user/suryahanjaya/transjakarta/gtfs_clean/parquet`.

Do not run `hdfs namenode -format` again.

## 1. Start HDFS

```bash
source ~/.bashrc
sudo service ssh start
start-dfs.sh
jps
```

Expected Java processes include NameNode, DataNode, and SecondaryNameNode.

## 2. Upload CSV to HDFS

```bash
chmod +x scripts/upload_to_hdfs.sh
./scripts/upload_to_hdfs.sh
```

The upload script intentionally stops if `agency.csv` already exists in the destination. This prevents accidental overwrite. For the existing original dataset, it is already uploaded, so do not run this upload script against the same destination.

## 3. Convert CSV tables to Parquet

Run from the project directory:

```bash
spark-submit scripts/convert_to_parquet.py
```

This script writes each of the 13 CSV tables to its own Parquet directory.

## 4. Validate CSV and Parquet

```bash
spark-submit scripts/validate_parquet.py
```

The script compares row counts and column names for each table.

## 5. Run benchmarks

```bash
spark-submit scripts/benchmark_count.py
spark-submit scripts/benchmark_aggregation.py
spark-submit scripts/benchmark_filter.py
```

Each benchmark:
- uses the `shapes` table,
- performs one warm-up per format,
- runs six measured repetitions with alternating execution order,
- checks result equivalence,
- prints average time, speedup, time reduction, and standard deviation,
- saves detailed measurements under `results/`.

## Important methodological note

These scripts measure repeated Spark actions in the current local WSL/HDFS environment. Operating-system, HDFS, and Spark caches may affect timings. Report these as repeated-run benchmark results, not as pure cold-disk read measurements.

The scripts use `inferSchema=true` to match the earlier interactive Spark tests. For a more rigorous final experiment, define and reuse an explicit schema for both CSV and Parquet, and document that schema.
