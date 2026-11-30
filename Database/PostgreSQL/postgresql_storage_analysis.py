import csv
import getpass
import json
from datetime import datetime
from pathlib import Path

import psycopg2
from psycopg2 import sql


# ============================================================
# 1. CONFIGURATION
# ============================================================

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parents[1]

OUTPUT_DIR = PROJECT_ROOT / "Benchmark" / "PostgreSQL"

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "database": "transjakarta",
    "user": "postgres",
}

DATASET_SCHEMAS = {
    "Clean": "gtfs_clean",
    "10x": "gtfs_10x",
    "100x": "gtfs_100x",
}


# ============================================================
# 2. HELPERS
# ============================================================

def format_bytes(size):
    units = ["B", "KB", "MB", "GB", "TB"]
    value = float(size or 0)

    for unit in units:
        if value < 1024 or unit == units[-1]:
            return f"{value:.2f} {unit}"
        value /= 1024

    return f"{value:.2f} TB"


def connect_database():
    password = getpass.getpass(
        f"Password PostgreSQL untuk user '{DB_CONFIG['user']}': "
    )

    connection = psycopg2.connect(
        host=DB_CONFIG["host"],
        port=DB_CONFIG["port"],
        dbname=DB_CONFIG["database"],
        user=DB_CONFIG["user"],
        password=password,
        connect_timeout=15,
        application_name="postgresql_storage_analysis",
    )
    connection.set_session(readonly=True, autocommit=True)
    return connection


# ============================================================
# 3. COLLECT TABLE STORAGE INFORMATION
# ============================================================

def collect_schema_tables(cursor, dataset_label, schema_name):
    query = """
        SELECT
            n.nspname AS schema_name,
            c.relname AS table_name,
            c.reltuples::BIGINT AS estimated_rows,
            COALESCE(s.n_live_tup, 0)::BIGINT AS live_rows_estimate,
            pg_relation_size(c.oid)::BIGINT AS relation_size_bytes,
            pg_table_size(c.oid)::BIGINT AS table_size_bytes,
            pg_indexes_size(c.oid)::BIGINT AS index_size_bytes,
            pg_total_relation_size(c.oid)::BIGINT AS total_size_bytes
        FROM pg_class c
        JOIN pg_namespace n
            ON n.oid = c.relnamespace
        LEFT JOIN pg_stat_user_tables s
            ON s.relid = c.oid
        WHERE n.nspname = %s
          AND c.relkind IN ('r', 'p')
        ORDER BY c.relname;
    """

    cursor.execute(query, (schema_name,))
    rows = cursor.fetchall()

    records = []
    for row in rows:
        (
            schema,
            table,
            estimated_rows,
            live_rows_estimate,
            relation_bytes,
            table_bytes,
            index_bytes,
            total_bytes,
        ) = row

        records.append({
            "dataset": dataset_label,
            "schema": schema,
            "table": table,
            "estimated_rows": int(estimated_rows or 0),
            "live_rows_estimate": int(live_rows_estimate or 0),
            "relation_size_bytes": int(relation_bytes or 0),
            "relation_size_kb": round((relation_bytes or 0) / 1024, 3),
            "relation_size_mb": round((relation_bytes or 0) / (1024 ** 2), 6),
            "table_size_bytes": int(table_bytes or 0),
            "table_size_mb": round((table_bytes or 0) / (1024 ** 2), 6),
            "index_size_bytes": int(index_bytes or 0),
            "index_size_mb": round((index_bytes or 0) / (1024 ** 2), 6),
            "total_size_bytes": int(total_bytes or 0),
            "total_size_kb": round((total_bytes or 0) / 1024, 3),
            "total_size_mb": round((total_bytes or 0) / (1024 ** 2), 6),
            "total_size_gb": round((total_bytes or 0) / (1024 ** 3), 9),
            "table_size_readable": format_bytes(table_bytes),
            "index_size_readable": format_bytes(index_bytes),
            "total_size_readable": format_bytes(total_bytes),
            "status_check": "FOUND",
        })

    return records


# ============================================================
# 4. BUILD SUMMARY
# ============================================================

def build_summary(dataset_label, schema_name, records):
    table_count = len(records)

    total_estimated_rows = sum(row["estimated_rows"] for row in records)
    total_live_rows_estimate = sum(
        row["live_rows_estimate"] for row in records
    )
    total_table_bytes = sum(row["table_size_bytes"] for row in records)
    total_index_bytes = sum(row["index_size_bytes"] for row in records)
    total_bytes = sum(row["total_size_bytes"] for row in records)

    return {
        "dataset": dataset_label,
        "schema": schema_name,
        "table_count": table_count,
        "total_estimated_rows": total_estimated_rows,
        "total_live_rows_estimate": total_live_rows_estimate,
        "total_table_size_bytes": total_table_bytes,
        "total_table_size_mb": round(total_table_bytes / (1024 ** 2), 6),
        "total_table_size_readable": format_bytes(total_table_bytes),
        "total_index_size_bytes": total_index_bytes,
        "total_index_size_mb": round(total_index_bytes / (1024 ** 2), 6),
        "total_index_size_readable": format_bytes(total_index_bytes),
        "total_size_bytes": total_bytes,
        "total_size_mb": round(total_bytes / (1024 ** 2), 6),
        "total_size_gb": round(total_bytes / (1024 ** 3), 9),
        "total_size_readable": format_bytes(total_bytes),
        "status": "FOUND" if table_count else "NO_TABLES_FOUND",
    }


# ============================================================
# 5. MAIN
# ============================================================

def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    raw_file = OUTPUT_DIR / f"postgresql_storage_raw_{timestamp}.csv"
    summary_file = OUTPUT_DIR / f"postgresql_storage_summary_{timestamp}.csv"
    report_file = OUTPUT_DIR / f"postgresql_storage_report_{timestamp}.json"

    connection = connect_database()
    all_records = []
    summaries = []
    missing_schemas = []

    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT version(), current_database();")
            version, database_name = cursor.fetchone()

            print("=" * 80)
            print("POSTGRESQL STORAGE SIZE ANALYSIS")
            print("=" * 80)
            print(f"Database : {database_name}")
            print(f"Host     : {DB_CONFIG['host']}:{DB_CONFIG['port']}")
            print(f"Output   : {OUTPUT_DIR}")

            for dataset_label, schema_name in DATASET_SCHEMAS.items():
                print("\n" + "=" * 80)
                print(f"DATASET: {dataset_label.upper()} ({schema_name})")
                print("=" * 80)

                records = collect_schema_tables(
                    cursor,
                    dataset_label,
                    schema_name,
                )

                if not records:
                    missing_schemas.append({
                        "dataset": dataset_label,
                        "schema": schema_name,
                        "status": "NO_TABLES_FOUND",
                    })
                    print(f"No tables found in schema: {schema_name}")
                    continue

                all_records.extend(records)
                summary = build_summary(
                    dataset_label,
                    schema_name,
                    records,
                )
                summaries.append(summary)

                for row in records:
                    print(
                        f"{row['table']} | "
                        f"Estimated rows: {row['estimated_rows']:,} | "
                        f"Table: {row['table_size_readable']} | "
                        f"Indexes: {row['index_size_readable']} | "
                        f"Total: {row['total_size_readable']}"
                    )

                print("-" * 80)
                print(f"Tables       : {summary['table_count']}")
                print(f"Estimated rows: {summary['total_estimated_rows']:,}")
                print(f"Table size   : {summary['total_table_size_readable']}")
                print(f"Index size   : {summary['total_index_size_readable']}")
                print(f"Total size   : {summary['total_size_readable']}")

        # ----------------------------------------------------
        # SAVE RAW CSV
        # ----------------------------------------------------

        raw_fields = [
            "dataset",
            "schema",
            "table",
            "estimated_rows",
            "live_rows_estimate",
            "relation_size_bytes",
            "relation_size_kb",
            "relation_size_mb",
            "table_size_bytes",
            "table_size_mb",
            "index_size_bytes",
            "index_size_mb",
            "total_size_bytes",
            "total_size_kb",
            "total_size_mb",
            "total_size_gb",
            "table_size_readable",
            "index_size_readable",
            "total_size_readable",
            "status_check",
        ]

        with raw_file.open("w", newline="", encoding="utf-8-sig") as file:
            writer = csv.DictWriter(file, fieldnames=raw_fields)
            writer.writeheader()
            writer.writerows(all_records)

        # ----------------------------------------------------
        # SAVE SUMMARY CSV
        # ----------------------------------------------------

        summary_fields = [
            "dataset",
            "schema",
            "table_count",
            "total_estimated_rows",
            "total_live_rows_estimate",
            "total_table_size_bytes",
            "total_table_size_mb",
            "total_table_size_readable",
            "total_index_size_bytes",
            "total_index_size_mb",
            "total_index_size_readable",
            "total_size_bytes",
            "total_size_mb",
            "total_size_gb",
            "total_size_readable",
            "status",
        ]

        with summary_file.open("w", newline="", encoding="utf-8-sig") as file:
            writer = csv.DictWriter(file, fieldnames=summary_fields)
            writer.writeheader()
            writer.writerows(summaries)

        # ----------------------------------------------------
        # SAVE JSON REPORT
        # ----------------------------------------------------

        report = {
            "timestamp": timestamp,
            "system": "PostgreSQL",
            "database": DB_CONFIG["database"],
            "host": DB_CONFIG["host"],
            "port": DB_CONFIG["port"],
            "postgresql_version": version,
            "dataset_schemas": DATASET_SCHEMAS,
            "measurement_notes": {
                "relation_size": (
                    "Main relation storage size, excluding indexes and TOAST."
                ),
                "table_size": (
                    "Table storage including TOAST and auxiliary forks, "
                    "excluding indexes."
                ),
                "index_size": "Total storage occupied by table indexes.",
                "total_size": (
                    "Total relation storage including table, TOAST, "
                    "and indexes."
                ),
                "row_counts": (
                    "Estimated row counts from PostgreSQL statistics. "
                    "These are not exact COUNT(*) results."
                ),
                "scope": (
                    "All ordinary and partitioned tables in the three "
                    "configured GTFS schemas."
                ),
            },
            "total_tables_scanned": len(all_records),
            "summary": summaries,
            "missing_schemas": missing_schemas,
            "raw_tables": all_records,
        }

        with report_file.open("w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        # ----------------------------------------------------
        # FINAL OUTPUT
        # ----------------------------------------------------

        print("\n" + "=" * 80)
        print("POSTGRESQL STORAGE SUMMARY")
        print("=" * 80)

        for item in summaries:
            print(
                f"{item['dataset']:6} | "
                f"Tables: {item['table_count']:3} | "
                f"Estimated rows: {item['total_estimated_rows']:,} | "
                f"Table: {item['total_table_size_readable']} | "
                f"Indexes: {item['total_index_size_readable']} | "
                f"Total: {item['total_size_readable']}"
            )

        print("\n" + "=" * 80)
        print("STORAGE ANALYSIS COMPLETED")
        print("=" * 80)
        print(f"Tables scanned  : {len(all_records)}")
        print(f"Raw results     : {raw_file}")
        print(f"Summary results : {summary_file}")
        print(f"JSON report     : {report_file}")

        if missing_schemas:
            print("\nSchemas without tables:")
            for item in missing_schemas:
                print(f"- {item['schema']} ({item['dataset']})")

    finally:
        connection.close()


if __name__ == "__main__":
    main()
