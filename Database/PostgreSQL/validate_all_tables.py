
import psycopg2
import csv
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT = PROJECT_ROOT / "Data" / "5_Expansion" / "results"
OUTPUT.mkdir(parents=True, exist_ok=True)

SCHEMAS = ["gtfs_clean", "gtfs_10x", "gtfs_100x"]

conn = psycopg2.connect(
    host="localhost",
    port=5432,
    database="transjakarta",
    user="postgres",
    password=input("Password PostgreSQL: ")
)

results = []

try:
    with conn.cursor() as cur:
        for schema in SCHEMAS:
            cur.execute("""
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = %s
                  AND table_type = 'BASE TABLE'
                ORDER BY table_name
            """, (schema,))

            tables = [row[0] for row in cur.fetchall()]

            for table in tables:
                cur.execute(
                    f'SELECT COUNT(*) FROM "{schema}"."{table}"'
                )
                count = cur.fetchone()[0]

                results.append({
                    "schema": schema,
                    "table": table,
                    "total_rows": count
                })

                print(f"{schema}.{table}: {count:,} rows")

    output_file = OUTPUT / "postgresql_row_validation.csv"

    with output_file.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["schema", "table", "total_rows"]
        )
        writer.writeheader()
        writer.writerows(results)

    print("\nValidation completed.")
    print(f"Tables checked: {len(results)}")
    print(f"Report: {output_file}")

finally:
    conn.close()
