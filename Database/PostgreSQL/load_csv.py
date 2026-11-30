#!/usr/bin/env python
"""
Load TransJakarta GTFS CSV files into PostgreSQL schemas.

Default source layout:
  Data/4_Clean/gtfs_clean/csv
  Data/5_Expansion/10x/csv
  Data/5_Expansion/100x/csv

The script refuses to load into a schema that already contains rows.
Each dataset is loaded in one transaction. CSV source files are never modified.
"""

import argparse
import csv
import getpass
import os
import sys
import time
import tempfile
from pathlib import Path

import psycopg2
from psycopg2 import sql


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATASETS = {
    "clean": {
        "schema": "gtfs_clean",
        "directory": PROJECT_ROOT / "Data" / "4_Clean" / "gtfs_clean" / "csv",
    },
    "10x": {
        "schema": "gtfs_10x",
        "directory": PROJECT_ROOT / "Data" / "5_Expansion" / "10x" / "csv",
    },
    "100x": {
        "schema": "gtfs_100x",
        "directory": PROJECT_ROOT / "Data" / "5_Expansion" / "100x" / "csv",
    },
}

# CSV file -> destination table and expected CSV columns, in source order.
CSV_TABLES = {
    "ticketing_deep_links.csv": (
        "ticketing_deep_links",
        ["ticketing_deep_link_id", "web_url", "android_intent_uri", "ios_universal_link_url"],
    ),
    "agency.csv": (
        "agency",
        ["agency_id", "agency_name", "agency_url", "agency_timezone",
         "agency_lang", "agency_phone", "agency_email", "ticketing_deep_link_id"],
    ),
    "calendar.csv": (
        "calendar",
        ["service_id", "monday", "tuesday", "wednesday", "thursday",
         "friday", "saturday", "sunday", "start_date", "end_date"],
    ),
    "fare_attributes.csv": (
        "fare_attributes",
        ["fare_id", "price", "currency_type", "payment_method",
         "transfers", "agency_id", "transfer_duration"],
    ),
    "routes.csv": (
        "routes",
        ["route_id", "agency_id", "route_short_name", "route_long_name",
         "route_desc", "route_type", "route_url", "route_color",
         "route_text_color", "route_sort_order", "ticketing_deep_link_id"],
    ),
    "stops.csv": (
        "stops",
        ["stop_id", "stop_code", "stop_name", "stop_desc", "stop_lat",
         "stop_lon", "zone_id", "stop_url", "location_type", "parent_station",
         "stop_timezone", "wheelchair_boarding", "platform_code"],
    ),
    "trips.csv": (
        "trips",
        ["trip_id", "route_id", "service_id", "trip_headsign", "trip_short_name",
         "direction_id", "block_id", "shape_id", "wheelchair_accessible",
         "bikes_allowed", "ticketing_trip_id", "ticketing_type"],
    ),
    "stop_times.csv": (
        "stop_times",
        ["trip_id", "stop_sequence", "stop_id", "arrival_time", "departure_time",
         "stop_headsign", "pickup_type", "drop_off_type", "continuous_pickup",
         "continuous_drop_off", "shape_dist_traveled", "timepoint", "ticketing_type"],
    ),
    "frequencies.csv": (
        "frequencies",
        ["trip_id", "start_time", "end_time", "headway_secs", "exact_times"],
    ),
    "fare_rules.csv": (
        "fare_rules",
        ["fare_id", "route_id", "origin_id", "destination_id", "contains_id"],
    ),
    "transfers.csv": (
        "transfers",
        ["from_stop_id", "to_stop_id", "transfer_type", "min_transfer_time"],
    ),
}

LOAD_ORDER = [
    "ticketing_deep_links.csv",
    "agency.csv",
    "calendar.csv",
    "fare_attributes.csv",
    "routes.csv",
    "stops.csv",
    "stop_times.csv",
    "frequencies.csv",
    "fare_rules.csv",
    "transfers.csv",
]


def validate_csv_header(path: Path, expected_columns):
    if not path.is_file():
        raise FileNotFoundError(f"CSV file not found: {path}")

    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        actual = next(reader, None)

    if actual != expected_columns:
        raise ValueError(
            f"Header mismatch in {path.name}\n"
            f"Expected: {expected_columns}\n"
            f"Actual:   {actual}"
        )


def copy_csv(cursor, schema, table, path, columns):
    validate_csv_header(path, columns)

    # Read target integer column types. Some source CSVs contain integer values
    # formatted as decimals (for example, "1.0"). PostgreSQL SMALLINT/INTEGER
    # COPY rejects those strings, so normalize only integral numeric values in
    # a temporary copy. Original CSV files remain unchanged.
    cursor.execute(
        """
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        """,
        (schema, table),
    )
    integer_columns = {
        name for name, data_type in cursor.fetchall()
        if data_type in ("smallint", "integer", "bigint")
    }
    column_positions = {
        index for index, name in enumerate(columns) if name in integer_columns
    }

    copy_sql = sql.SQL(
        "COPY {}.{} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE, ENCODING 'UTF8')"
    ).format(
        sql.Identifier(schema),
        sql.Identifier(table),
        sql.SQL(", ").join(sql.Identifier(column) for column in columns),
    )

    # Stream to disk instead of buffering large CSVs in memory.
    with tempfile.NamedTemporaryFile(
        mode="w+", encoding="utf-8", newline="", suffix=".csv", delete=True
    ) as normalized:
        with path.open("r", encoding="utf-8-sig", newline="") as source:
            reader = csv.reader(source)
            writer = csv.writer(normalized, lineterminator="\n")
            header = next(reader)
            writer.writerow(header)

            for row in reader:
                for index in column_positions:
                    if index < len(row) and row[index].strip():
                        value = row[index].strip()
                        try:
                            number = float(value)
                            if number.is_integer():
                                row[index] = str(int(number))
                        except ValueError:
                            pass
                writer.writerow(row)

        normalized.flush()
        normalized.seek(0)
        cursor.copy_expert(copy_sql.as_string(cursor), normalized)


def assert_schema_empty(cursor, schema):
    cursor.execute(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = %s
          AND table_type = 'BASE TABLE'
        ORDER BY table_name
        """,
        (schema,),
    )
    tables = [row[0] for row in cursor.fetchall()]
    if len(tables) != 15:
        raise RuntimeError(
            f"Schema {schema} contains {len(tables)} tables, expected 15. "
            "Check the DDL before loading."
        )

    nonempty = []
    for table in tables:
        cursor.execute(
            sql.SQL("SELECT EXISTS (SELECT 1 FROM {}.{} LIMIT 1)").format(
                sql.Identifier(schema), sql.Identifier(table)
            )
        )
        if cursor.fetchone()[0]:
            nonempty.append(table)

    if nonempty:
        raise RuntimeError(
            f"Schema {schema} is not empty. Existing rows found in: "
            f"{', '.join(nonempty)}. No data was loaded into this schema. "
            "Do not rerun blindly; inspect the existing rows first."
        )


def load_shapes(cursor, schema, directory):
    path = directory / "shapes.csv"
    columns = [
        "shape_id", "shape_pt_sequence", "shape_pt_lat",
        "shape_pt_lon", "shape_dist_traveled",
    ]
    validate_csv_header(path, columns)

    # Stage the large CSV once, then derive its unique shape IDs and point rows.
    cursor.execute(
        """
        CREATE TEMP TABLE stage_shapes (
            shape_id TEXT,
            shape_pt_sequence NUMERIC,
            shape_pt_lat DOUBLE PRECISION,
            shape_pt_lon DOUBLE PRECISION,
            shape_dist_traveled DOUBLE PRECISION
        ) ON COMMIT DROP
        """
    )
    copy_sql = """
        COPY stage_shapes (
            shape_id, shape_pt_sequence, shape_pt_lat,
            shape_pt_lon, shape_dist_traveled
        )
        FROM STDIN WITH (FORMAT CSV, HEADER TRUE, ENCODING 'UTF8')
    """
    print(f"  Copying shapes.csv ({path.stat().st_size / (1024 * 1024):,.1f} MB) to PostgreSQL staging...", flush=True)
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        cursor.copy_expert(copy_sql, handle)
    print("  shapes.csv staging complete. Building shapes_master...", flush=True)

    cursor.execute(
        sql.SQL("INSERT INTO {}.shapes_master (shape_id) "
                "SELECT DISTINCT shape_id FROM stage_shapes "
                "WHERE shape_id IS NOT NULL").format(sql.Identifier(schema))
    )
    master_count = cursor.rowcount
    print(f"  shapes_master complete ({master_count:,} rows). Loading shape points...", flush=True)

    cursor.execute(
        sql.SQL(
            "INSERT INTO {}.shapes_points "
            "(shape_id, shape_pt_sequence, shape_pt_lat, shape_pt_lon, shape_dist_traveled) "
            "SELECT shape_id, shape_pt_sequence, shape_pt_lat, shape_pt_lon, shape_dist_traveled "
            "FROM stage_shapes"
        ).format(sql.Identifier(schema))
    )
    points_count = cursor.rowcount

    return {"shapes_master": master_count, "shapes_points": points_count}


def load_ticketing_identifiers(cursor, schema, directory):
    path = directory / "ticketing_identifiers.csv"
    columns = ["ticketing_stop_id", "stop_id", "agency_id"]
    validate_csv_header(path, columns)

    copy_csv(cursor, schema, "ticketing_identifiers_raw", path, columns)

    # Deduplicate by the table's composite primary key. If duplicate key pairs
    # have multiple agency values, choose the lexicographically first value.
    cursor.execute(
        sql.SQL(
            """
            INSERT INTO {}.ticketing_identifiers
                (ticketing_stop_id, stop_id, agency_id)
            SELECT DISTINCT ON (ticketing_stop_id, stop_id)
                ticketing_stop_id, stop_id, agency_id
            FROM {}.ticketing_identifiers_raw
            WHERE ticketing_stop_id IS NOT NULL AND stop_id IS NOT NULL
            ORDER BY ticketing_stop_id, stop_id, agency_id NULLS LAST
            """
        ).format(sql.Identifier(schema), sql.Identifier(schema))
    )
    return {
        "ticketing_identifiers_raw": None,
        "ticketing_identifiers": cursor.rowcount,
    }


def load_dataset(connection, dataset_key):
    config = DATASETS[dataset_key]
    schema = config["schema"]
    directory = config["directory"]

    if not directory.is_dir():
        raise FileNotFoundError(f"Dataset directory not found: {directory}")

    print(f"\n=== Loading {dataset_key} -> schema {schema} ===")
    print(f"Source: {directory}")

    started = time.perf_counter()
    counts = {}

    try:
        with connection:
            with connection.cursor() as cursor:
                assert_schema_empty(cursor, schema)

                # Load parent/reference tables first to satisfy foreign keys.
                # shapes_master must exist before trips because trips.shape_id
                # references shapes_master(shape_id).
                before_shapes = [
                    "ticketing_deep_links.csv",
                    "agency.csv",
                    "calendar.csv",
                    "fare_attributes.csv",
                    "routes.csv",
                    "stops.csv",
                ]
                after_shapes = [
                    "trips.csv",
                    "stop_times.csv",
                    "frequencies.csv",
                    "fare_rules.csv",
                    "transfers.csv",
                ]

                for filename in before_shapes:
                    table, columns = CSV_TABLES[filename]
                    path = directory / filename
                    copy_csv(cursor, schema, table, path, columns)
                    cursor.execute(
                        sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                            sql.Identifier(schema), sql.Identifier(table)
                        )
                    )
                    counts[table] = cursor.fetchone()[0]
                    print(f"Loaded {schema}.{table}: {counts[table]:,} rows")

                shape_counts = load_shapes(cursor, schema, directory)
                counts.update(shape_counts)
                print(f"Loaded {schema}.shapes_master: {shape_counts['shapes_master']:,} rows")
                print(f"Loaded {schema}.shapes_points: {shape_counts['shapes_points']:,} rows")

                for filename in after_shapes:
                    table, columns = CSV_TABLES[filename]
                    path = directory / filename
                    copy_csv(cursor, schema, table, path, columns)
                    cursor.execute(
                        sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                            sql.Identifier(schema), sql.Identifier(table)
                        )
                    )
                    counts[table] = cursor.fetchone()[0]
                    print(f"Loaded {schema}.{table}: {counts[table]:,} rows")

                ticket_counts = load_ticketing_identifiers(cursor, schema, directory)
                cursor.execute(
                    sql.SQL("SELECT COUNT(*) FROM {}.ticketing_identifiers_raw").format(
                        sql.Identifier(schema)
                    )
                )
                ticket_counts["ticketing_identifiers_raw"] = cursor.fetchone()[0]
                counts.update(ticket_counts)
                print(
                    f"Loaded {schema}.ticketing_identifiers_raw: "
                    f"{ticket_counts['ticketing_identifiers_raw']:,} rows"
                )
                print(
                    f"Loaded {schema}.ticketing_identifiers: "
                    f"{ticket_counts['ticketing_identifiers']:,} rows"
                )

                # Confirm all 15 target tables have been loaded and report counts.
                cursor.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = %s AND table_type = 'BASE TABLE'
                    ORDER BY table_name
                    """,
                    (schema,),
                )
                table_names = [row[0] for row in cursor.fetchall()]
                for table in table_names:
                    cursor.execute(
                        sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                            sql.Identifier(schema), sql.Identifier(table)
                        )
                    )
                    counts[table] = cursor.fetchone()[0]

        elapsed = time.perf_counter() - started
        print(f"COMMITTED {schema} in {elapsed:.2f} seconds")
        print("Final row counts:")
        for table in sorted(counts):
            print(f"  {table}: {counts[table]:,}")
        return True

    except Exception:
        connection.rollback()
        print(
            f"FAILED {schema}. Transaction rolled back for this dataset.",
            file=sys.stderr,
        )
        raise


def main():
    parser = argparse.ArgumentParser(
        description="Bulk-load TransJakarta CSV datasets into PostgreSQL."
    )
    parser.add_argument(
        "--dataset",
        choices=["clean", "10x", "100x", "all"],
        default="all",
        help="Dataset to load. Default: all (clean, 10x, 100x).",
    )
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=5432)
    parser.add_argument("--database", default="transjakarta")
    parser.add_argument("--user", default="postgres")
    args = parser.parse_args()

    password = os.environ.get("PGPASSWORD")
    if password is None:
        password = getpass.getpass(f"Password for PostgreSQL user {args.user}: ")

    connection = psycopg2.connect(
        host=args.host,
        port=args.port,
        dbname=args.database,
        user=args.user,
        password=password,
    )
    connection.autocommit = False

    selected = ["clean", "10x", "100x"] if args.dataset == "all" else [args.dataset]

    try:
        for key in selected:
            load_dataset(connection, key)
    finally:
        connection.close()

    print("\nAll selected datasets loaded successfully.")


if __name__ == "__main__":
    main()
