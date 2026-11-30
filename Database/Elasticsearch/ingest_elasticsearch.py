
import csv
import os
import json
import time
from pathlib import Path
from datetime import datetime

from dotenv import load_dotenv
from elasticsearch import Elasticsearch
from elasticsearch.helpers import streaming_bulk


# ============================================================
# CONFIGURATION
# ============================================================

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parents[1]

load_dotenv(SCRIPT_DIR / ".env")

ES_URL = os.getenv("ELASTICSEARCH_URL")
ES_API_KEY = os.getenv("ELASTICSEARCH_API_KEY")
ES_CA_CERT = os.getenv("ELASTICSEARCH_CA_CERT")

BATCH_SIZE = 2000
MAX_CHUNK_BYTES = 10 * 1024 * 1024

EXPECTED_FILES = 13
REFRESH_TIMEOUT = 30

DATASETS = {
    "clean": PROJECT_DIR / "Data/4_Clean/gtfs_clean/csv",
    "10x": PROJECT_DIR / "Data/5_Expansion/10x/csv",
    "100x": PROJECT_DIR / "Data/5_Expansion/100x/csv",
}


# ============================================================
# FIELD TYPES
# ============================================================

IDENTIFIER_FIELDS = {
    "shape_id",
    "stop_id",
    "route_id",
    "trip_id",
    "agency_id",
    "service_id",
    "fare_id",
    "from_stop_id",
    "to_stop_id",
    "parent_station",
    "zone_id",
    "ticketing_deep_link_id",
    "ticketing_identifier_id",
    "agency_phone",
}

INTEGER_FIELDS = {
    "shape_pt_sequence",
    "stop_sequence",
    "route_type",
    "direction_id",
    "wheelchair_accessible",
    "bikes_allowed",
    "pickup_type",
    "drop_off_type",
    "continuous_pickup",
    "continuous_drop_off",
    "exact_times",
    "headway_secs",
    "transfer_count",
    "min_transfer_time",
    "transfer_type",
    "payment_method",
    "transfer_duration",
    "route_sort_order",
    "timepoint",
    "location_type",
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
}

DOUBLE_FIELDS = {
    "shape_pt_lat",
    "shape_pt_lon",
    "shape_dist_traveled",
    "stop_lat",
    "stop_lon",
    "price",
    "latitude",
    "longitude",
}

KEYWORD_FIELDS = {
    "start_date",
    "end_date",
    "arrival_time",
    "departure_time",
    "route_color",
    "route_text_color",
    "agency_timezone",
    "agency_lang",
    "agency_url",
    "stop_timezone",
    "stop_code",
}


# ============================================================
# CONNECTION
# ============================================================

if not all([ES_URL, ES_API_KEY, ES_CA_CERT]):
    raise ValueError(
        "Konfigurasi Elasticsearch pada .env belum lengkap."
    )

ca_path = Path(ES_CA_CERT)

if not ca_path.is_absolute():
    ca_path = SCRIPT_DIR / ca_path

if not ca_path.exists():
    raise FileNotFoundError(
        f"CA certificate tidak ditemukan: {ca_path}"
    )

client = Elasticsearch(
    ES_URL,
    api_key=ES_API_KEY,
    ca_certs=str(ca_path),
    request_timeout=120,
)

# Client khusus untuk Bulk API
bulk_client = client.options(request_timeout=120)

info = client.info()

print("=" * 70)
print("ELASTICSEARCH CONNECTION SUCCESS")
print("Cluster:", info["cluster_name"])
print("Version:", info["version"]["number"])
print("=" * 70)


# ============================================================
# FIELD MAPPING
# ============================================================

def get_field_type(field):

    field = field.lower()

    if field in IDENTIFIER_FIELDS or field.endswith("_id"):
        return "keyword"

    if field in INTEGER_FIELDS:
        return "integer"

    if field in DOUBLE_FIELDS:
        return "double"

    if field in KEYWORD_FIELDS:
        return "keyword"

    return "auto"


def build_mapping(headers):

    properties = {}

    for field in headers:

        field_type = get_field_type(field)

        if field_type != "auto":
            properties[field] = {
                "type": field_type
            }

    return {
        "properties": properties
    }


# ============================================================
# DATA CONVERSION
# ============================================================

def convert_value(field, value):

    if value is None or value.strip() == "":
        return None

    field_type = get_field_type(field)

    try:

        if field_type == "integer":

            numeric_value = float(value)

            if not numeric_value.is_integer():
                raise ValueError(
                    f"Nilai bukan integer: {value}"
                )

            return int(numeric_value)

        if field_type == "double":
            return float(value)

        return value

    except (ValueError, TypeError) as error:

        raise ValueError(
            f"Konversi gagal pada kolom '{field}', "
            f"nilai '{value}': {error}"
        )


# ============================================================
# CSV UTILITIES
# ============================================================

def read_headers(file_path):

    with open(
        file_path,
        mode="r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)
        headers = next(reader, None)

        if not headers:
            raise ValueError(
                f"CSV kosong atau tidak memiliki header: {file_path}"
            )

        if len(headers) != len(set(headers)):
            raise ValueError(
                f"Header duplikat ditemukan: {file_path}"
            )

        return headers


def count_csv_rows(file_path):

    total = 0

    with open(
        file_path,
        mode="r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)
        next(reader, None)

        for _ in reader:
            total += 1

    return total


# ============================================================
# CSV ACTION GENERATOR
# ============================================================

def generate_actions(
    file_path,
    index_name,
    headers,
    counter
):

    with open(
        file_path,
        mode="r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        if reader.fieldnames != headers:
            raise ValueError(
                f"Header CSV berubah: {file_path}"
            )

        for row in reader:

            document = {
                field: convert_value(field, value)
                for field, value in row.items()
            }

            counter[0] += 1

            yield {
                "_index": index_name,
                "_source": document,
            }


# ============================================================
# WAIT FOR AUTOMATIC REFRESH
# ============================================================

def wait_for_document_count(
    index_name,
    expected_count
):

    start = time.perf_counter()

    while time.perf_counter() - start < REFRESH_TIMEOUT:

        actual_count = client.count(
            index=index_name
        )["count"]

        if actual_count == expected_count:
            return actual_count

        time.sleep(1)

    return client.count(
        index=index_name
    )["count"]


# ============================================================
# INDEX VALIDATION
# ============================================================

def validate_existing_index(
    index_name,
    expected_count
):

    actual_count = client.count(
        index=index_name
    )["count"]

    if actual_count == expected_count:

        print(
            f"SKIP: {index_name} sudah lengkap "
            f"({actual_count:,} dokumen)."
        )

        return "SKIPPED"

    if actual_count == 0:

        print(
            f"RESUME: {index_name} kosong. "
            "Melanjutkan ingestion."
        )

        return "EMPTY"

    raise RuntimeError(
        f"Index {index_name} tidak lengkap. "
        f"Expected: {expected_count:,}, "
        f"Actual: {actual_count:,}. "
        "Hapus indeks yang tidak lengkap menggunakan "
        "akun administrator, kemudian jalankan ulang."
    )


# ============================================================
# INGESTION PROCESS
# ============================================================

results = []

overall_start = time.perf_counter()

for scale, folder in DATASETS.items():

    print("\n" + "=" * 70)
    print(f"DATASET SCALE: {scale.upper()}")
    print("=" * 70)

    if not folder.exists():
        raise FileNotFoundError(
            f"Folder dataset tidak ditemukan: {folder}"
        )

    csv_files = sorted(folder.glob("*.csv"))

    if len(csv_files) != EXPECTED_FILES:
        raise RuntimeError(
            f"{scale}: ditemukan {len(csv_files)} CSV, "
            f"seharusnya {EXPECTED_FILES}."
        )

    for file_path in csv_files:

        table_name = file_path.stem.lower()
        index_name = f"tj_{table_name}_{scale}"

        print("\n" + "-" * 70)
        print("Processing:", file_path.name)
        print("Index:", index_name)

        file_size_mb = (
            file_path.stat().st_size / (1024 * 1024)
        )

        headers = read_headers(file_path)

        # Count source rows for validation
        expected_count = count_csv_rows(file_path)

        print("Expected documents:", f"{expected_count:,}")
        print("File size:", f"{file_size_mb:.2f} MB")

        # ----------------------------------------------------
        # CHECK EXISTING INDEX
        # ----------------------------------------------------

        index_exists = client.indices.exists(
            index=index_name
        )

        if index_exists:

            existing_status = validate_existing_index(
                index_name,
                expected_count
            )

            if existing_status == "SKIPPED":

                results.append({
                    "scale": scale,
                    "table": table_name,
                    "index": index_name,
                    "expected_documents": expected_count,
                    "indexed_documents": 0,
                    "actual_documents": expected_count,
                    "failed_documents": 0,
                    "file_size_mb": round(file_size_mb, 2),
                    "ingestion_seconds": 0,
                    "status": "SKIPPED_VALIDATED",
                })

                continue

        else:

            client.indices.create(
                index=index_name,
                settings={
                    "number_of_shards": 1,
                    "number_of_replicas": 0,
                },
                mappings=build_mapping(headers),
            )

            print("Index created successfully.")

        # ----------------------------------------------------
        # BULK INGESTION
        # ----------------------------------------------------

        success_count = 0
        error_count = 0
        error_samples = []

        counter = [0]

        start_time = time.perf_counter()

        actions = generate_actions(
            file_path,
            index_name,
            headers,
            counter,
        )

        for success, item in streaming_bulk(
            client=bulk_client,
            actions=actions,
            chunk_size=BATCH_SIZE,
            max_chunk_bytes=MAX_CHUNK_BYTES,
            raise_on_error=False,
            raise_on_exception=True,
        ):

            if success:

                success_count += 1

            else:

                error_count += 1

                if len(error_samples) < 5:
                    error_samples.append(item)

            total_processed = (
                success_count + error_count
            )

            if (
                total_processed > 0
                and total_processed % 100000 == 0
            ):

                print(
                    f"Processed: {total_processed:,} documents"
                )

        ingestion_seconds = (
            time.perf_counter() - start_time
        )

        # ----------------------------------------------------
        # VALIDATION
        # ----------------------------------------------------

        actual_count = wait_for_document_count(
            index_name,
            success_count
        )

        status = (
            "SUCCESS"
            if (
                error_count == 0
                and counter[0] == expected_count
                and success_count == expected_count
                and actual_count == expected_count
            )
            else "FAILED"
        )

        result = {
            "scale": scale,
            "table": table_name,
            "index": index_name,
            "file": str(file_path),
            "expected_documents": expected_count,
            "processed_documents": counter[0],
            "indexed_documents": success_count,
            "failed_documents": error_count,
            "actual_documents": actual_count,
            "file_size_mb": round(file_size_mb, 2),
            "ingestion_seconds": round(
                ingestion_seconds, 3
            ),
            "status": status,
        }

        results.append(result)

        print("\nINGESTION RESULT")
        print(json.dumps(result, indent=4))

        if error_samples:

            print("\nERROR SAMPLES")

            print(
                json.dumps(
                    error_samples,
                    indent=4,
                    default=str
                )
            )

        if status != "SUCCESS":

            raise RuntimeError(
                f"Ingestion gagal pada {index_name}. "
                "Periksa error sebelum melanjutkan."
            )


# ============================================================
# SAVE INGESTION REPORT
# ============================================================

overall_seconds = (
    time.perf_counter() - overall_start
)

timestamp = datetime.now().strftime(
    "%Y%m%d_%H%M%S"
)

report_path = (
    SCRIPT_DIR /
    f"ingestion_report_{timestamp}.json"
)

report = {
    "timestamp": timestamp,
    "total_files": len(results),
    "successful_files": sum(
        r["status"] == "SUCCESS"
        for r in results
    ),
    "skipped_validated_files": sum(
        r["status"] == "SKIPPED_VALIDATED"
        for r in results
    ),
    "failed_files": sum(
        r["status"] == "FAILED"
        for r in results
    ),
    "total_ingestion_seconds": round(
        overall_seconds, 3
    ),
    "results": results,
}

with open(
    report_path,
    "w",
    encoding="utf-8"
) as file:

    json.dump(
        report,
        file,
        indent=4
    )


# ============================================================
# FINAL SUMMARY
# ============================================================

print("\n" + "=" * 70)
print("ELASTICSEARCH INGESTION SUMMARY")
print("=" * 70)

print("Total CSV:", len(results))
print("Newly ingested:", report["successful_files"])
print("Previously validated:", report["skipped_validated_files"])
print("Failed:", report["failed_files"])

print(
    "Total execution time:",
    round(overall_seconds, 3),
    "seconds"
)

print("\nINDEX DETAILS")

for result in results:

    print(
        f"{result['index']:<35}"
        f"{result['actual_documents']:>15,} documents"
        f"  {result['status']}"
    )

print("\nReport saved to:")
print(report_path)

if (
    len(results) == EXPECTED_FILES * len(DATASETS)
    and report["failed_files"] == 0
):

    print("\nALL 39 CSV FILES VALIDATED SUCCESSFULLY.")

else:

    print("\nINGESTION INCOMPLETE. CHECK THE REPORT.")
