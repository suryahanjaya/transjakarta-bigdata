import csv
import json
import os
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv
from elasticsearch import Elasticsearch


# ============================================================
# 1. CONFIGURATION
# ============================================================

SCRIPT_DIR = Path(__file__).resolve().parent
ELASTICSEARCH_DIR = SCRIPT_DIR

# Load .env from the same folder as this script.
ENV_PATH = ELASTICSEARCH_DIR / ".env"
if not ENV_PATH.exists():
    raise FileNotFoundError(f".env file not found: {ENV_PATH}")
load_dotenv(ENV_PATH)

ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL")
ELASTICSEARCH_API_KEY = os.getenv("ELASTICSEARCH_API_KEY")
ELASTICSEARCH_CA_CERT = os.getenv("ELASTICSEARCH_CA_CERT")

OUTPUT_DIR = (
    Path(__file__).resolve().parents[2]
    / "Benchmark"
    / "Elasticsearch"
)

# Index naming convention used by the ingestion workflow:
# tj_<table_name>_<scale>
DATASETS = {
    "Clean": "clean",
    "10x": "10x",
    "100x": "100x",
}

INDEX_PREFIX = "tj_"


# ============================================================
# 2. HELPERS
# ============================================================

def format_bytes(size):
    units = ["B", "KB", "MB", "GB", "TB"]
    value = float(size)

    for unit in units:
        if value < 1024 or unit == units[-1]:
            return f"{value:.2f} {unit}"
        value /= 1024

    return f"{value:.2f} TB"


def parse_bytes(value):
    """Parse Elasticsearch byte values such as '12345b'."""
    if value is None:
        return 0

    text = str(value).strip().lower()

    if not text or text in {"-", "null"}:
        return 0

    if text.endswith("b"):
        text = text[:-1]

    return int(float(text))


def parse_int(value):
    if value is None:
        return 0

    text = str(value).strip()

    if not text or text in {"-", "null"}:
        return 0

    return int(float(text))


def create_client():
    if not ELASTICSEARCH_URL:
        raise RuntimeError("ELASTICSEARCH_URL is missing from .env")

    if not ELASTICSEARCH_API_KEY:
        raise RuntimeError("ELASTICSEARCH_API_KEY is missing from .env")

    if not ELASTICSEARCH_CA_CERT:
        raise RuntimeError("ELASTICSEARCH_CA_CERT is missing from .env")

    ca_path = Path(ELASTICSEARCH_CA_CERT)
    if not ca_path.is_absolute():
        ca_path = ELASTICSEARCH_DIR / ca_path

    if not ca_path.exists():
        raise FileNotFoundError(
            f"Elasticsearch CA certificate not found: {ca_path}"
        )

    return Elasticsearch(
        ELASTICSEARCH_URL,
        api_key=ELASTICSEARCH_API_KEY,
        ca_certs=str(ca_path),
        request_timeout=120,
    )


# ============================================================
# 3. COLLECT INDEX STORAGE INFORMATION
# ============================================================

def collect_scale_indices(client, scale_label, suffix):
    """
    Collect all Elasticsearch indices matching:
        tj_*_<suffix>

    For example:
        tj_shapes_clean
        tj_stops_clean
        tj_trips_clean

    store.size is total allocated storage, including replicas.
    pri.store.size is primary-shard storage, excluding replicas.
    """

    pattern = f"{INDEX_PREFIX}*_{suffix}"

    response = client.cat.indices(
        index=pattern,
        format="json",
        bytes="b",
        h=[
            "health",
            "status",
            "index",
            "docs.count",
            "pri",
            "rep",
            "pri.store.size",
            "store.size",
        ],
        s="index",
    )

    records = []

    for item in response:
        index_name = item.get("index", "")

        primary_bytes = parse_bytes(item.get("pri.store.size"))
        total_bytes = parse_bytes(item.get("store.size"))
        docs_count = parse_int(item.get("docs.count"))
        primary_shards = parse_int(item.get("pri"))
        replica_shards = parse_int(item.get("rep"))

        records.append({
            "dataset": scale_label,
            "index": index_name,
            "health": item.get("health", ""),
            "status": item.get("status", ""),
            "documents": docs_count,
            "primary_shards": primary_shards,
            "replica_shards": replica_shards,
            "primary_size_bytes": primary_bytes,
            "primary_size_kb": round(primary_bytes / 1024, 3),
            "primary_size_mb": round(primary_bytes / (1024 ** 2), 6),
            "primary_size_gb": round(primary_bytes / (1024 ** 3), 9),
            "total_store_size_bytes": total_bytes,
            "total_store_size_kb": round(total_bytes / 1024, 3),
            "total_store_size_mb": round(total_bytes / (1024 ** 2), 6),
            "total_store_size_gb": round(total_bytes / (1024 ** 3), 9),
            "primary_size_readable": format_bytes(primary_bytes),
            "total_store_size_readable": format_bytes(total_bytes),
            "status_check": "FOUND",
        })

    return records


# ============================================================
# 4. BUILD DATASET SUMMARY
# ============================================================

def build_summary(dataset_label, records):
    index_count = len(records)

    total_documents = sum(row["documents"] for row in records)
    total_primary_bytes = sum(
        row["primary_size_bytes"] for row in records
    )
    total_store_bytes = sum(
        row["total_store_size_bytes"] for row in records
    )

    return {
        "dataset": dataset_label,
        "index_count": index_count,
        "total_documents": total_documents,
        "total_primary_size_bytes": total_primary_bytes,
        "total_primary_size_mb": round(
            total_primary_bytes / (1024 ** 2), 6
        ),
        "total_primary_size_gb": round(
            total_primary_bytes / (1024 ** 3), 9
        ),
        "total_primary_size_readable": format_bytes(
            total_primary_bytes
        ),
        "total_store_size_bytes": total_store_bytes,
        "total_store_size_mb": round(
            total_store_bytes / (1024 ** 2), 6
        ),
        "total_store_size_gb": round(
            total_store_bytes / (1024 ** 3), 9
        ),
        "total_store_size_readable": format_bytes(
            total_store_bytes
        ),
        "status": "FOUND" if index_count else "NO_MATCHING_INDEX",
    }


# ============================================================
# 5. MAIN
# ============================================================

def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    raw_file = OUTPUT_DIR / (
        f"elasticsearch_storage_raw_{timestamp}.csv"
    )
    summary_file = OUTPUT_DIR / (
        f"elasticsearch_storage_summary_{timestamp}.csv"
    )
    report_file = OUTPUT_DIR / (
        f"elasticsearch_storage_report_{timestamp}.json"
    )

    client = create_client()

    all_records = []
    summaries = []
    missing_datasets = []

    try:
        if not client.ping():
            raise RuntimeError(
                "Elasticsearch ping failed. Check service and connection."
            )

        info = client.info()

        print("=" * 80)
        print("ELASTICSEARCH STORAGE SIZE ANALYSIS")
        print("=" * 80)
        print(f"Cluster : {info.get('cluster_name', 'unknown')}")
        print(f"Version : {info.get('version', {}).get('number', 'unknown')}")
        print(f"Output  : {OUTPUT_DIR}")

        for dataset_label, suffix in DATASETS.items():
            print("\n" + "=" * 80)
            print(f"DATASET: {dataset_label.upper()}")
            print("=" * 80)

            records = collect_scale_indices(
                client,
                dataset_label,
                suffix,
            )

            if not records:
                missing_datasets.append({
                    "dataset": dataset_label,
                    "index_pattern": f"{INDEX_PREFIX}*_{suffix}",
                    "status": "NO_MATCHING_INDEX",
                })
                print(
                    f"No indices found for pattern "
                    f"{INDEX_PREFIX}*_{suffix}"
                )
                continue

            all_records.extend(records)

            summary = build_summary(dataset_label, records)
            summaries.append(summary)

            for row in records:
                print(
                    f"{row['index']} | "
                    f"Docs: {row['documents']:,} | "
                    f"Primary: {row['primary_size_readable']} | "
                    f"Store: {row['total_store_size_readable']}"
                )

            print("-" * 80)
            print(f"Indices found : {summary['index_count']}")
            print(f"Documents     : {summary['total_documents']:,}")
            print(
                f"Primary size  : "
                f"{summary['total_primary_size_readable']}"
            )
            print(
                f"Total store   : "
                f"{summary['total_store_size_readable']}"
            )

        # ----------------------------------------------------
        # SAVE RAW CSV
        # ----------------------------------------------------

        raw_fields = [
            "dataset",
            "index",
            "health",
            "status",
            "documents",
            "primary_shards",
            "replica_shards",
            "primary_size_bytes",
            "primary_size_kb",
            "primary_size_mb",
            "primary_size_gb",
            "total_store_size_bytes",
            "total_store_size_kb",
            "total_store_size_mb",
            "total_store_size_gb",
            "primary_size_readable",
            "total_store_size_readable",
            "status_check",
        ]

        with raw_file.open(
            "w",
            newline="",
            encoding="utf-8",
        ) as file:
            writer = csv.DictWriter(
                file,
                fieldnames=raw_fields,
            )
            writer.writeheader()
            writer.writerows(all_records)

        # ----------------------------------------------------
        # SAVE SUMMARY CSV
        # ----------------------------------------------------

        summary_fields = [
            "dataset",
            "index_count",
            "total_documents",
            "total_primary_size_bytes",
            "total_primary_size_mb",
            "total_primary_size_gb",
            "total_primary_size_readable",
            "total_store_size_bytes",
            "total_store_size_mb",
            "total_store_size_gb",
            "total_store_size_readable",
            "status",
        ]

        with summary_file.open(
            "w",
            newline="",
            encoding="utf-8",
        ) as file:
            writer = csv.DictWriter(
                file,
                fieldnames=summary_fields,
            )
            writer.writeheader()
            writer.writerows(summaries)

        # ----------------------------------------------------
        # SAVE JSON REPORT
        # ----------------------------------------------------

        report = {
            "timestamp": timestamp,
            "system": "Elasticsearch",
            "cluster_name": info.get("cluster_name"),
            "elasticsearch_version": info.get("version", {}).get("number"),
            "index_prefix": INDEX_PREFIX,
            "dataset_patterns": {
                label: f"{INDEX_PREFIX}*_{suffix}"
                for label, suffix in DATASETS.items()
            },
            "measurement_notes": {
                "primary_size": (
                    "Storage occupied by primary shards, excluding replicas."
                ),
                "total_store_size": (
                    "Storage occupied by primary and allocated replica shards."
                ),
                "scope": (
                    "All matching indices following the tj_<table>_<scale> "
                    "naming convention."
                ),
            },
            "total_indices_scanned": len(all_records),
            "summary": summaries,
            "missing_datasets": missing_datasets,
            "raw_indices": all_records,
        }

        with report_file.open("w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        # ----------------------------------------------------
        # FINAL OUTPUT
        # ----------------------------------------------------

        print("\n" + "=" * 80)
        print("ELASTICSEARCH STORAGE SUMMARY")
        print("=" * 80)

        for item in summaries:
            print(
                f"{item['dataset']:6} | "
                f"Indices: {item['index_count']:3} | "
                f"Documents: {item['total_documents']:,} | "
                f"Primary: {item['total_primary_size_readable']} | "
                f"Store: {item['total_store_size_readable']}"
            )

        print("\n" + "=" * 80)
        print("STORAGE ANALYSIS COMPLETED")
        print("=" * 80)
        print(f"Indices scanned : {len(all_records)}")
        print(f"Raw results     : {raw_file}")
        print(f"Summary results : {summary_file}")
        print(f"JSON report     : {report_file}")

        if missing_datasets:
            print("\nDatasets without matching indices:")
            for item in missing_datasets:
                print(
                    f"- {item['dataset']}: {item['index_pattern']}"
                )

    finally:
        client.close()


if __name__ == "__main__":
    main()
