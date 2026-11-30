
import os
import csv
import json
from datetime import datetime
from dotenv import load_dotenv
from elasticsearch import Elasticsearch

# ==========================================
# 1. CONFIGURATION
# ==========================================

load_dotenv()

client = Elasticsearch(
    os.getenv("ELASTICSEARCH_URL"),
    api_key=os.getenv("ELASTICSEARCH_API_KEY"),
    ca_certs=os.getenv("ELASTICSEARCH_CA_CERT")
)

DATASETS = {
    "Clean": {
        "index": "tj_shapes_clean",
        "expected_count": 244302,
        "expected_filter": 147599
    },
    "10x": {
        "index": "tj_shapes_10x",
        "expected_count": 2443020,
        "expected_filter": 1475990
    },
    "100x": {
        "index": "tj_shapes_100x",
        "expected_count": 25407408,
        "expected_filter": 15350296
    }
}

results = []

# ==========================================
# 2. VALIDATION FUNCTIONS
# ==========================================

def validate_document_count(index, expected):
    response = client.count(index=index)
    actual = response["count"]

    return {
        "actual": actual,
        "expected": expected,
        "status": "PASS" if actual == expected else "FAIL"
    }


def validate_count_query(index, expected):
    response = client.count(
        index=index,
        query={
            "match_all": {}
        }
    )

    actual = response["count"]

    return {
        "actual": actual,
        "expected": expected,
        "status": "PASS" if actual == expected else "FAIL"
    }


def validate_filter_query(index, expected):
    response = client.count(
        index=index,
        query={
            "range": {
                "shape_pt_lat": {
                    "lt": -6.2
                }
            }
        }
    )

    actual = response["count"]

    return {
        "actual": actual,
        "expected": expected,
        "status": "PASS" if actual == expected else "FAIL"
    }


# ==========================================
# 3. RUN VALIDATION
# ==========================================

print("=" * 65)
print("ELASTICSEARCH DATA VALIDATION")
print("=" * 65)

for scale, config in DATASETS.items():

    index = config["index"]

    print(f"\nDATASET: {scale.upper()}")
    print(f"INDEX  : {index}")
    print("-" * 65)

    # A. Document count validation
    document_result = validate_document_count(
        index,
        config["expected_count"]
    )

    # B. COUNT query validation
    count_result = validate_count_query(
        index,
        config["expected_count"]
    )

    # C. FILTER query validation
    filter_result = validate_filter_query(
        index,
        config["expected_filter"]
    )

    checks = [
        ("DOCUMENT_COUNT", document_result),
        ("COUNT", count_result),
        ("FILTER", filter_result)
    ]

    for query_name, result in checks:

        status = result["status"]

        print(f"{query_name}")
        print(f"  PostgreSQL    : {result['expected']:,}")
        print(f"  Elasticsearch : {result['actual']:,}")
        print(f"  Status        : {status}")

        results.append({
            "dataset": scale,
            "index": index,
            "validation": query_name,
            "postgresql_result": result["expected"],
            "elasticsearch_result": result["actual"],
            "status": status
        })


# ==========================================
# 4. SUMMARY
# ==========================================

total_tests = len(results)
passed_tests = sum(
    1 for result in results
    if result["status"] == "PASS"
)

failed_tests = total_tests - passed_tests

print("\n" + "=" * 65)
print("VALIDATION SUMMARY")
print("=" * 65)

print(f"Total Tests : {total_tests}")
print(f"Passed      : {passed_tests}")
print(f"Failed      : {failed_tests}")

if failed_tests == 0:
    print("FINAL STATUS: ALL VALIDATIONS PASSED")
else:
    print("FINAL STATUS: VALIDATION FAILED")


# ==========================================
# 5. SAVE REPORT
# ==========================================

timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

csv_filename = f"validation_report_{timestamp}.csv"
json_filename = f"validation_report_{timestamp}.json"

with open(csv_filename, "w", newline="", encoding="utf-8") as file:
    writer = csv.DictWriter(
        file,
        fieldnames=[
            "dataset",
            "index",
            "validation",
            "postgresql_result",
            "elasticsearch_result",
            "status"
        ]
    )

    writer.writeheader()
    writer.writerows(results)

with open(json_filename, "w", encoding="utf-8") as file:
    json.dump(
        {
            "timestamp": timestamp,
            "total_tests": total_tests,
            "passed": passed_tests,
            "failed": failed_tests,
            "final_status": (
                "PASS" if failed_tests == 0 else "FAIL"
            ),
            "results": results
        },
        file,
        indent=4
    )

print(f"\nCSV Report  : {csv_filename}")
print(f"JSON Report : {json_filename}")

client.close()
