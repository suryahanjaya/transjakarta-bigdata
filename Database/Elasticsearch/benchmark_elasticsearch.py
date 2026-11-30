
import os
import csv
import json
import time
import statistics
from datetime import datetime
from dotenv import load_dotenv
from elasticsearch import Elasticsearch

# ==================================================
# 1. CONFIGURATION
# ==================================================

load_dotenv()

client = Elasticsearch(
    os.getenv("ELASTICSEARCH_URL"),
    api_key=os.getenv("ELASTICSEARCH_API_KEY"),
    ca_certs=os.getenv("ELASTICSEARCH_CA_CERT"),
    request_timeout=300
)

DATASETS = {
    "Clean": "tj_shapes_clean",
    "10x": "tj_shapes_10x",
    "100x": "tj_shapes_100x"
}

REPETITIONS = 6
WARMUP = 1
COMPOSITE_PAGE_SIZE = 1000

# Output directory
OUTPUT_DIR = (
    r"C:\Users\N7N0L\Documents\BIG DATA"
    r"\Benchmark\Elasticsearch"
)

os.makedirs(OUTPUT_DIR, exist_ok=True)

EXPECTED_RESULTS = {
    "Clean": {
        "COUNT": 244302,
        "FILTER": 147599,
        "GROUP_BY": 694
    },
    "10x": {
        "COUNT": 2443020,
        "FILTER": 1475990,
        "GROUP_BY": 6940
    },
    "100x": {
        "COUNT": 25407408,
        "FILTER": 15350296,
        "GROUP_BY": 72176
    }
}

results = []


# ==================================================
# 2. QUERY FUNCTIONS
# ==================================================

def execute_count(index):
    response = client.count(
        index=index,
        query={
            "match_all": {}
        }
    )

    return response["count"], response.get("took", 0)


def execute_filter(index):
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

    return response["count"], response.get("took", 0)


def execute_group_by(index):
    total_groups = 0
    after_key = None
    total_server_time = 0

    while True:

        composite = {
            "size": COMPOSITE_PAGE_SIZE,
            "sources": [
                {
                    "shape_id": {
                        "terms": {
                            "field": "shape_id"
                        }
                    }
                }
            ]
        }

        if after_key:
            composite["after"] = after_key

        response = client.search(
            index=index,
            size=0,
            request_timeout=300,
            aggs={
                "group_by_shape_id": {
                    "composite": composite
                }
            }
        )

        aggregation = response["aggregations"]["group_by_shape_id"]

        total_groups += len(aggregation["buckets"])
        total_server_time += response.get("took", 0)

        after_key = aggregation.get("after_key")

        if not after_key:
            break

    return total_groups, total_server_time


# ==================================================
# 3. BENCHMARK EXECUTION
# ==================================================

QUERY_FUNCTIONS = {
    "COUNT": execute_count,
    "FILTER": execute_filter,
    "GROUP_BY": execute_group_by
}


def run_query(query_name, index):

    function = QUERY_FUNCTIONS[query_name]

    start = time.perf_counter()

    result, server_time = function(index)

    elapsed = time.perf_counter() - start

    return {
        "result": result,
        "client_time_seconds": elapsed,
        "server_time_ms": server_time
    }


print("=" * 75)
print("ELASTICSEARCH QUERY BENCHMARK")
print("=" * 75)

print(f"Warm-up repetitions : {WARMUP}")
print(f"Measured repetitions: {REPETITIONS}")
print(f"Composite page size : {COMPOSITE_PAGE_SIZE}")
print(f"Output directory   : {OUTPUT_DIR}")


for scale, index in DATASETS.items():

    print("\n" + "=" * 75)
    print(f"DATASET: {scale.upper()}")
    print(f"INDEX  : {index}")
    print("=" * 75)

    for query_name in QUERY_FUNCTIONS:

        expected = EXPECTED_RESULTS[scale][query_name]

        print(f"\nQuery: {query_name}")

        # ------------------------------------------
        # WARM-UP
        # ------------------------------------------

        for warmup_run in range(1, WARMUP + 1):

            warmup_result = run_query(query_name, index)

            if warmup_result["result"] != expected:
                raise ValueError(
                    f"Warm-up validation failed: "
                    f"{scale} - {query_name}. "
                    f"Expected {expected}, "
                    f"got {warmup_result['result']}"
                )

            print(f"Warm-up {warmup_run}: completed")

        # ------------------------------------------
        # MEASURED EXECUTIONS
        # ------------------------------------------

        for repetition in range(1, REPETITIONS + 1):

            measurement = run_query(query_name, index)

            actual = measurement["result"]

            if actual != expected:
                raise ValueError(
                    f"Result mismatch: {scale} - {query_name}. "
                    f"Expected {expected}, got {actual}"
                )

            record = {
                "dataset": scale,
                "index": index,
                "query": query_name,
                "repetition": repetition,
                "expected_result": expected,
                "actual_result": actual,
                "client_time_seconds": round(
                    measurement["client_time_seconds"], 6
                ),
                "server_time_ms": measurement["server_time_ms"],
                "status": "PASS"
            }

            results.append(record)

            print(
                f"Run {repetition}/{REPETITIONS} | "
                f"Result: {actual:,} | "
                f"Client: "
                f"{measurement['client_time_seconds']:.6f} s | "
                f"Server: {measurement['server_time_ms']} ms"
            )


# ==================================================
# 4. SUMMARY STATISTICS
# ==================================================

summary = []

for scale in DATASETS:

    for query_name in QUERY_FUNCTIONS:

        selected = [
            row for row in results
            if row["dataset"] == scale
            and row["query"] == query_name
        ]

        times = [
            row["client_time_seconds"]
            for row in selected
        ]

        server_times = [
            row["server_time_ms"]
            for row in selected
        ]

        summary.append({
            "dataset": scale,
            "query": query_name,
            "repetitions": len(times),
            "expected_result": EXPECTED_RESULTS[scale][query_name],
            "mean_client_time_seconds": round(
                statistics.mean(times), 6
            ),
            "median_client_time_seconds": round(
                statistics.median(times), 6
            ),
            "min_client_time_seconds": round(min(times), 6),
            "max_client_time_seconds": round(max(times), 6),
            "mean_server_time_ms": round(
                statistics.mean(server_times), 3
            ),
            "status": "PASS"
        })


# ==================================================
# 5. SAVE REPORTS
# ==================================================

timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

raw_filename = os.path.join(
    OUTPUT_DIR,
    f"benchmark_raw_{timestamp}.csv"
)

summary_filename = os.path.join(
    OUTPUT_DIR,
    f"benchmark_summary_{timestamp}.csv"
)

json_filename = os.path.join(
    OUTPUT_DIR,
    f"benchmark_report_{timestamp}.json"
)


# Raw measurements
with open(
    raw_filename, "w", newline="", encoding="utf-8"
) as file:

    writer = csv.DictWriter(
        file,
        fieldnames=list(results[0].keys())
    )

    writer.writeheader()
    writer.writerows(results)


# Summary measurements
with open(
    summary_filename, "w", newline="", encoding="utf-8"
) as file:

    writer = csv.DictWriter(
        file,
        fieldnames=list(summary[0].keys())
    )

    writer.writeheader()
    writer.writerows(summary)


# JSON report
with open(json_filename, "w", encoding="utf-8") as file:

    json.dump(
        {
            "timestamp": timestamp,
            "system": "Elasticsearch",
            "warmup": WARMUP,
            "repetitions": REPETITIONS,
            "total_measurements": len(results),
            "validation_status": "ALL PASSED",
            "raw_results": results,
            "summary": summary
        },
        file,
        indent=4
    )


# ==================================================
# 6. FINAL OUTPUT
# ==================================================

print("\n" + "=" * 75)
print("BENCHMARK SUMMARY")
print("=" * 75)

for item in summary:

    print(
        f"{item['dataset']:6} | "
        f"{item['query']:8} | "
        f"Mean: {item['mean_client_time_seconds']:.6f} s | "
        f"Server: {item['mean_server_time_ms']:.3f} ms"
    )

print("\n" + "=" * 75)
print("BENCHMARK COMPLETED")
print("=" * 75)

print(f"Total measurements: {len(results)}")
print(f"Raw results       : {raw_filename}")
print(f"Summary results   : {summary_filename}")
print(f"JSON report       : {json_filename}")

client.close()
