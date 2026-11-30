
import os
from dotenv import load_dotenv
from elasticsearch import Elasticsearch

load_dotenv()

client = Elasticsearch(
    os.getenv("ELASTICSEARCH_URL"),
    api_key=os.getenv("ELASTICSEARCH_API_KEY"),
    ca_certs=os.getenv("ELASTICSEARCH_CA_CERT")
)

DATASETS = {
    "clean": {
        "index": "tj_shapes_clean",
        "expected": 694
    },
    "10x": {
        "index": "tj_shapes_10x",
        "expected": 6940
    },
    "100x": {
        "index": "tj_shapes_100x",
        "expected": 72176
    }
}

def count_groups(index):
    total_groups = 0
    after_key = None

    while True:
        composite = {
            "size": 1000,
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
            aggs={
                "group_by_shape_id": {
                    "composite": composite
                }
            }
        )

        aggregation = response["aggregations"]["group_by_shape_id"]
        buckets = aggregation["buckets"]

        total_groups += len(buckets)

        after_key = aggregation.get("after_key")

        if not after_key:
            break

    return total_groups


for scale, config in DATASETS.items():
    print(f"\nDataset: {scale.upper()}")

    actual = count_groups(config["index"])
    expected = config["expected"]

    status = "COCOK" if actual == expected else "TIDAK COCOK"

    print(f"PostgreSQL : {expected:,}")
    print(f"Elasticsearch: {actual:,}")
    print(f"Status     : {status}")

client.close()
