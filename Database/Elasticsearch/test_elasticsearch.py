
import os
from pathlib import Path
from dotenv import load_dotenv
from elasticsearch import Elasticsearch

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env", override=True)

url = os.getenv("ELASTICSEARCH_URL")
ca_cert = os.getenv("ELASTICSEARCH_CA_CERT")
api_key = os.getenv("ELASTICSEARCH_API_KEY")

ca_path = Path(ca_cert)
if not ca_path.is_absolute():
    ca_path = BASE_DIR / ca_path

print("URL:", url)
print("CA file exists:", ca_path.exists())
print("API key available:", bool(api_key))

client = Elasticsearch(
    url,
    ca_certs=str(ca_path),
    api_key=api_key,
    request_timeout=15
)

try:
    info = client.info()
    print("\nElasticsearch connected successfully!")
    print("Cluster:", info["cluster_name"])
    print("Version:", info["version"]["number"])

except Exception as error:
    print("\nConnection failed:")
    print(type(error).__name__)
    print(str(error))

finally:
    client.close()
