import os
import csv
import io
import urllib3
from concurrent.futures import ThreadPoolExecutor
from dotenv import load_dotenv
from azure.storage.blob import BlobServiceClient
from azure.cosmos import CosmosClient, PartitionKey

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
load_dotenv()

STORAGE_CONN_STR = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
COSMOS_ENDPOINT = os.getenv("COSMOS_ENDPOINT")
COSMOS_KEY = os.getenv("COSMOS_KEY")

CONTAINER_NAME = "raw-demand-data"
BLOB_NAME = "demand_forecasting_data.csv"
DATABASE_NAME = "DemandForecastingDB"
COSMOS_CONTAINER_NAME = "DemandRecords"


def upload_csv_to_blob():
    """Task 2: Upload the local CSV dataset to Azure Blob Storage (Azurite)."""
    print("--- Task 2: Azure Blob Storage Implementation ---")
    blob_service_client = BlobServiceClient.from_connection_string(STORAGE_CONN_STR)
    container_client = blob_service_client.get_container_client(CONTAINER_NAME)
    if not container_client.exists():
        container_client.create_container()

    blob_client = container_client.get_blob_client(BLOB_NAME)
    with open(BLOB_NAME, "rb") as data:
        blob_client.upload_blob(data, overwrite=True)
    print(f"Successfully uploaded '{BLOB_NAME}' to Blob Storage.\n")


def setup_cosmos_db():
    """Task 3: Initialize Cosmos DB database and high-throughput container."""
    print("--- Task 3: Cosmos DB Integration ---")
    cosmos_client = CosmosClient(
        COSMOS_ENDPOINT,
        COSMOS_KEY,
        connection_verify=False,
        enable_endpoint_discovery=False,
    )
    database = cosmos_client.create_database_if_not_exists(id=DATABASE_NAME)
    container = database.create_container_if_not_exists(
        id=COSMOS_CONTAINER_NAME,
        partition_key=PartitionKey(path="/Product_ID"),
        offer_throughput=10000,
    )
    print(f"Container ready: '{COSMOS_CONTAINER_NAME}' (Partition Key: /Product_ID)\n")
    return container


def ingest_csv_from_blob_to_cosmos(cosmos_container):
    """Task 4: Stream CSV from Blob Storage and ingest concurrently into Cosmos DB."""
    print("--- Task 4: CSV Ingestion Functionality ---")
    blob_service_client = BlobServiceClient.from_connection_string(STORAGE_CONN_STR)
    blob_client = blob_service_client.get_blob_client(container=CONTAINER_NAME, blob=BLOB_NAME)

    csv_text = blob_client.download_blob().readall().decode("utf-8")
    reader = csv.DictReader(io.StringIO(csv_text))

    # Fetch IDs already in Cosmos DB so we don't re-upload the first 20,000 rows
    existing_ids = {
        item["id"]
        for item in cosmos_container.query_items(
            query="SELECT c.id FROM c", enable_cross_partition_query=True
        )
    }
    print(f"Found {len(existing_ids)} records already in Cosmos DB.")

    documents = []
    for index, row in enumerate(reader, start=1):
        doc_id = f"{row['Product_ID']}_{row['Date']}_{index}"
        if doc_id not in existing_ids:
            documents.append({
                "id": doc_id,
                "Date": row["Date"],
                "Product_ID": row["Product_ID"],
                "Base_Sales": int(row["Base_Sales"]),
                "Marketing_Campaign": row["Marketing_Campaign"],
                "Marketing_Effect": float(row["Marketing_Effect"]),
                "Seasonal_Trend": row["Seasonal_Trend"],
                "Seasonal_Effect": float(row["Seasonal_Effect"]),
                "Price": float(row["Price"]),
                "Discount": float(row["Discount"]),
                "Competitor_Price": float(row["Competitor_Price"]),
                "Stock_Availability": int(row["Stock_Availability"]),
                "Public_Holiday": row["Public_Holiday"].strip().lower() == "true",
                "Demand": int(row["Demand"]),
            })

    print(f"Uploading remaining {len(documents)} records in parallel...")
    with ThreadPoolExecutor(max_workers=10) as executor:
        list(executor.map(cosmos_container.upsert_item, documents))

    total = len(existing_ids) + len(documents)
    print(f"Ingestion complete! Total records in Cosmos DB: {total}")


if __name__ == "__main__":
    upload_csv_to_blob()
    container = setup_cosmos_db()
    ingest_csv_from_blob_to_cosmos(container)
