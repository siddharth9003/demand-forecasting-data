import os
import csv
import io
import urllib3
from concurrent.futures import ThreadPoolExecutor
from fastapi import FastAPI, UploadFile, File, HTTPException
from dotenv import load_dotenv
from azure.storage.blob import BlobServiceClient
from azure.cosmos import CosmosClient, PartitionKey

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
load_dotenv()

STORAGE_CONN_STR = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
COSMOS_ENDPOINT = os.getenv("COSMOS_ENDPOINT")
COSMOS_KEY = os.getenv("COSMOS_KEY")

CONTAINER_NAME = "raw-demand-data"
DATABASE_NAME = "DemandForecastingDB"
COSMOS_CONTAINER_NAME = "DemandRecords"

app = FastAPI(title="Demand Forecasting Data Ingestion API")

blob_service_client = BlobServiceClient.from_connection_string(STORAGE_CONN_STR)
cosmos_client = CosmosClient(
    COSMOS_ENDPOINT,
    COSMOS_KEY,
    connection_verify=False,
    enable_endpoint_discovery=False,
)
database = cosmos_client.create_database_if_not_exists(id=DATABASE_NAME)
cosmos_container = database.create_container_if_not_exists(
    id=COSMOS_CONTAINER_NAME,
    partition_key=PartitionKey(path="/Product_ID"),
    offer_throughput=10000,
)


@app.post("/upload-csv")
async def upload_and_ingest_csv(file: UploadFile = File(...)):
    """Upload a CSV file to Azure Blob Storage and ingest its rows into Cosmos DB."""
    if not file.filename.endswith(".csv"):
        raise HTTPException(status_code=400, detail="Only .csv files are supported.")

    contents = await file.read()

    container_client = blob_service_client.get_container_client(CONTAINER_NAME)
    if not container_client.exists():
        container_client.create_container()

    blob_client = container_client.get_blob_client(file.filename)
    blob_client.upload_blob(contents, overwrite=True)

    try:
        csv_text = contents.decode("utf-8")
        reader = csv.DictReader(io.StringIO(csv_text))
        documents = []
        for index, row in enumerate(reader, start=1):
            documents.append({
                "id": f"{row['Product_ID']}_{row['Date']}_{index}",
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

        with ThreadPoolExecutor(max_workers=10) as executor:
            list(executor.map(cosmos_container.upsert_item, documents))

        return {
            "status": "success",
            "blob_file": file.filename,
            "records_ingested": len(documents),
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Ingestion failed: {str(e)}")


@app.get("/records/{product_id}")
def get_records_by_product(product_id: str, limit: int = 10):
    """Retrieve ingested demand forecasting records for a specific Product_ID."""
    query = "SELECT TOP @limit * FROM c WHERE c.Product_ID = @pid"
    items = list(
        cosmos_container.query_items(
            query=query,
            parameters=[
                {"name": "@limit", "value": limit},
                {"name": "@pid", "value": product_id},
            ],
            partition_key=product_id,
        )
    )
    return {"product_id": product_id, "count": len(items), "records": items}
