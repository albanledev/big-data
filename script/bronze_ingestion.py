from io import BytesIO
from pathlib import Path
import sys
import os

# Configurer Prefect pour fonctionner sans serveur (mode ephemeral)
os.environ["PREFECT_API_URL"] = ""
os.environ["PREFECT_EVENTS_ENABLED"] = "false"
os.environ["PREFECT_LOGGING_TO_API_ENABLED"] = "false"

from prefect import flow, task

# Ajouter le dossier parent au path pour importer config
sys.path.insert(0, str(Path(__file__).parent.parent))
from flows.config import BUCKET_BRONZE, BUCKET_SOURCES, get_minio_client

@task(name="upload_to_sources", retries=2)
def upload_csv_to_souces(file_path: str, object_name: str) -> str:
    """
    Upload local CSV file to MinIO sources bucket.

    Args:
        file_path: Path to local CSV file
        object_name: Name of object in MinIO

    Returns:
        Object name in MinIO
    """

    client = get_minio_client()

    if not client.bucket_exists(BUCKET_SOURCES):
        client.make_bucket(BUCKET_SOURCES)

    client.fput_object(BUCKET_SOURCES, object_name, file_path)
    return object_name

@task(name="copy_to_bronze", retries=2)
def copy_to_bronze_layer(object_name: str) -> str:
    """
    Copy data from sources to bronze bucket (raw data lake layer).

    Args:
        object_name: Name of object to copy

    Returns:
        Object name in bronze layer
    """

    client = get_minio_client()

    if not client.bucket_exists(BUCKET_BRONZE):
        client.make_bucket(BUCKET_BRONZE)
    
    response = client.get_object(BUCKET_SOURCES, object_name)
    data = response.read()
    response.close()
    response.release_conn()

    client.put_object(
        BUCKET_BRONZE,
        object_name,
        BytesIO(data),
        length=len(data)
    )
    return object_name

@flow(name="Bronze Ingestion Flow")
def bronze_ingestion_flow(data_dir: str = "./data/sources") -> dict:
    """
    Main flow: Upload CSV files to sources and copy to bronze layer.

    Args:
        data_dir: Directory containing source CSV files

    Returns:
        Dictionary with ingested file names
    """
    data_path = Path(data_dir)

    clients_file = str(data_path / "clients.csv")
    achats_file = str(data_path / "achats.csv")

    clients_name = upload_csv_to_souces(clients_file, "clients.csv")
    achats_name = upload_csv_to_souces(achats_file, "achats.csv")

    bronze_clients = copy_to_bronze_layer(clients_name)
    bronze_achats = copy_to_bronze_layer(achats_name)

    return {
        "clients": bronze_clients,
        "achats": bronze_achats
    }

if __name__ == "__main__":
    bronze_ingestion_flow()