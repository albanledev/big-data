import os
from pathlib import Path

from dotenv import load_dotenv
from minio import Minio
from minio.error import S3Error

load_dotenv()

# MinIO configuration
# Note: Les valeurs par défaut correspondent à docker-compose.yml
# MINIO_ROOT_USER=minioadmin et MINIO_ROOT_PASSWORD=minioadmin
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_SECURE = os.getenv("MINIO_SECURE", "False").lower() == "true"
MINIO_REGION = os.getenv("MINIO_REGION", "us-east-1")

# Vérification des credentials
# Si les credentials ne correspondent pas aux valeurs par défaut de docker-compose,
# cela peut causer une erreur de signature
EXPECTED_ACCESS_KEY = "minioadmin"
EXPECTED_SECRET_KEY = "minioadmin"

# Database configuration
SQLITE_DB_PATH = os.getenv("SQLITE_DB_PATH", "./data/database/analytics.db")

# Prefect configuration
PREFECT_API_URL = os.getenv("PREFECT_API_URL", "http://localhost:4200/api")

# Buckets
BUCKET_SOURCES = "sources"
BUCKET_BRONZE = "bronze"
BUCKET_SILVER = "silver"
BUCKET_GOLD = "gold"

def get_minio_client():
    """Create and return a MinIO client instance."""
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY.strip(),
        secret_key=MINIO_SECRET_KEY.strip(),
        secure=MINIO_SECURE,
        region=MINIO_REGION
    )

def configure_prefect() -> None:
    """Configure Prefect environment variables."""
    os.environ["PREFECT_API_URL"] = PREFECT_API_URL

if __name__ == "__main__":
    try:
        client = get_minio_client()
        buckets = client.list_buckets()
        print(f"✓ MinIO connected. Buckets: {[b.name for b in buckets]}")
    except S3Error as e:
        print(f"✗ MinIO error: {e.code} - {e.message}")