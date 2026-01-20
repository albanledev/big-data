"""
Silver Transformation - Nettoyage et standardisation des données
"""
import pandas as pd
from io import BytesIO
from pathlib import Path
from typing import Dict, Any
from datetime import datetime
import os
import sys

os.environ["PREFECT_API_URL"] = ""
os.environ["PREFECT_EVENTS_ENABLED"] = "false"
os.environ["PREFECT_LOGGING_TO_API_ENABLED"] = "false"

from prefect import flow, task

sys.path.insert(0, str(Path(__file__).parent.parent / "flows"))
from config import BUCKET_BRONZE, BUCKET_SILVER, get_minio_client


@task(name="read_from_bronze", retries=2)
def read_csv_from_bronze(object_name: str) -> pd.DataFrame:
    client = get_minio_client()
    response = client.get_object(BUCKET_BRONZE, object_name)
    data = response.read()
    response.close()
    response.release_conn()
    return pd.read_csv(BytesIO(data))


@task(name="clean_clients_data")
def clean_clients_data(df: pd.DataFrame) -> pd.DataFrame:
    df_clean = df.copy()
    
    df_clean['id_client'] = pd.to_numeric(df_clean['id_client'], errors='coerce')
    df_clean['nom'] = df_clean['nom'].astype(str).str.strip()
    df_clean['email'] = df_clean['email'].astype(str).str.strip().str.lower()
    df_clean['pays'] = df_clean['pays'].astype(str).str.strip()
    
    df_clean['date_inscription'] = pd.to_datetime(df_clean['date_inscription'], errors='coerce', format='mixed')
    
    df_clean = df_clean.dropna(subset=['id_client'])
    df_clean = df_clean[df_clean['email'].str.contains('@', na=False)]
    df_clean['nom'] = df_clean['nom'].replace(['', 'nan', 'None'], 'Inconnu')
    
    today = pd.Timestamp.now()
    df_clean = df_clean[
        (df_clean['date_inscription'] <= today) & 
        (df_clean['date_inscription'] >= pd.Timestamp('2000-01-01'))
    ]
    
    df_clean = df_clean.drop_duplicates(subset=['id_client'], keep='first')
    df_clean = df_clean.drop_duplicates(subset=['email'], keep='first')
    df_clean = df_clean.reset_index(drop=True)
    df_clean['date_inscription'] = df_clean['date_inscription'].dt.strftime('%Y-%m-%d')
    
    return df_clean


@task(name="clean_achats_data")
def clean_achats_data(df: pd.DataFrame, valid_client_ids: pd.Series) -> pd.DataFrame:
    df_clean = df.copy()
    
    df_clean['id_achat'] = pd.to_numeric(df_clean['id_achat'], errors='coerce')
    df_clean['id_client'] = pd.to_numeric(df_clean['id_client'], errors='coerce')
    df_clean['montant'] = pd.to_numeric(df_clean['montant'], errors='coerce')
    df_clean['produit'] = df_clean['produit'].astype(str).str.strip()
    
    df_clean['date_achat'] = pd.to_datetime(df_clean['date_achat'], errors='coerce', format='mixed')
    
    df_clean = df_clean.dropna(subset=['id_achat', 'id_client'])
    df_clean = df_clean[df_clean['montant'] > 0]
    
    today = pd.Timestamp.now()
    df_clean = df_clean[
        (df_clean['date_achat'] <= today) & 
        (df_clean['date_achat'] >= pd.Timestamp('2000-01-01'))
    ]
    
    df_clean = df_clean[df_clean['id_client'].isin(valid_client_ids)]
    df_clean = df_clean.drop_duplicates(subset=['id_achat'], keep='first')
    df_clean = df_clean.reset_index(drop=True)
    df_clean['date_achat'] = df_clean['date_achat'].dt.strftime('%Y-%m-%d')
    
    return df_clean


@task(name="upload_to_silver", retries=2)
def upload_to_silver(df: pd.DataFrame, object_name: str) -> str:
    client = get_minio_client()
    if not client.bucket_exists(BUCKET_SILVER):
        client.make_bucket(BUCKET_SILVER)
    
    csv_buffer = BytesIO()
    df.to_csv(csv_buffer, index=False, encoding='utf-8')
    csv_buffer.seek(0)
    
    client.put_object(
        BUCKET_SILVER,
        object_name,
        csv_buffer,
        length=len(csv_buffer.getvalue()),
        content_type='text/csv'
    )
    return object_name


@flow(name="Silver Transformation Flow")
def silver_transformation_flow() -> Dict[str, Any]:
    print("Silver transformation...")
    
    clients_bronze = read_csv_from_bronze("clients.csv")
    achats_bronze = read_csv_from_bronze("achats.csv")
    
    clients_silver = clean_clients_data(clients_bronze)
    valid_client_ids = clients_silver['id_client']
    achats_silver = clean_achats_data(achats_bronze, valid_client_ids)
    
    upload_to_silver(clients_silver, "clients.csv")
    upload_to_silver(achats_silver, "achats.csv")
    
    print("Silver transformation complete")
    
    return {"status": "ok"}


if __name__ == "__main__":
    silver_transformation_flow()
