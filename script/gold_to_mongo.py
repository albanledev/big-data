"""
Pipeline Gold -> MongoDB

- Lit les fichiers Gold en Parquet depuis MinIO (bucket: gold)
- Écrit dans MongoDB (collections)
- Enregistre un timestamp d'ingestion (pour calculer le temps de refresh côté dashboard)
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
import os
import sys
from typing import Iterable

import pandas as pd
import pyarrow.parquet as pq
from pymongo import MongoClient, UpdateOne

# Import MinIO config
sys.path.insert(0, str(Path(__file__).parent.parent / "flows"))
from config import BUCKET_GOLD, get_minio_client  # noqa: E402


@dataclass(frozen=True)
class MongoConfig:
    uri: str
    db_name: str


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def read_parquet_from_minio(object_name: str) -> pd.DataFrame:
    """Télécharge un parquet depuis MinIO (bucket gold) et retourne un DataFrame."""
    client = get_minio_client()
    response = client.get_object(BUCKET_GOLD, object_name)
    data = response.read()
    response.close()
    response.release_conn()

    table = pq.read_table(BytesIO(data))
    return table.to_pandas()


def df_to_upserts(df: pd.DataFrame, id_field: str) -> list[UpdateOne]:
    """Transforme un DataFrame en opérations upsert Mongo (bulk_write)."""
    ops: list[UpdateOne] = []
    for rec in df.to_dict(orient="records"):
        _id = rec.get(id_field)
        if _id is None:
            continue
        ops.append(UpdateOne({id_field: _id}, {"$set": rec}, upsert=True))
    return ops


def ingest_collection(
    mongo: MongoClient,
    db_name: str,
    collection: str,
    df: pd.DataFrame,
    id_field: str,
    run_id: str,
) -> dict:
    """
    Upsert une collection et stocke run_id/_ingested_at sur chaque document.
    """
    df = df.copy()
    df["_run_id"] = run_id
    df["_ingested_at"] = _utc_now_iso()

    col = mongo[db_name][collection]
    ops = df_to_upserts(df, id_field=id_field)
    if not ops:
        return {"collection": collection, "matched": 0, "upserted": 0, "modified": 0}

    res = col.bulk_write(ops, ordered=False)
    return {
        "collection": collection,
        "matched": res.matched_count,
        "modified": res.modified_count,
        "upserted": len(res.upserted_ids or {}),
    }


def write_run_metadata(mongo: MongoClient, db_name: str, run_id: str, stats: list[dict]) -> None:
    """Enregistre un document de run pour mesurer la fraîcheur côté dashboard."""
    mongo[db_name]["pipeline_runs"].insert_one(
        {
            "_run_id": run_id,
            "pipeline": "gold_to_mongo",
            "started_at": run_id,  # run_id = timestamp ISO UTC
            "finished_at": _utc_now_iso(),
            "stats": stats,
        }
    )


def main() -> None:
    mongo_cfg = MongoConfig(
        uri=os.getenv("MONGO_URI", "mongodb://admin:admin@localhost:27017/?authSource=admin"),
        db_name=os.getenv("MONGO_DB", "analytics"),
    )

    # Mapping fichiers -> collection + clé d'upsert (seulement country et business pour le dashboard)
    assets = [
        ("country_metrics.parquet", "country_metrics", "pays"),
        ("business_metrics.parquet", "business_metrics", "ca_total"),
    ]

    run_id = _utc_now_iso()
    print("Gold -> MongoDB ingestion...")

    mongo = MongoClient(mongo_cfg.uri)
    stats: list[dict] = []

    for parquet_name, collection, id_field in assets:
        df = read_parquet_from_minio(parquet_name)
        s = ingest_collection(mongo, mongo_cfg.db_name, collection, df, id_field=id_field, run_id=run_id)
        stats.append(s)

    write_run_metadata(mongo, mongo_cfg.db_name, run_id, stats)
    print("Gold -> MongoDB complete")


if __name__ == "__main__":
    main()

