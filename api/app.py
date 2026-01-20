import os
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from pymongo import MongoClient, DESCENDING


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_mongo() -> MongoClient:
    uri = os.getenv("MONGO_URI", "mongodb://admin:admin@localhost:27017/?authSource=admin")
    return MongoClient(uri)


def get_db_name() -> str:
    return os.getenv("MONGO_DB", "analytics")


app = FastAPI(title="Analytics API (MongoDB)", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health() -> dict[str, Any]:
    mongo = get_mongo()
    db = mongo[get_db_name()]
    # ping
    db.command("ping")
    return {"status": "ok", "time": utc_now_iso()}

@app.get("/")
def root() -> dict[str, Any]:
    return {"message": "API OK", "endpoints": ["/docs", "/health", "/kpis", "/metrics/countries"]}


@app.get("/kpis")
def kpis() -> dict[str, Any]:
    mongo = get_mongo()
    db = mongo[get_db_name()]
    doc = db["business_metrics"].find_one(sort=[("_ingested_at", DESCENDING)])
    if not doc:
        return {"found": False}
    doc["_id"] = str(doc["_id"])
    return {"found": True, "kpis": doc}


@app.get("/metrics/countries")
def country_metrics(limit: int = Query(50, ge=1, le=500)) -> dict[str, Any]:
    mongo = get_mongo()
    db = mongo[get_db_name()]
    rows = list(db["country_metrics"].find({}, {"_id": 0}).sort("ca_total", DESCENDING).limit(limit))
    return {"count": len(rows), "rows": rows}



