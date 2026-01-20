# Pipeline ETL - Architecture Medallion (Bronze → Silver → Gold)

Pipeline de données avec stockage MinIO, transformation et visualisation via MongoDB, FastAPI et Streamlit.

## Architecture

- **Bronze** : Données brutes (backup)
- **Silver** : Données nettoyées et standardisées
- **Gold** : Données agrégées business-ready (Parquet)
- **MongoDB** : Base opérationnelle pour API et dashboards
- **FastAPI** : API REST pour exposer les données
- **Streamlit** : Dashboard interactif
- **Metabase** : Dashboard BI

## Prérequis

- Docker et Docker Compose
- Python 3.8+
- Dépendances : `pip install -r requirements.txt`

## Démarrage

### 1. Services Docker

```bash
docker-compose up -d minio mongo metabase-db metabase
```

### 2. Pipeline ETL

```bash
# Génération des données
python script/generate_data.py

# Ingestion Bronze
python script/bronze_ingestion.py

# Transformation Silver
python script/silver_transformation.py

# Transformation Gold
python script/gold_transformation.py

# Ingestion MongoDB
python script/gold_to_mongo.py
```

### 3. API et Dashboard

```bash
# API FastAPI (port 8000)
uvicorn api.app:app --reload --port 8000

# Dashboard Streamlit (port 8501)
streamlit run dashboard/app.py
```

### 4. Metabase

- URL : http://localhost:3000
- Créer un compte admin (première connexion)
- Connecter MongoDB : `mongo:27017`, database `analytics`, user/pass `admin/admin`

## Structure

```
├── api/              # API FastAPI
├── dashboard/         # Dashboard Streamlit
├── flows/            # Configuration (MinIO, MongoDB)
├── script/            # Scripts ETL
│   ├── generate_data.py
│   ├── bronze_ingestion.py
│   ├── silver_transformation.py
│   ├── gold_transformation.py
│   └── gold_to_mongo.py
└── data/             # Données sources (CSV)
```

## Endpoints API

- `GET /health` - Santé de l'API
- `GET /kpis` - KPIs globaux (business_metrics)
- `GET /metrics/countries` - Métriques par pays

## Collections MongoDB

- `country_metrics` - CA par pays
- `business_metrics` - KPIs globaux
