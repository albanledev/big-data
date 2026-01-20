"""
Gold Transformation - Agrégations business-ready
"""
import pandas as pd
from io import BytesIO
from pathlib import Path
from typing import Dict, Any
import os
import sys
import pyarrow as pa
import pyarrow.parquet as pq

# Configurer Prefect pour fonctionner sans serveur + éviter les erreurs d'events
# (on n'a pas besoin du tracking "events" pour exécuter les scripts)
os.environ["PREFECT_API_URL"] = ""
os.environ["PREFECT_EVENTS_ENABLED"] = "false"
os.environ["PREFECT_LOGGING_TO_API_ENABLED"] = "false"

from prefect import flow, task

# Ajouter le dossier flows au path pour importer config
sys.path.insert(0, str(Path(__file__).parent.parent / "flows"))
from config import BUCKET_SILVER, BUCKET_GOLD, get_minio_client


@task(name="read_from_silver", retries=2)
def read_csv_from_silver(object_name: str) -> pd.DataFrame:
    """
    Lit un fichier CSV depuis le bucket Silver de MinIO.
    
    Args:
        object_name: Nom du fichier dans MinIO (ex: "clients.csv")
    
    Returns:
        DataFrame pandas avec les données
    """
    client = get_minio_client()
    
    # Télécharger le fichier depuis MinIO
    response = client.get_object(BUCKET_SILVER, object_name)
    data = response.read()
    response.close()
    response.release_conn()
    
    return pd.read_csv(BytesIO(data))


@task(name="create_fact_table")
def create_fact_table(clients: pd.DataFrame, achats: pd.DataFrame) -> pd.DataFrame:
    """
    Crée une table de faits enrichie : achats + informations clients.
    
    C'est la table principale pour l'analyse : chaque ligne = un achat
    avec toutes les infos du client associé.
    
    Args:
        clients: DataFrame des clients (Silver)
        achats: DataFrame des achats (Silver)
    
    Returns:
        DataFrame de la table de faits
    """
    # Merge : joindre achats avec clients sur id_client
    fact_table = achats.merge(
        clients,
        on='id_client',
        how='inner',  # Garder seulement les achats avec clients valides
        suffixes=('', '_client')
    )
    
    # Renommer les colonnes pour plus de clarté
    fact_table = fact_table.rename(columns={
        'date_achat': 'date_fait',
        'date_inscription': 'date_inscription_client'
    })
    
    # Ajouter des colonnes calculées utiles pour l'analyse
    fact_table['date_fait'] = pd.to_datetime(fact_table['date_fait'])
    fact_table['date_inscription_client'] = pd.to_datetime(fact_table['date_inscription_client'])
    
    # Ancienneté du client au moment de l'achat (en jours)
    fact_table['anciennete_jours'] = (
        fact_table['date_fait'] - fact_table['date_inscription_client']
    ).dt.days
    
    # Formater les dates pour le stockage
    fact_table['date_fait'] = fact_table['date_fait'].dt.strftime('%Y-%m-%d')
    fact_table['date_inscription_client'] = fact_table['date_inscription_client'].dt.strftime('%Y-%m-%d')
    
    return fact_table


@task(name="create_client_aggregates")
def create_client_aggregates(fact_table: pd.DataFrame) -> pd.DataFrame:
    """
    Crée une table agrégée par client avec des métriques business.
    
    Chaque ligne = un client avec ses statistiques d'achat.
    Utile pour : segmentation clients, analyse RFM, etc.
    
    Args:
        fact_table: Table de faits
    
    Returns:
        DataFrame agrégé par client
    """
    # Agrégations par client (CA total, panier moyen, fréquence)
    fact_table['montant'] = pd.to_numeric(fact_table['montant'], errors='coerce')
    fact_table['date_fait'] = pd.to_datetime(fact_table['date_fait'])
    
    # Agrégations par client
    client_agg = fact_table.groupby('id_client').agg({
        'id_achat': 'count',  # Nombre d'achats
        'montant': ['sum', 'mean', 'min', 'max'],  # CA total, panier moyen, min, max
        'date_fait': ['min', 'max']  # Premier et dernier achat
    }).reset_index()
    
    # Aplatir les noms de colonnes (groupby crée des multi-index)
    client_agg.columns = [
        'id_client',
        'nb_achats',
        'ca_total',
        'panier_moyen',
        'montant_min',
        'montant_max',
        'premier_achat',
        'dernier_achat'
    ]
    
    # Ajouter des métriques calculées
    client_agg['frequence_achats'] = (
        (client_agg['dernier_achat'] - client_agg['premier_achat']).dt.days / 
        client_agg['nb_achats']
    ).fillna(0)  # Éviter division par zéro
    
    # Joindre avec les infos clients de base
    clients_info = fact_table[['id_client', 'nom', 'email', 'pays', 'date_inscription_client']].drop_duplicates()
    client_agg = client_agg.merge(clients_info, on='id_client', how='left')
    
    # Formater les dates
    client_agg['premier_achat'] = client_agg['premier_achat'].dt.strftime('%Y-%m-%d')
    client_agg['dernier_achat'] = client_agg['dernier_achat'].dt.strftime('%Y-%m-%d')
    client_agg['date_inscription_client'] = pd.to_datetime(client_agg['date_inscription_client']).dt.strftime('%Y-%m-%d')
    
    # Arrondir les montants
    client_agg['ca_total'] = client_agg['ca_total'].round(2)
    client_agg['panier_moyen'] = client_agg['panier_moyen'].round(2)
    client_agg['montant_min'] = client_agg['montant_min'].round(2)
    client_agg['montant_max'] = client_agg['montant_max'].round(2)
    client_agg['frequence_achats'] = client_agg['frequence_achats'].round(1)
    
    return client_agg


@task(name="create_country_aggregates")
def create_country_aggregates(fact_table: pd.DataFrame) -> pd.DataFrame:
    """
    Crée une table agrégée par pays avec des statistiques.
    
    Utile pour : analyse géographique, performance par marché.
    
    Args:
        fact_table: Table de faits
    
    Returns:
        DataFrame agrégé par pays
    """
    # Agrégations par pays (CA total, clients, panier moyen)
    fact_table['montant'] = pd.to_numeric(fact_table['montant'], errors='coerce')
    
    # Agrégations par pays
    country_agg = fact_table.groupby('pays').agg({
        'id_client': 'nunique',  # Nombre de clients uniques
        'id_achat': 'count',  # Nombre total d'achats
        'montant': ['sum', 'mean']  # CA total et panier moyen
    }).reset_index()
    
    # Aplatir les noms de colonnes
    country_agg.columns = [
        'pays',
        'nb_clients',
        'nb_achats',
        'ca_total',
        'panier_moyen'
    ]
    
    # Calculer le CA par client moyen
    country_agg['ca_par_client'] = (
        country_agg['ca_total'] / country_agg['nb_clients']
    ).round(2)
    
    # Arrondir les montants
    country_agg['ca_total'] = country_agg['ca_total'].round(2)
    country_agg['panier_moyen'] = country_agg['panier_moyen'].round(2)
    
    # Trier par CA total décroissant
    country_agg = country_agg.sort_values('ca_total', ascending=False).reset_index(drop=True)
    
    return country_agg


@task(name="create_product_aggregates")
def create_product_aggregates(fact_table: pd.DataFrame) -> pd.DataFrame:
    """
    Crée une table agrégée par produit avec des statistiques.
    
    Utile pour : analyse des ventes, produits les plus vendus.
    
    Args:
        fact_table: Table de faits
    
    Returns:
        DataFrame agrégé par produit
    """
    # Agrégations par produit
    fact_table['montant'] = pd.to_numeric(fact_table['montant'], errors='coerce')
    
    # Agrégations par produit
    product_agg = fact_table.groupby('produit').agg({
        'id_achat': 'count',  # Nombre de ventes
        'id_client': 'nunique',  # Nombre de clients uniques
        'montant': ['sum', 'mean', 'min', 'max']  # CA, panier moyen, min, max
    }).reset_index()
    
    # Aplatir les noms de colonnes
    product_agg.columns = [
        'produit',
        'nb_ventes',
        'nb_clients',
        'ca_total',
        'panier_moyen',
        'prix_min',
        'prix_max'
    ]
    
    # Arrondir les montants
    product_agg['ca_total'] = product_agg['ca_total'].round(2)
    product_agg['panier_moyen'] = product_agg['panier_moyen'].round(2)
    product_agg['prix_min'] = product_agg['prix_min'].round(2)
    product_agg['prix_max'] = product_agg['prix_max'].round(2)
    
    # Trier par CA total décroissant
    product_agg = product_agg.sort_values('ca_total', ascending=False).reset_index(drop=True)
    
    return product_agg


@task(name="create_time_aggregates")
def create_time_aggregates(fact_table: pd.DataFrame) -> pd.DataFrame:
    """
    Crée une table agrégée par période (mois) avec des statistiques.
    
    Utile pour : analyse temporelle, tendances, saisonnalité.
    
    Args:
        fact_table: Table de faits
    
    Returns:
        DataFrame agrégé par mois
    """
    # Agrégations par période (mois)
    fact_table['date_fait'] = pd.to_datetime(fact_table['date_fait'])
    fact_table['montant'] = pd.to_numeric(fact_table['montant'], errors='coerce')
    
    # Extraire année-mois
    fact_table['annee_mois'] = fact_table['date_fait'].dt.to_period('M').astype(str)
    
    # Agrégations par mois
    time_agg = fact_table.groupby('annee_mois').agg({
        'id_achat': 'count',  # Nombre d'achats
        'id_client': 'nunique',  # Clients actifs
        'montant': ['sum', 'mean']  # CA total et panier moyen
    }).reset_index()
    
    # Aplatir les noms de colonnes
    time_agg.columns = [
        'annee_mois',
        'nb_achats',
        'nb_clients_actifs',
        'ca_total',
        'panier_moyen'
    ]
    
    # Arrondir
    time_agg['ca_total'] = time_agg['ca_total'].round(2)
    time_agg['panier_moyen'] = time_agg['panier_moyen'].round(2)
    
    # Trier par date
    time_agg = time_agg.sort_values('annee_mois').reset_index(drop=True)
    
    return time_agg


@task(name="create_business_metrics")
def create_business_metrics(
    fact_table: pd.DataFrame,
    client_agg: pd.DataFrame,
    country_agg: pd.DataFrame
) -> pd.DataFrame:
    """
    Crée une table avec les métriques business globales.
    
    Une seule ligne avec les KPIs principaux de l'entreprise.
    Utile pour : dashboard exécutif, reporting global.
    
    Args:
        fact_table: Table de faits
        client_agg: Agrégations clients
        country_agg: Agrégations pays
    
    Returns:
        DataFrame avec une seule ligne de métriques
    """
    # Métriques business globales (KPIs)
    fact_table['montant'] = pd.to_numeric(fact_table['montant'], errors='coerce')
    
    metrics = {
        'ca_total': fact_table['montant'].sum(),
        'nb_achats_total': len(fact_table),
        'nb_clients_total': fact_table['id_client'].nunique(),
        'panier_moyen_global': fact_table['montant'].mean(),
        'nb_pays': fact_table['pays'].nunique(),
        'client_moyen_ca': client_agg['ca_total'].mean(),
        'top_pays_ca': country_agg.iloc[0]['pays'] if len(country_agg) > 0 else 'N/A',
        'top_pays_ca_montant': country_agg.iloc[0]['ca_total'] if len(country_agg) > 0 else 0,
    }
    
    # Créer un DataFrame avec une seule ligne
    metrics_df = pd.DataFrame([metrics])
    
    # Arrondir
    metrics_df['ca_total'] = metrics_df['ca_total'].round(2)
    metrics_df['panier_moyen_global'] = metrics_df['panier_moyen_global'].round(2)
    metrics_df['client_moyen_ca'] = metrics_df['client_moyen_ca'].round(2)
    metrics_df['top_pays_ca_montant'] = metrics_df['top_pays_ca_montant'].round(2)
    
    return metrics_df


@task(name="upload_to_gold", retries=2)
def upload_to_gold(df: pd.DataFrame, object_name: str) -> str:
    """
    Upload un DataFrame vers le bucket Gold de MinIO.
    
    Args:
        df: DataFrame à uploader
        object_name: Nom du fichier de destination
    
    Returns:
        Nom de l'objet uploadé
    """
    client = get_minio_client()
    
    # Créer le bucket s'il n'existe pas
    if not client.bucket_exists(BUCKET_GOLD):
        client.make_bucket(BUCKET_GOLD)
    
    # Convertir le DataFrame en Parquet en mémoire
    # (Gold attendu en Parquet pour ingestion MongoDB)
    parquet_buffer = BytesIO()
    table = pa.Table.from_pandas(df)
    pq.write_table(table, parquet_buffer, compression="snappy")
    parquet_buffer.seek(0)
    
    # Upload vers MinIO
    client.put_object(
        BUCKET_GOLD,
        object_name,
        parquet_buffer,
        length=len(parquet_buffer.getvalue()),
        content_type='application/octet-stream'
    )
    
    return object_name


@flow(name="Gold Transformation Flow")
def gold_transformation_flow() -> Dict[str, Any]:
    """
    Flow principal : Transforme les données Silver en Gold.
    
    Crée plusieurs tables business-ready :
    - fact_achats : Table de faits (achats enrichis)
    - client_metrics : Métriques par client
    - country_metrics : Métriques par pays
    - product_metrics : Métriques par produit
    - time_metrics : Métriques par période
    - business_metrics : Métriques globales
    
    Returns:
        Dictionnaire avec les résultats de la transformation
    """
    print("Gold transformation...")
    
    clients_silver = read_csv_from_silver("clients.csv")
    achats_silver = read_csv_from_silver("achats.csv")
    
    fact_table = create_fact_table(clients_silver, achats_silver)
    
    print("Agrégations: clients, pays, produits, temps, business...")
    client_agg = create_client_aggregates(fact_table)
    country_agg = create_country_aggregates(fact_table)
    product_agg = create_product_aggregates(fact_table)
    time_agg = create_time_aggregates(fact_table)
    business_metrics = create_business_metrics(fact_table, client_agg, country_agg)
    
    upload_to_gold(country_agg, "country_metrics.parquet")
    upload_to_gold(business_metrics, "business_metrics.parquet")
    
    print("Gold transformation complete")
    
    return {"status": "ok"}


if __name__ == "__main__":
    gold_transformation_flow()
