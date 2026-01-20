import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

fake= Faker()
Faker.seed(42)
random.seed(42)

def generate_clients(n_clients: int, output_path: str) -> list[int]:
    """
    Generate fake client data

    Args:
        n_clients (int): Numer of client to generate
        output_path (str): Path to save the client csv file

    Returns:
        list[int]: List of client IDs
    """

    countries = ["France", "Germany", "Spain", "Italy", "Belgium", 
                 "Netherland", "Switzerland", "UK", "Canada"]
    
    clients = []
    client_ids = []

    for i in range(1, n_clients + 1):
        date_inscription = fake.date_between(start_date = "-3y", end_date= "-1m")
        clients.append(
            {
                "id_client": i,
                "nom": fake.name(),
                "email": fake.email(),
                "date_inscription": date_inscription.strftime("%Y-%m-%d"),
                "pays": random.choice(countries)
            }
        )
        client_ids.append(i)

    Path(output_path).parent.mkdir(parents=True, exist_ok=True)

    with open(output_path, "w", newline="", encoding= "utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["id_client", "nom", "email", "date_inscription", "pays"])
        writer.writeheader()
        writer.writerows(clients)

    print(f"Generated Clients: {n_clients} in file {output_path} ")
    return client_ids


def generate_achats(client_ids: list[int], n_achats: int, output_path: str) -> None:
    """
    Generate fake purchase data (achats)

    Args:
        client_ids (list[int]): List of valid client IDs
        n_achats (int): Number of purchases to generate
        output_path (str): Path to save the purchases CSV file
    """
    products = [
        "Laptop", "Smartphone", "Tablet", "Headphones", "Mouse", 
        "Keyboard", "Monitor", "Webcam", "Speaker", "Charger",
        "Book", "Pen", "Notebook", "Backpack", "Water Bottle"
    ]
    
    achats = []
    
    for i in range(1, n_achats + 1):
        # Sélectionner un client aléatoire
        id_client = random.choice(client_ids)
        
        # Générer une date d'achat (entre l'inscription et aujourd'hui)
        date_achat = fake.date_between(start_date="-2y", end_date="today")
        
        # Générer un montant (entre 10 et 2000 euros)
        montant = round(random.uniform(10.0, 2000.0), 2)
        
        # Sélectionner un produit
        produit = random.choice(products)
        
        achats.append({
            "id_achat": i,
            "id_client": id_client,
            "montant": montant,
            "date_achat": date_achat.strftime("%Y-%m-%d"),
            "produit": produit
        })
    
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["id_achat", "id_client", "montant", "date_achat", "produit"])
        writer.writeheader()
        writer.writerows(achats)
    
    print(f"Generated Purchases: {n_achats} in file {output_path}")


if __name__ == "__main__":
    output_dir = Path(__file__).parent.parent / "data" / "sources"

    # Générer les clients
    clients_ids = generate_clients(
        n_clients=1500,
        output_path=str(output_dir / "clients.csv")
    )

    # Générer les achats (environ 3 achats par client en moyenne)
    generate_achats(
        client_ids=clients_ids,
        n_achats=4500,  # ~3 achats par client
        output_path=str(output_dir / "achats.csv")
    )

    print("\n✅ Génération des données terminée!")