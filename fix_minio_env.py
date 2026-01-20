#!/usr/bin/env python3
"""
Script pour corriger les credentials MinIO dans le fichier .env
"""
import os
from pathlib import Path

def fix_minio_env():
    """Corrige ou crée le fichier .env avec les bons credentials MinIO."""
    env_path = Path(__file__).parent / ".env"
    
    # Credentials par défaut correspondant à docker-compose.yml
    minio_access_key = "minioadmin"
    minio_secret_key = "minioadmin"
    
    # Lire le fichier .env existant s'il existe
    env_vars = {}
    if env_path.exists():
        print(f"📖 Lecture du fichier .env existant...")
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, value = line.split("=", 1)
                    env_vars[key.strip()] = value.strip()
    
    # Mettre à jour les credentials MinIO
    old_access = env_vars.get("MINIO_ACCESS_KEY", "non défini")
    old_secret = env_vars.get("MINIO_SECRET_KEY", "non défini")
    
    env_vars["MINIO_ACCESS_KEY"] = minio_access_key
    env_vars["MINIO_SECRET_KEY"] = minio_secret_key
    
    # Écrire le fichier .env
    print(f"✏️  Mise à jour du fichier .env...")
    with open(env_path, "w", encoding="utf-8") as f:
        f.write("# MinIO Configuration\n")
        f.write("# Ces valeurs correspondent à docker-compose.yml\n")
        f.write(f"MINIO_ACCESS_KEY={minio_access_key}\n")
        f.write(f"MINIO_SECRET_KEY={minio_secret_key}\n")
        f.write("\n")
        
        # Écrire les autres variables (sauf celles qu'on vient de mettre à jour)
        for key, value in env_vars.items():
            if key not in ["MINIO_ACCESS_KEY", "MINIO_SECRET_KEY"]:
                f.write(f"{key}={value}\n")
    
    print(f"✅ Fichier .env mis à jour!")
    if old_access != minio_access_key or old_secret != minio_secret_key:
        print(f"   MINIO_ACCESS_KEY: '{old_access}' → '{minio_access_key}'")
        print(f"   MINIO_SECRET_KEY: '{old_secret}' → '{minio_secret_key}'")
    else:
        print(f"   Les credentials étaient déjà corrects.")
    print(f"\n💡 Vous pouvez maintenant tester avec: python flows/config.py")

if __name__ == "__main__":
    fix_minio_env()
