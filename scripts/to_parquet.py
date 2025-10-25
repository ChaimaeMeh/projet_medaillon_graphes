import os
import pandas as pd

# === CONFIGURATION ===
RAW_DIR = os.path.join(os.path.dirname(__file__), "../data/raw")
BRONZE_DIR = os.path.join(os.path.dirname(__file__), "../data/bronze")

# Création du dossier bronze s'il n'existe pas
os.makedirs(BRONZE_DIR, exist_ok=True)

print("Conversion CSV -> Parquet (niveau Bronze)")

# Liste des fichiers CSV à convertir
csv_files = [f for f in os.listdir(RAW_DIR) if f.endswith(".csv")]

for file in csv_files:
    csv_path = os.path.join(RAW_DIR, file)
    parquet_path = os.path.join(BRONZE_DIR, file.replace(".csv", ".parquet"))

    print(f"Lecture du fichier : {file}")
    df = pd.read_csv(csv_path)

    print(f" Conversion en Parquet : {parquet_path}")
    df.to_parquet(parquet_path, index=False)

print(" Conversion terminée ! Les fichiers Parquet sont dans data/bronze/")
