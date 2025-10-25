from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import os
import pandas as pd
import subprocess
# ---------------------------
# Fonctions pour chaque étape
# ---------------------------
DATA_DIR = "/opt/airflow/data"
def seed_data(**kwargs):
    """
    Génère des données synthétiques et les place dans /data/raw.
    """
    import pandas as pd
    import os

    nodes_file = os.path.join(DATA_DIR, "raw", "nodes.csv")
    edges_file = os.path.join(DATA_DIR, "raw", "edges.csv")

    if not os.path.exists(nodes_file):
        raise FileNotFoundError(f"{nodes_file} introuvable !")
    if not os.path.exists(edges_file):
        raise FileNotFoundError(f"{edges_file} introuvable !")

    print(" Seed data ready ! : nodes ({nodes_file}), edges ({edges_file})")

def bronze(**kwargs):
    """Étape Bronze : conversion des données brutes (raw CSV) en parquet."""
    os.makedirs(f"{DATA_DIR}/bronze", exist_ok=True)
    nodes = pd.read_csv(f"{DATA_DIR}/raw/nodes.csv")
    edges = pd.read_csv(f"{DATA_DIR}/raw/edges.csv")

    nodes.to_parquet(f"{DATA_DIR}/bronze/nodes.parquet", index=False)
    edges.to_parquet(f"{DATA_DIR}/bronze/edges.parquet", index=False)
    print("Bronze data ready.")

def silver(**kwargs):
    """Étape Silver : transformations légères et sharding."""
    os.makedirs(f"{DATA_DIR}/silver", exist_ok=True)

    nodes = pd.read_parquet(f"{DATA_DIR}/bronze/nodes.parquet")
    edges = pd.read_parquet(f"{DATA_DIR}/bronze/edges.parquet")

    # Exemple : nettoyage / mise au format
    nodes["name"] = nodes["name"].str.upper()
    edges["type"] = "rel"

    # Découpage en shards pour simuler du traitement parallèle
    shard_size = max(1, len(edges) // 8)
    for i in range(8):
        shard_path = f"{DATA_DIR}/silver/shard_{i}"
        os.makedirs(shard_path, exist_ok=True)
        edges.iloc[i*shard_size:(i+1)*shard_size].to_parquet(f"{shard_path}/edges.parquet", index=False)

    nodes.to_parquet(f"{DATA_DIR}/silver/nodes.parquet", index=False)
    print(" Silver data ready.")


def gold(**kwargs):
    """Étape Gold : préparation des fichiers CSV pour import Neo4j."""
    os.makedirs(f"{DATA_DIR}/gold/edges", exist_ok=True)
    os.makedirs(f"{DATA_DIR}/gold/nodes", exist_ok=True)

    # Charger tous les shards silver et les convertir en CSV
    all_edges = []
    for i in range(8):
        shard_file = f"{DATA_DIR}/silver/shard_{i}/edges.parquet"
        if os.path.exists(shard_file):
            edges = pd.read_parquet(shard_file)
            edges.to_csv(f"{DATA_DIR}/gold/edges/edges_shard_{i}.csv", index=False)
            all_edges.append(edges)

    if all_edges:
        pd.concat(all_edges).to_csv(f"{DATA_DIR}/gold/edges/edges_all.csv", index=False)

    # Convertir les nodes
    nodes = pd.read_parquet(f"{DATA_DIR}/silver/nodes.parquet")
    nodes.to_csv(f"{DATA_DIR}/gold/nodes/nodes.csv", index=False)

    print(" Gold data ready.")



def import_neo4j_script(**kwargs):
    subprocess.run(["/opt/airflow/scripts/neo4j_bulk_import.sh"], check=True)


# ---------------------------
# DAG Airflow
# ---------------------------

with DAG(
    dag_id="ingest_kg",
    start_date=datetime(2025, 10, 23),
    schedule_interval=None,
    catchup=False,
    tags=["knowledge_graph"],
) as dag:

    t_seed = PythonOperator(
        task_id="seed",
        python_callable=seed_data
    )

    t_bronze = PythonOperator(
        task_id="bronze",
        python_callable=bronze
    )

    t_silver = PythonOperator(
        task_id="silver",
        python_callable=silver
    )

    t_gold = PythonOperator(
        task_id="gold",
        python_callable=gold
    )

    # import offline Neo4j
    t_import_neo4j = PythonOperator(
        task_id="import_neo4j",
        python_callable=import_neo4j_script,
    )

    # ---------------------------
    # Définition des dépendances
    # ---------------------------
    t_seed >> t_bronze >> t_silver >> t_gold >> t_import_neo4j
