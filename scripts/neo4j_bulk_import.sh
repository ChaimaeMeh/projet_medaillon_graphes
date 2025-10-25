#!/bin/bash
set -e
set -x

LOG_FILE="/opt/airflow/logs/neo4j_import_debug.log"
exec > >(tee -a "$LOG_FILE") 2>&1

# === CONFIG ===
SILVER_DIR="/opt/airflow/data/silver"
GOLD_DIR="/opt/airflow/data/gold"

mkdir -p "$GOLD_DIR/nodes"
mkdir -p "$GOLD_DIR/edges"

echo " Export des nodes vers CSV..."
python3 - <<'EOF'
import pandas as pd
import os

silver_nodes = os.path.join("/opt/airflow/data/silver", "nodes.parquet")
gold_nodes = os.path.join("/opt/airflow/data/gold", "nodes", "nodes.csv")

if not os.path.exists(silver_nodes):
    raise FileNotFoundError(f"{silver_nodes} introuvable !")

df_nodes = pd.read_parquet(silver_nodes)
df_nodes = df_nodes.rename(columns={
    "id": "id:ID",
    "name": "name",
    "label": "label"
})
df_nodes.to_csv(gold_nodes, index=False)
print(f" Nodes exportés : {len(df_nodes)} lignes")
EOF

# === Export Edges ===
echo " Export des edges vers CSV..."
for shard in {0..7}; do
python3 - "$shard" <<'EOF'
import sys
import pandas as pd
import os

shard_id = int(sys.argv[1])

silver_edges = os.path.join("/opt/airflow/data/silver", f"shard_{shard_id}", "edges.parquet")
gold_edges = os.path.join("/opt/airflow/data/gold", "edges", f"edges_shard_{shard_id}.csv")

if not os.path.exists(silver_edges):
    print(f" Fichier {silver_edges} introuvable, skipping shard {shard_id}")
    sys.exit(0)

df_edges = pd.read_parquet(silver_edges)
df_edges = df_edges.rename(columns={
    "src": ":START_ID",
    "dst": ":END_ID",
    "type": "type"
})
df_edges.to_csv(gold_edges, index=False)
print(f" Edges shard {shard_id} exportés : {len(df_edges)} lignes")
EOF
done

echo " Export Gold terminé !"

echo "=== Fusion des fichiers edges ==="
cat "$GOLD_DIR"/edges/edges_shard_*.csv > "$GOLD_DIR"/edges/edges_all.csv


# === IMPORT NEO4J ===
echo "=== Arrêt du conteneur Neo4j ==="
docker stop proj_neo4j || true

echo "=== Suppression ancienne base Neo4j ==="
docker volume rm -f neo4j_data || true

echo "=== Vérification fichiers avant import ==="
ls -lh "$GOLD_DIR/nodes/nodes.csv"
ls -lh "$GOLD_DIR/edges/edges_all.csv" || echo " edges_all.csv non trouvé, concaténation à vérifier"

echo "=== Import Neo4j Offline ==="
docker run --rm \
    -v "$GOLD_DIR":/import \
    -v neo4j_data:/data \
    neo4j:5.11.0 \
    neo4j-admin database import full \
        --overwrite-destination=true \
        --id-type=INTEGER \
        --nodes=Entity=/import/nodes/nodes.csv \
        --relationships=REL=/import/edges/edges_all.csv

echo "=== Redémarrage de Neo4j ==="
docker start proj_neo4j

echo "Import complet dans Neo4j terminé !"
