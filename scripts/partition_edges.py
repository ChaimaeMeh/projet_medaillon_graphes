import os
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

# === CONFIG ===
NUM_SHARDS = 8
RAW_DIR = os.path.join(os.path.dirname(__file__), "../data/bronze")
SILVER_DIR = os.path.join(os.path.dirname(__file__), "../data/silver")
os.makedirs(SILVER_DIR, exist_ok=True)

# --- COPIE DES NODES TEL QUEL ---
nodes_df = pd.read_parquet(os.path.join(RAW_DIR, "nodes.parquet"))
nodes_df.to_parquet(os.path.join(SILVER_DIR, "nodes.parquet"), index=False)
valid_nodes = set(nodes_df["id"])
print(f"Nodes copiés: {len(nodes_df)} rows")

# --- PARTITIONNEMENT DES EDGES ---
edges_file = os.path.join(RAW_DIR, "edges.parquet")
dataset = ds.dataset(edges_file, format="parquet")

# Nettoyage + partitionnement
table_iter = dataset.to_table().to_batches()  # PyArrow batches
shard_rows = {i: [] for i in range(NUM_SHARDS)}
total_rows = 0

for batch in table_iter:
    df = batch.to_pandas()
    # Nettoyage
    df = df.drop_duplicates()
    df = df.dropna(subset=["src", "dst"])
    df = df[df["src"].isin(valid_nodes) & df["dst"].isin(valid_nodes)]

    # Partitionnement
    for shard_id in range(NUM_SHARDS):
        shard_df = df[df.index % NUM_SHARDS == shard_id]
        if not shard_df.empty:
            shard_rows[shard_id].append(shard_df)
            total_rows += len(shard_df)

# Écriture des shards
for shard_id, dfs in shard_rows.items():
    if dfs:
        shard_path = os.path.join(SILVER_DIR, f"shard={shard_id}")
        os.makedirs(shard_path, exist_ok=True)
        final_df = pd.concat(dfs, ignore_index=True)
        final_df.to_parquet(os.path.join(shard_path, "edges.parquet"), index=False)

print(f"Partitionnement terminé: {total_rows} edges répartis sur {NUM_SHARDS} shards")
