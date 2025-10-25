import pandas as pd
import glob

# Chemin vers les shards
shards = sorted(glob.glob("./data/gold/edges/edges_shard_*.csv"))

# Lire et concaténer tous les shards
df_list = []
for f in shards:
    df = pd.read_csv(f)      
    df_list.append(df)

edges_all = pd.concat(df_list, ignore_index=True)

# Sauvegarder dans un seul fichier
edges_all.to_csv("./data/gold/edges/edges_all.csv", index=False)
