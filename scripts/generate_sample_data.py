import csv
import random
import os

# === CONFIGURATION ===
NUM_NODES = 1_000_000     # Nombre total de nœuds
NUM_EDGES = 5_000_000     # Nombre total de relations
DATA_DIR = os.path.join(os.path.dirname(__file__), "../data/raw")

# Création du dossier data/raw s'il n'existe pas
os.makedirs(DATA_DIR, exist_ok=True)

nodes_file = os.path.join(DATA_DIR, "nodes.csv")
edges_file = os.path.join(DATA_DIR, "edges.csv")


# === Génération des labels possibles ===
LABELS = ["Person", "Org", "Paper"]


# === Fonctions pour “salir” les données ===
def maybe_dirty_name(i):
    r = random.random()
    if r < 0.0005:       # 0.05% de noms vides
        return ""
    elif r < 0.001:      # 0.05% de noms None
        return None
    elif r < 0.0015:     # 0.05% doublon volontaire (même nom que i-1)
        return f"name_{max(0,i-1)}"
    return f"name_{i}"

def maybe_wrong_label():
    if random.random() < 0.001:  # 0.1% labels invalides
        return "Unknown"
    return random.choice(LABELS)


print(" Génération des fichiers de données synthétiques...")
print(f"- {NUM_NODES:,} nœuds")
print(f"- {NUM_EDGES:,} relations")

# === Génération des noeuds ===
with open(nodes_file, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["id", "label", "name"])

    for i in range(NUM_NODES):
        label = maybe_wrong_label()
        name = maybe_dirty_name(i)
        writer.writerow([i, label, name])

print(f" Fichier des nœuds généré : {nodes_file}")

# === Génération des relations ===
with open(edges_file, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["src", "dst", "type"])

    for _ in range(NUM_EDGES):
        src = random.randint(0, NUM_NODES - 1)
        dst = random.randint(0, NUM_NODES - 1)
        # Introduire quelques relations incorrectes volontairement
        if random.random() < 0.0001:
            dst = NUM_NODES + 1  # dst invalide
        while dst == src:  # éviter les boucles
            dst = random.randint(0, NUM_NODES - 1)
        writer.writerow([src, dst, "REL"])

print(f" Fichier des relations généré : {edges_file}")
print(" Données synthétiques générées avec succès !")
