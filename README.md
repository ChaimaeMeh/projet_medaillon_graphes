# Architecture Médaillon x Graphes de connaissances

Ce projet implémente une **pipeline de données complète** pour construire et ingérer un **graphe de connaissances** à grande échelle, en suivant l’architecture Médaillon : Bronze → Silver → Gold.

La pipeline est orchestrée avec **Airflow**, et les données finales sont importées dans **Neo4j**.  

---

## Structure du projet

```text
Projet_medaillon_graphes/
├── dags/                  # DAG Airflow
│   └── ingest_kg.py       # Pipeline principale
├── data/                  # Données brutes
│   └── raw/               # CSV générés par seed ou scripts
├── bronze/                # Parquet brut (CSV -> Parquet)
├── silver/                # Partitionnement des edges (8 shards)
├── gold/                  # CSV prêts pour import Neo4j
│   ├── edges/
│   └── nodes/
├── logs/                  # Logs Airflow et scripts
├── quality/               # Validation des données (Great Expectations)
│   └── gx_checkpoint.py
├── schema/                # Contraintes Neo4j et ontologie RDF
│   └── neo4j-schema.cypher
├── scripts/               # Scripts de génération et transformation
│   ├── generate_sample_data.py
│   ├── to_parquet.py
│   ├── partition_edges.py
│   ├── fusion_partion.py
│   └── neo4j_bulk_import.sh
├── docker-compose.yaml    # Services (Neo4j, Airflow, etc.)
├── Makefile               # Commandes pratiques
├── README.md              # Documentation
└── .gitignore             # Ignorer data, venv, etc.
```

---

## Installation & Démarrage

1. Construire et lancer les services avec Docker :

```bash
docker-compose up -d
```

2. Accéder aux UIs :
- Airflow : [http://localhost:8080](http://localhost:8080)  
- Neo4j : [http://localhost:7474](http://localhost:7474)  

3. Lancer le DAG `ingest_kg` depuis Airflow ou CLI :

```bash
airflow dags trigger ingest_kg
```

---

## Pipeline de traitement

1. **Seed** : génération de données synthétiques (nodes et edges) dans `data/raw/`.  
2. **Bronze** : conversion CSV → Parquet (`bronze/`).  
3. **Silver** : nettoyage et partitionnement des edges en 8 shards (`silver/shard_X/`).  
4. **Gold** : export CSV pour Neo4j (`gold/`) et import via `neo4j_bulk_import.sh`.  

Chaque étape est orchestrée par Airflow et assure la dépendance entre les couches.

---

## Stack technique

| Composant      | Rôle                  | Port       |
| -------------- | --------------------- | ---------- |
| Neo4j          | Base graphe           | 7474, 7687 |
| Apache Airflow | Orchestration         | 8080       |

---

## Notes

* Les dossiers volumineux (`bronze/`, `silver/`, `gold/`) et les environnements virtuels (`venv`, `venv_gx`) sont ignorés par `.gitignore`.  
* Pour tester sur des machines avec moins de RAM, réduisez le nombre de nodes/edges dans `generate_sample_data.py`.  
* Les logs sont disponibles dans `logs/` pour débogage.  

---

## Auteur

* Chaimae Mehdaoui  
