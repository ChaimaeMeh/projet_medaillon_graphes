import great_expectations as gx
import pandas as pd

# --- Chargement des données ---
nodes_df = pd.read_parquet("data/bronze/nodes.parquet")
edges_df = pd.read_parquet("data/bronze/edges.parquet")

# --- Création du contexte GX ---
context = gx.get_context()

# --- Création de la datasource Pandas ---
datasource = context.data_sources.add_pandas(name="pandas_datasource")


# --- Fonction utilitaire pour récupérer la ou les colonnes d'une expectation ---
def get_columns(res):
    kwargs = getattr(res.expectation_config, "kwargs", {})
    if "column" in kwargs:
        return kwargs["column"]
    if "column_list" in kwargs:
        return ", ".join(kwargs["column_list"])
    return None


# === NODES ===
nodes_asset = datasource.add_dataframe_asset(name="nodes_asset")
nodes_batch_definition = nodes_asset.add_batch_definition_whole_dataframe("nodes_batch")
nodes_batch = nodes_batch_definition.get_batch(batch_parameters={"dataframe": nodes_df})

# Création d’une suite d’expectations pour nodes
nodes_suite = gx.ExpectationSuite(name="nodes_suite")
context.suites.add(nodes_suite)
nodes_validator = context.get_validator(
    batch=nodes_batch,
    expectation_suite=nodes_suite
)

nodes_validator.expect_column_values_to_be_unique(column="id")

# === Vérification des méthodes dynamiques ===
print("Nodes Validator a expect_column_values_to_be_unique ?",
      hasattr(nodes_validator, "expect_column_values_to_be_unique"))


# === EDGES ===
edges_asset = datasource.add_dataframe_asset(name="edges_asset")
edges_batch_definition = edges_asset.add_batch_definition_whole_dataframe("edges_batch")
edges_batch = edges_batch_definition.get_batch(batch_parameters={"dataframe": edges_df})

edges_suite = gx.ExpectationSuite(name="edges_suite")
context.suites.add(edges_suite)
edges_validator = context.get_validator(
    batch=edges_batch,
    expectation_suite=edges_suite
)

edges_validator.expect_column_values_to_not_be_null(column="src")
edges_validator.expect_column_values_to_not_be_null(column="dst")


print("Edges Validator a expect_column_values_to_not_be_null ?",
      hasattr(edges_validator, "expect_column_values_to_not_be_null"))
print(" Expectations créées avec succès !")

# --- Validation des nodes ---
print("=== Validation des nodes ===")
nodes_results = nodes_validator.validate()
for res in nodes_results.results:
    status = "OK" if res.success else "ÉCHEC"

    # Récupérer le type d'expectation de manière sûre
    exp_type = getattr(res.expectation_config, "expectation_type", None)
    if exp_type is None:
        # fallback selon la version GX
        exp_type = res.expectation_config.to_json_dict().get("expectation_type", "(type inconnu)")

    # Récupérer la ou les colonnes
    kwargs = getattr(res.expectation_config, "kwargs", {})
    if "column" in kwargs:
        col = kwargs["column"]
    elif "column_list" in kwargs:
        col = ", ".join(kwargs["column_list"])
    else:
        col = "(pas de colonne)"

    print(f"{status} — {exp_type} sur {col}")

# --- Validation des edges ---
print("\n=== Validation des edges ===")
edges_results = edges_validator.validate()
for res in edges_results.results:
    status = "OK" if res.success else "ÉCHEC"
    
    exp_type = getattr(res.expectation_config, "expectation_type", None)
    if exp_type is None:
        exp_type = res.expectation_config.to_json_dict().get("expectation_type", "(type inconnu)")

    kwargs = getattr(res.expectation_config, "kwargs", {})
    if "column" in kwargs:
        col = kwargs["column"]
    elif "column_list" in kwargs:
        col = ", ".join(kwargs["column_list"])
    else:
        col = "(pas de colonne)"
    
    print(f"{status} — {exp_type} sur {col}")




print("\n Contrôle qualité terminé !")
