# Notebook 01 — Bronze: ingestão dos CSVs brutos para Delta
# Rode no Databricks. Ajuste VOLUME_PATH para o seu workspace.

VOLUME_PATH = "/Volumes/workspace/default/credito"
BRONZE_PATH = f"{VOLUME_PATH}/bronze"

clientes_bronze = (
    spark.read.option("header", "true").option("inferSchema", "true")
    .csv(f"{VOLUME_PATH}/entrada/clientes.csv")
)

emprestimos_bronze = (
    spark.read.option("header", "true").option("inferSchema", "true")
    .csv(f"{VOLUME_PATH}/entrada/emprestimos.csv")
)

# Bronze = dado cru, sem nenhuma transformação. Só o formato muda (CSV -> Delta).
clientes_bronze.write.format("delta").mode("overwrite").save(f"{BRONZE_PATH}/clientes")
emprestimos_bronze.write.format("delta").mode("overwrite").save(f"{BRONZE_PATH}/emprestimos")

print(f"clientes bronze: {clientes_bronze.count()} linhas")
print(f"emprestimos bronze: {emprestimos_bronze.count()} linhas")
