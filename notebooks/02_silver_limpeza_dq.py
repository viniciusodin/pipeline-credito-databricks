# Notebook 02 — Silver: limpeza + regras de qualidade de dados (DQ)
# Bronze -> Silver. Linhas rejeitadas vão para a quarentena, com o motivo.
# Rode no Databricks, após o notebook 01.

from pyspark.sql import functions as F

VOLUME_PATH = "/Volumes/workspace/default/credito"
BRONZE_PATH = f"{VOLUME_PATH}/bronze"
SILVER_PATH = f"{VOLUME_PATH}/silver"

clientes = spark.read.format("delta").load(f"{BRONZE_PATH}/clientes")
emprestimos = spark.read.format("delta").load(f"{BRONZE_PATH}/emprestimos")

# --- Regras de DQ para clientes ---
# CPF válido: 11 dígitos e não pode ter todos os dígitos iguais.
cpf_valido = (
    (F.length(F.col("cpf")) == 11)
    & (~F.col("cpf").rlike(r"^(\d)\1{10}$"))
)

clientes_ok = clientes.filter(cpf_valido & F.col("renda_mensal").isNotNull()
                             & (F.col("renda_mensal") > 0))
clientes_quarentena = clientes.filter(~(cpf_valido & F.col("renda_mensal").isNotNull()
                                        & (F.col("renda_mensal") > 0))) \
    .withColumn("motivo_rejeicao", F.lit("cpf_invalido_ou_renda_invalida"))

# --- Regras de DQ para empréstimos ---
emprestimos = emprestimos.withColumn(
    "data_contrato", F.to_date("data_contrato")
).withColumn(
    "data_vencimento", F.to_date("data_vencimento")
)

regras = (
    F.col("valor_parcela").isNotNull()
    & (F.col("valor_parcela") > 0)
    & F.col("data_contrato").isNotNull()
    & F.col("data_vencimento").isNotNull()
    & (F.col("data_contrato") <= F.col("data_vencimento"))
)

# Sem duplicatas: fica a primeira ocorrência de cada id_emprestimo.
emprestimos_sem_dup = emprestimos.dropDuplicates(["id_emprestimo"])
emprestimos_ok = emprestimos_sem_dup.filter(regras)
emprestimos_quarentena = emprestimos_sem_dup.filter(~regras) \
    .withColumn("motivo_rejeicao", F.lit("valor_ou_data_invalida"))

# --- Escrita ---
clientes_ok.write.format("delta").mode("overwrite").save(f"{SILVER_PATH}/clientes")
emprestimos_ok.write.format("delta").mode("overwrite").save(f"{SILVER_PATH}/emprestimos")
clientes_quarentena.write.format("delta").mode("overwrite") \
    .save(f"{SILVER_PATH}/quarentena_clientes")
emprestimos_quarentena.write.format("delta").mode("overwrite") \
    .save(f"{SILVER_PATH}/quarentena_emprestimos")

print(f"clientes silver: {clientes_ok.count()} | quarentena: {clientes_quarentena.count()}")
print(f"emprestimos silver: {emprestimos_ok.count()} | quarentena: {emprestimos_quarentena.count()}")
