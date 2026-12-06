# Notebook 03 — Gold: agregados prontos para BI
# Silver -> Gold. Rode no Databricks, após o notebook 02.

from pyspark.sql import functions as F

VOLUME_PATH = "/Volumes/workspace/default/credito"
SILVER_PATH = f"{VOLUME_PATH}/silver"
GOLD_PATH = f"{VOLUME_PATH}/gold"

clientes = spark.read.format("delta").load(f"{SILVER_PATH}/clientes")
emprestimos = spark.read.format("delta").load(f"{SILVER_PATH}/emprestimos")

base = emprestimos.join(clientes, "id_cliente", "inner")

# 1) Inadimplência por faixa de renda
faixa_renda = (
    F.when(F.col("renda_mensal") < 3000, "ate_3k")
    .when(F.col("renda_mensal") < 7000, "3k_a_7k")
    .otherwise("acima_7k")
)
inadimplencia = (
    base.withColumn("faixa_renda", faixa_renda)
    .groupBy("faixa_renda")
    .agg(
        F.count("*").alias("total_contratos"),
        F.sum(F.when(F.col("status") == "inadimplente", 1).otherwise(0)).alias("inadimplentes"),
        F.round(
            F.sum(F.when(F.col("status") == "inadimplente", 1).otherwise(0)) / F.count("*"),
            4,
        ).alias("taxa_inadimplencia"),
    )
)

# 2) Ticket médio e volume por produto
ticket_produto = (
    base.groupBy("produto")
    .agg(
        F.count("*").alias("total_contratos"),
        F.round(F.avg("valor_contrato"), 2).alias("ticket_medio"),
        F.round(F.sum("valor_contrato"), 2).alias("volume_total"),
    )
    .orderBy(F.desc("volume_total"))
)

# 3) Evolução mensal da carteira
evolucao = (
    base.withColumn("mes_contrato", F.date_trunc("month", F.col("data_contrato")))
    .groupBy("mes_contrato")
    .agg(
        F.count("*").alias("novos_contratos"),
        F.round(F.sum("valor_contrato"), 2).alias("valor_contratado"),
    )
    .orderBy("mes_contrato")
)

inadimplencia.write.format("delta").mode("overwrite").save(f"{GOLD_PATH}/inadimplencia_faixa_renda")
ticket_produto.write.format("delta").mode("overwrite").save(f"{GOLD_PATH}/ticket_medio_produto")
evolucao.write.format("delta").mode("overwrite").save(f"{GOLD_PATH}/evolucao_carteira_mensal")

inadimplencia.show()
ticket_produto.show()
evolucao.show(5)
