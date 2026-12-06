# Pipeline de Crédito — Engenharia de Dados com Medallion

Pipeline de engenharia de dados em **PySpark + Delta Lake** que simula a carteira de
crédito de um banco fictício e a transforma em três camadas (Bronze → Silver → Gold),
no padrão **Medallion** usado no Databricks.

> Dados 100% simulados e fictícios. Nenhum dado real de cliente, CPF ou empresa.

## O que o pipeline faz

| Camada | O que entra | O que sai |
|---|---|---|
| **Bronze** | CSVs brutos gerados pelo simulador | Dados crus em Delta, sem alteração |
| **Silver** | Bronze | Dados limpos + regras de qualidade + tabela de quarentena |
| **Gold** | Silver | Agregados prontos para BI: inadimplência, ticket médio, evolução da carteira |

## Regras de qualidade de dados (Silver)

- CPF válido: 11 dígitos, não pode ter todos os dígitos iguais
- Sem duplicatas de empréstimo (mesmo `id_emprestimo`)
- `valor_parcela` e `renda_mensal` maiores que zero
- `data_contrato` anterior ou igual a `data_vencimento`
- Linhas rejeitadas vão para a tabela de **quarentena**, com o motivo da rejeição

## Tabelas Gold

- `gold_inadimplencia_faixa_renda` — taxa de inadimplência por faixa de renda
- `gold_ticket_medio_produto` — ticket médio e volume por produto (pessoal, consignado, veículo, imobiliário)
- `gold_evolucao_carteira_mensal` — saldo e contratos ativos por mês

## Estrutura

```
pipeline-credito-databricks/
├── README.md
├── notebooks/
│   ├── 01_bronze_ingestao.py      # CSV → Delta Bronze
│   ├── 02_silver_limpeza_dq.py    # Bronze → Delta Silver + quarentena
│   └── 03_gold_agregacoes.py      # Silver → Delta Gold
├── src/
│   └── gerar_dados_simulados.py   # gera os CSVs brutos (fictícios)
└── data/
    └── amostra_emprestimos.csv    # amostra pequena, fictícia
```

## Como rodar (Databricks)

1. Suba o cluster (qualquer runtime com Spark 3.x e Delta).
2. Rode `src/gerar_dados_simulados.py` localmente para gerar os CSVs em `data/`.
3. Suba os CSVs para um volume (ex.: `/Volumes/workspace/default/credito/bronze/`).
4. Rode os notebooks em ordem: `01_bronze` → `02_silver` → `03_gold`.
5. Os caminhos de leitura/escrita ficam no topo de cada notebook — ajuste para o seu workspace.

## Stack

Python · PySpark · Delta Lake · Databricks · SQL

## Autor

Vinicius Vasconcelos Pereira — ex-gerente bancário (12 anos) em transição para
engenharia de dados. Projeto de portfólio.
