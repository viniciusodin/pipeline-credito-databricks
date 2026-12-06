"""Gera dados fictícios de clientes e empréstimos para o pipeline.

Roda localmente (python src/gerar_dados_simulados.py) e grava os CSVs em data/.
Os dados incluem sujeira de propósito (duplicatas, CPF inválido, nulos,
datas invertidas) para a camada Silver ter o que limpar.
Tudo fictício: nomes e CPFs gerados aleatoriamente, sem relação com pessoas reais.
"""

import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)

PRIMEIROS = ["Ana", "Bruno", "Carla", "Diego", "Elisa", "Fabio", "Gabi",
             "Hugo", "Igor", "Julia", "Kaique", "Lara", "Marcos", "Nina",
             "Otavio", "Paula", "Rafael", "Sofia", "Tiago", "Vera"]
SOBRENOMES = ["Silva", "Santos", "Oliveira", "Souza", "Pereira", "Costa",
              "Ferreira", "Ribeiro", "Almeida", "Carvalho"]
PRODUTOS = ["pessoal", "consignado", "veiculo", "imobiliario"]
STATUS = ["ativo", "quitado", "inadimplente"]

BASE = Path(__file__).resolve().parent.parent / "data"
BASE.mkdir(exist_ok=True)


def cpf_aleatorio(valido=True):
    if not valido:
        # CPF com todos os dígitos iguais ou com tamanho errado
        return random.choice(["11111111111", "00000000000", "12345"])
    return "".join(str(random.randint(0, 9)) for _ in range(11))


def data_aleatoria(inicio, fim):
    delta = (fim - inicio).days
    return inicio + timedelta(days=random.randint(0, delta))


def gerar_clientes(n=500):
    clientes = []
    for i in range(1, n + 1):
        clientes.append({
            "id_cliente": i,
            "nome": f"{random.choice(PRIMEIROS)} {random.choice(SOBRENOMES)}",
            "cpf": cpf_aleatorio(valido=random.random() > 0.03),
            "renda_mensal": round(random.uniform(1800, 15000), 2),
            "uf": random.choice(["SP", "RJ", "MG", "PR", "BA", "RS"]),
        })
    return clientes


def gerar_emprestimos(clientes, n=1200):
    emprestimos = []
    for i in range(1, n + 1):
        cliente = random.choice(clientes)
        contrato = data_aleatoria(date(2023, 1, 1), date(2025, 11, 30))
        vencimento = contrato + timedelta(days=random.randint(180, 1825))
        valor = round(random.uniform(1000, 80000), 2)
        emprestimos.append({
            "id_emprestimo": i,
            "id_cliente": cliente["id_cliente"],
            "produto": random.choice(PRODUTOS),
            "valor_contrato": valor,
            "valor_parcela": round(valor / random.randint(12, 60), 2),
            "data_contrato": contrato.isoformat(),
            "data_vencimento": vencimento.isoformat(),
            "status": random.choice(STATUS),
        })
    # Sujeira de propósito: 5 duplicatas e 3 linhas com valor nulo
    for _ in range(5):
        emprestimos.append(dict(random.choice(emprestimos)))
    for linha in random.sample(emprestimos, 3):
        linha["valor_parcela"] = ""
    return emprestimos


def escrever(nome, linhas, campos):
    caminho = BASE / nome
    with open(caminho, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=campos)
        writer.writeheader()
        writer.writerows(linhas)
    print(f"{caminho}: {len(linhas)} linhas")


if __name__ == "__main__":
    clientes = gerar_clientes()
    emprestimos = gerar_emprestimos(clientes)
    escrever("clientes.csv", clientes,
             ["id_cliente", "nome", "cpf", "renda_mensal", "uf"])
    escrever("emprestimos.csv", emprestimos,
             ["id_emprestimo", "id_cliente", "produto", "valor_contrato",
              "valor_parcela", "data_contrato", "data_vencimento", "status"])
