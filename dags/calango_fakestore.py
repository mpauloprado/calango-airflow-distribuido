"""
Calango Investimentos - captura do marketplace (FakeStore API)

Todo dia às 06:00 (horário de Brasília) captura users, products e carts da FakeStore API,
EM PARALELO, e grava cada entidade na sua tabela no PostgreSQL (schema marketplace).

  capturar_users    ┐
  capturar_products ├─> resumo
  capturar_carts    ┘

- Cada captura é uma task independente: com CeleryExecutor, cada uma pode rodar num worker diferente.
- O parâmetro "espera_segundos" simula uma captura demorada (pico da Black Friday). Padrão: 0.
- XCom só com dados pequenos: cada captura devolve quantos registros gravou e em qual worker rodou.
- Gravação idempotente (UPSERT pela chave da API): rodar de novo atualiza, não duplica.
"""
import socket
import time
from datetime import timedelta

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

API = "https://fakestoreapi.com"
CONEXAO = "calango_db"


def buscar(endpoint):
    """GET na FakeStore. Erro de rede ou HTTP vira exceção, e o Airflow faz o retry."""
    resposta = requests.get(f"{API}/{endpoint}", timeout=30)
    resposta.raise_for_status()
    dados = resposta.json()
    print(f"{len(dados)} registros recebidos de /{endpoint}")
    return dados


def esperar():
    """Espera simulada (parâmetro da execução), para gerar carga nos workers."""
    segundos = int(get_current_context()["params"]["espera_segundos"])
    if segundos:
        print(f"Simulando captura demorada: {segundos} s")
        time.sleep(segundos)


def gravar(sql, linhas, endpoint):
    """Grava as linhas e registra a captura (quem rodou, quando e quantos registros)."""
    contexto = get_current_context()
    worker = socket.gethostname()
    conn = PostgresHook(postgres_conn_id=CONEXAO).get_conn()
    try:
        with conn, conn.cursor() as cur:
            execute_values(cur, sql, linhas)
            cur.execute(
                """INSERT INTO marketplace.capturas (run_id, endpoint, registros, worker)
                   VALUES (%s, %s, %s, %s)
                   ON CONFLICT (run_id, endpoint) DO UPDATE
                   SET registros = EXCLUDED.registros, worker = EXCLUDED.worker, capturado_em = NOW()""",
                (contexto["run_id"], endpoint, len(linhas), worker),
            )
    finally:
        conn.close()
    print(f"{len(linhas)} registros de /{endpoint} gravados pelo worker {worker}")
    return {"endpoint": endpoint, "registros": len(linhas), "worker": worker}


@dag(
    dag_id="calango_fakestore",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=10,  # o pico simulado dispara 5 execuções ao mesmo tempo
    params={"espera_segundos": Param(0, type="integer", minimum=0, maximum=300)},
    default_args={
        "retries": 3,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
    },
    tags=["calango", "fakestore", "atividade02"],
    doc_md=__doc__,
)
def calango_fakestore():

    @task
    def capturar_users():
        usuarios = buscar("users")
        esperar()
        linhas = sorted(
            (u["id"], u["email"], u["username"], u["name"]["firstname"], u["name"]["lastname"],
             u["address"]["city"])
            for u in usuarios
        )
        return gravar(
            """INSERT INTO marketplace.users (id, email, username, primeiro_nome, sobrenome, cidade) VALUES %s
               ON CONFLICT (id) DO UPDATE SET email = EXCLUDED.email, username = EXCLUDED.username,
                 primeiro_nome = EXCLUDED.primeiro_nome, sobrenome = EXCLUDED.sobrenome,
                 cidade = EXCLUDED.cidade, atualizado_em = NOW()""",
            linhas, "users",
        )

    @task
    def capturar_products():
        produtos = buscar("products")
        esperar()
        linhas = sorted(
            (p["id"], p["title"], p["price"], p["category"], p["rating"]["rate"], p["rating"]["count"])
            for p in produtos
        )
        return gravar(
            """INSERT INTO marketplace.products (id, titulo, preco, categoria, nota, avaliacoes) VALUES %s
               ON CONFLICT (id) DO UPDATE SET titulo = EXCLUDED.titulo, preco = EXCLUDED.preco,
                 categoria = EXCLUDED.categoria, nota = EXCLUDED.nota, avaliacoes = EXCLUDED.avaliacoes,
                 atualizado_em = NOW()""",
            linhas, "products",
        )

    @task
    def capturar_carts():
        carrinhos = buscar("carts")
        esperar()
        # um registro por item do carrinho: (carrinho, usuário, data, produto, quantidade).
        # O dicionário evita o mesmo produto duas vezes no mesmo carrinho (o UPSERT não aceita repetição)
        itens = {
            (c["id"], item["productId"]): (c["id"], c["userId"], c["date"], item["productId"], item["quantity"])
            for c in carrinhos
            for item in c["products"]
        }
        linhas = sorted(itens.values())
        return gravar(
            """INSERT INTO marketplace.cart_items (cart_id, user_id, data_carrinho, product_id, quantidade) VALUES %s
               ON CONFLICT (cart_id, product_id) DO UPDATE SET user_id = EXCLUDED.user_id,
                 data_carrinho = EXCLUDED.data_carrinho, quantidade = EXCLUDED.quantidade, atualizado_em = NOW()""",
            linhas, "carts",
        )

    @task
    def resumo(users, products, carts):
        for captura in (users, products, carts):
            print(f"/{captura['endpoint']}: {captura['registros']} registros (worker {captura['worker']})")

    # As três capturas não dependem uma da outra: o scheduler manda as três para a fila ao mesmo tempo
    resumo(capturar_users(), capturar_products(), capturar_carts())


calango_fakestore()
