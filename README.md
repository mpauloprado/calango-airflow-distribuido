# Calango Investimentos: Airflow distribuído com escala automática

Atividade 02 da disciplina Orquestração de Workflows (Pós-graduação em Engenharia de IA e MLOps, PUC Minas).

Airflow 2.10.3 com **CeleryExecutor**, separado em duas "máquinas" (projetos Docker Compose), capturando
**users**, **products** e **carts** da [FakeStore API](https://fakestoreapi.com/docs) em paralelo. Os workers podem ser
fixos, dinâmicos (`--scale`) ou controlados por um **autoscaler** que mantém entre 1 e 5 workers conforme a fila.

**Relatório com todas as etapas e evidências:** [docs/relatorio.md](docs/relatorio.md) (PDF em
[docs/relatorio_atividade02.pdf](docs/relatorio_atividade02.pdf)).

## Estrutura

```
Dockerfile                          imagem única do Airflow, com a DAG dentro (scheduler e workers)
dags/calango_fakestore.py           DAG (TaskFlow): 3 capturas em paralelo -> resumo
maquina-scheduler/
  docker-compose.yml                postgres, redis, airflow-init, webserver (8080), scheduler, flower (5555)
  sql/init.sql                      banco "calango", schema marketplace (users, products, cart_items, capturas)
maquina-workers/
  docker-compose-fixos.yml          3 workers fixos (worker-1, worker-2, worker-3)
  docker-compose-dinamico.yml       1 serviço de worker, quantidade escolhida com --scale
  docker-compose-autoscaler.yml     autoscaler (projeto separado)
  autoscaler/autoscaler.sh          lógica: tasks queued+running -> ceil(tasks / 2), entre 1 e 5
scripts/pico.sh                     dispara N execuções ao mesmo tempo (padrão: 5, com 20 s por captura)
scripts/grafico.py                  gera o gráfico da escala automática a partir das amostras
docs/                               relatório, evidências (prints, saídas de terminal, amostras)
```

## Como rodar

Pré-requisito: Docker com Docker Compose (testado no Linux). Portas livres: 8080, 5555, 5432 e 6379.

```bash
cd maquina-scheduler
docker compose up -d --build            # sobe a máquina do scheduler e constrói a imagem
cd ../maquina-workers
docker compose -f docker-compose-dinamico.yml up -d --scale airflow-worker=1
docker compose -f docker-compose-autoscaler.yml up -d --build
docker compose -f docker-compose-autoscaler.yml logs -f    # acompanha as decisões do autoscaler
```

Em outro terminal, na raiz do projeto, simule o pico:

```bash
sh scripts/pico.sh 5 20
```

- Airflow: http://localhost:8080 (usuário `admin`, senha `admin`).
- Flower: http://localhost:5555.
- O passo a passo de workers fixos, dinâmicos e da redução para 2 está na seção 8 do relatório.

Para derrubar tudo: na pasta `maquina-workers`, `down` no autoscaler e nos workers; depois `docker compose down -v` na
pasta `maquina-scheduler` (a máquina do scheduler sobe primeiro e desce por último, porque ela cria a rede e o volume de logs).

Senhas e chaves dos composes são de laboratório.
