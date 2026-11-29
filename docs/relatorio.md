# Atividade 02 — Airflow Distribuído (Calango Investimentos)

Orquestração de Workflows — Pós-graduação em Engenharia de Inteligência Artificial e MLOps (PUC Minas)

## 1. Problema e solução

Na Black Friday o volume do marketplace foi 8 vezes maior, concentrado entre 20h e 23h. Com 2 workers fixos as tasks
ficaram mais de uma hora na fila; com 5 workers o dia inteiro, a maior parte do tempo a capacidade ficaria ociosa.

A solução é um Airflow distribuído com **CeleryExecutor**, em que a quantidade de workers acompanha a fila:

- a **máquina do scheduler** concentra Postgres, Redis (fila do Celery), webserver, scheduler e Flower;
- a **máquina dos workers** só executa tasks. Os workers podem ser fixos (3), dinâmicos (`--scale`) ou controlados por
  um **autoscaler** que olha a fila e mantém entre 1 e 5 workers;
- a DAG captura **users**, **products** e **carts** da FakeStore API **em paralelo** e grava cada entidade na sua
  tabela, no banco `calango` (schema `marketplace`), separado do banco interno do Airflow.

```
 MÁQUINA DO SCHEDULER                                MÁQUINA DOS WORKERS
 ┌──────────────────────────────────────┐           ┌─────────────────────────────────────┐
 │ webserver :8080   flower :5555       │           │ autoscaler ── lê a fila no Postgres  │
 │ scheduler ──publica tasks──> redis ──┼── fila ──>│   └─ docker compose --scale (1 a 5)  │
 │ postgres: airflow (metadados)        │<─ estado ─┤ worker 1 ... worker N                │
 │           calango.marketplace.*      │<─ dados ──┤ (celery worker -q default, 2 vagas)  │
 └──────────────────────────────────────┘           └─────────────────────────────────────┘
```

Nesta entrega as duas "máquinas" rodam no mesmo computador, em projetos Docker Compose separados ligados pela rede
`calango-net`. Em máquinas reais bastaria trocar `postgres` e `redis` pelo IP da máquina do scheduler.

Uma decisão de projeto: o código da DAG vai **dentro da imagem** (`calango-airflow:1.0`), que é usada pelo scheduler e
por todos os workers. Assim todo worker executa exatamente o mesmo código, sem depender de pasta compartilhada.

## 2. O pipeline

Arquivo `dags/calango_fakestore.py`:

- **TaskFlow API:** `@dag` e `@task`. As dependências saem da chamada das funções:
  `resumo(capturar_users(), capturar_products(), capturar_carts())`. As três capturas não dependem uma da outra, então
  o scheduler manda as três para a fila ao mesmo tempo, e cada uma pode rodar num worker diferente.
- **XCom só com dados pequenos:** cada captura grava os dados no Postgres e devolve, pelo `return`, apenas
  `{endpoint, registros, worker}`. O `resumo` recebe esses três dicionários.
- **Fuso e agendamento:** `pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo")`, `schedule="0 6 * * *"` e
  `catchup=False`.
- **Armazenamento:** uma tabela por entidade (`users`, `products`, `cart_items`), com UPSERT pela chave da API, e a
  tabela `capturas`, que registra qual worker fez cada captura em cada execução.
- **Resiliência:** 3 retries com backoff exponencial.
- **Pico simulado:** o parâmetro `espera_segundos` (padrão 0) faz cada captura esperar N segundos, como se a API
  estivesse lenta. O script `scripts/pico.sh` dispara 5 execuções ao mesmo tempo com 20 s de espera.

Sem nenhum worker de pé, as três capturas ficam em `queued`, esperando na fila:

![Graph sem workers](evidencias/01_sem_workers_graph.png)

## 3. Etapa 1 — três workers fixos

`maquina-workers/docker-compose-fixos.yml` tem um serviço por worker (`worker-1`, `worker-2`, `worker-3`), cada um com
2 vagas (`AIRFLOW__CELERY__WORKER_CONCURRENCY: 2`).

```
$ docker compose -f docker-compose-fixos.yml ps
NAME                         STATUS
calango-workers-worker-1-1   Up About a minute (healthy)
calango-workers-worker-2-1   Up About a minute (healthy)
calango-workers-worker-3-1   Up About a minute (healthy)

$ docker compose -f ../maquina-scheduler/docker-compose.yml ps
calango-scheduler-airflow-flower-1      Up 3 minutes (healthy)
calango-scheduler-airflow-scheduler-1   Up 3 minutes (healthy)
calango-scheduler-airflow-webserver-1   Up 3 minutes (healthy)
calango-scheduler-postgres-1            Up 4 minutes (healthy)
calango-scheduler-redis-1               Up 4 minutes (healthy)
```

Assim que os workers subiram, a execução que estava na fila rodou. Numa execução nova, as três capturas foram para três
workers diferentes ao mesmo tempo (Flower: 1 task ativa em cada worker):

![Flower com 3 workers](evidencias/02_fixos_flower_ativos.png)

```
    run_id    | endpoint | registros |  worker
--------------+----------+-----------+----------
 etapa1_fixos | carts    |        14 | worker-2
 etapa1_fixos | products |        20 | worker-1
 etapa1_fixos | users    |        10 | worker-3
```

![Graph da execução com 3 workers](evidencias/02_fixos_graph.png)

## 4. Etapa 2 — destruir os workers fixos

```
$ docker compose -f docker-compose-fixos.yml down
 Container calango-workers-worker-1-1  Stopped
 Container calango-workers-worker-1-1  Removed
 Container calango-workers-worker-2-1  Stopped
 Container calango-workers-worker-2-1  Removed
 Container calango-workers-worker-3-1  Stopped
 Container calango-workers-worker-3-1  Removed

$ docker ps -a --filter name=calango-workers
NAMES     STATUS
```

Os containers foram removidos (a lista ficou vazia). O Flower passa a mostrar os três como Offline:

![Flower depois do down](evidencias/03_fixos_destruidos_flower.png)

## 5. Etapa 3 — workers dinâmicos, subindo 5

`maquina-workers/docker-compose-dinamico.yml` tem um único serviço, `airflow-worker`, e a quantidade é escolhida na
hora com `--scale`. Não é preciso editar arquivo para ter mais ou menos workers.

```
$ docker compose -f docker-compose-dinamico.yml up -d --scale airflow-worker=5
$ docker compose -f docker-compose-dinamico.yml ps
NAME                               STATUS
calango-workers-airflow-worker-1   Up About a minute (healthy)
calango-workers-airflow-worker-2   Up About a minute (healthy)
calango-workers-airflow-worker-3   Up About a minute (healthy)
calango-workers-airflow-worker-4   Up About a minute (healthy)
calango-workers-airflow-worker-5   Up About a minute (healthy)
```

Com o pico disparado (5 execuções, 15 capturas de 20 s), os 5 workers ficaram com as 2 vagas ocupadas:

![Flower com 5 workers](evidencias/05_cinco_workers_flower.png)

## 6. Etapa 4 — reduzir para 2 sem derrubar os serviços

A redução foi feita **com as tasks do pico rodando**, para mostrar que nada se perde:

```
$ docker compose -f docker-compose-dinamico.yml up -d --no-recreate --scale airflow-worker=2
(início 12:44:45, com tasks do pico rodando)
 Container calango-workers-airflow-worker-1  Running
 Container calango-workers-airflow-worker-2  Running
 Container calango-workers-airflow-worker-5  Stopping
 Container calango-workers-airflow-worker-3  Stopping
 Container calango-workers-airflow-worker-4  Stopping
 ...
 Container calango-workers-airflow-worker-3  Removed
(fim 12:44:56)
```

- `--no-recreate`: os workers 1 e 2 continuam rodando sem reinício (`Running`). Scheduler, webserver, Flower, Postgres e
  Redis não foram tocados.
- Os workers 3, 4 e 5 receberam o sinal de parada e **terminaram as tasks que estavam executando** antes de sair (a
  última delas acabou às 12:44:53; a remoção terminou às 12:44:56).

Resultado no banco do Airflow:

```
    run_id     |  state  |  inicio  |   fim
---------------+---------+----------+----------
 pico_124418_1 | success | 12:44:29 | 12:45:18
 pico_124418_2 | success | 12:44:27 | 12:45:17
 pico_124418_3 | success | 12:44:29 | 12:45:16
 pico_124418_4 | success | 12:44:30 | 12:45:36
 pico_124418_5 | success | 12:44:29 | 12:45:18

  state  | tasks | maior_tentativa
---------+-------+-----------------
 success |    20 |               1
```

As 20 tasks terminaram com sucesso, todas na primeira tentativa: nenhuma foi interrompida nem refeita.

![Flower com 2 workers](evidencias/06_dois_workers_flower.png)

## 7. Etapa 5 — escala automática

### 7.1 Abordagem

O autoscaler é um container na máquina dos workers (`maquina-workers/autoscaler/autoscaler.sh`). A cada 10 segundos:

1. **Em que informação se baseia:** conta no banco do Airflow as tasks em `queued` ou `running`. É a mesma métrica que o
   Helm chart oficial do Airflow usa com o KEDA no Kubernetes:
   `ceil(COUNT(*) / worker_concurrency) FROM task_instance WHERE state='running' OR state='queued'`.
2. **Quantos workers seriam necessários:** `ceil(tasks / 2)`, porque cada worker tem 2 vagas, limitado entre
   **mínimo 1 e máximo 5**.
3. **Quando aumenta:** na hora, na primeira leitura em que faltam vagas. Fila parada custa caro (era o problema da Black
   Friday).
4. **Quando diminui:** só depois de **3 leituras seguidas** (cerca de 30 s) pedindo menos workers. Isso evita ficar
   subindo e descendo a cada oscilação da fila.
5. **Como muda:** com o mesmo comando usado à mão na etapa 4,
   `docker compose -f docker-compose-dinamico.yml up -d --no-recreate --scale airflow-worker=N`.

**Sem perda de trabalho:** ao remover um worker, o Docker manda SIGTERM. Com `DUMB_INIT_SETSID: "0"`, o sinal chega ao
processo do Celery, que faz o *warm shutdown*: para de pegar tasks novas e termina as que já está executando. O
`stop_grace_period: 10m` dá até 10 minutos para isso antes de o Docker forçar a parada. A etapa 4 já tinha mostrado esse
comportamento.

**Alternativas consideradas:**

| Alternativa | Por que não foi a escolhida |
|---|---|
| KEDA no Kubernetes (o que o Helm chart do Airflow oferece) | É a solução de produção, com a mesma métrica, mas exige um cluster Kubernetes, fora do escopo dos encontros 01 a 04 |
| `--autoscale` do próprio Celery | Varia a quantidade de **processos dentro de um worker**, não a quantidade de workers (containers). Não distribui a carga por máquinas |
| Escalar por uso de CPU | CPU alta não significa fila: as capturas passam a maior parte do tempo esperando a API. A fila mede a demanda diretamente |
| Escala por horário (mais workers das 20h às 23h) | Simples e útil para um pico previsível, mas não reage a picos fora do horário. Pode ser combinada com a fila elevando o mínimo nesse intervalo |
| Escala manual | É justamente o que a diretoria quer evitar |

### 7.2 Simulação do pico

Ponto de partida: 1 worker e o autoscaler ligado. Disparo de 5 execuções simultâneas, cada captura com 20 s de espera
(15 capturas + 5 resumos):

```
$ sh scripts/pico.sh 5 20
12:51:30 disparando 5 execuções com espera de 20s
  pico_125130_1 disparada  ...  pico_125130_5 disparada
```

Decisões registradas pelo autoscaler (só as linhas com mudança):

```
12:51:48 tasks queued+running=15 | workers=1 | desejado=5
12:51:48 ESCALANDO de 1 para 5 workers
12:52:00 tasks queued+running=15 | workers=5 | desejado=5
...
12:53:14 tasks queued+running=10 | workers=5 | desejado=5
12:53:24 tasks queued+running=7  | workers=5 | desejado=4
12:53:24 demanda menor (1/3 leituras); aguardando para reduzir
12:53:35 demanda menor (2/3 leituras); aguardando para reduzir
12:53:45 ESCALANDO de 5 para 1 workers
```

![Gráfico da escala automática](evidencias/08_grafico_autoscaling.svg)

Flower antes do pico (1 worker), logo depois do disparo e no auge (5 workers, 9 tasks ativas):

![Flower antes do pico](evidencias/08a_antes_flower.png)

![Flower no início do pico](evidencias/08b_pico_inicio_flower.png)

![Flower no auge do pico](evidencias/08c_pico_auge_flower.png)

Depois do pico, o autoscaler voltou a 1 worker:

![Flower depois do pico](evidencias/08d_depois_flower.png)

Resultado:

```
    run_id     |  state  |  inicio  |   fim
---------------+---------+----------+----------
 pico_125130_1 | success | 12:51:40 | 12:53:37
 pico_125130_2 | success | 12:51:38 | 12:53:13
 pico_125130_3 | success | 12:51:40 | 12:53:36
 pico_125130_4 | success | 12:51:39 | 12:53:14
 pico_125130_5 | success | 12:51:40 | 12:53:36

  state  | tasks | maior_tentativa
---------+-------+-----------------
 success |    20 |               1
```

Nenhuma task falhou, nenhuma precisou de nova tentativa, e o Graph das execuções do pico não tem tasks com falha:

![Graph de uma execução do pico](evidencias/08_autoscaling_graph.png)

![Grid com todas as execuções](evidencias/08_autoscaling_grid.png)

### 7.3 O que a simulação mostrou

- **A capacidade acompanhou a demanda sem intervenção manual:** 1 → 5 workers 18 s depois do disparo e 5 → 1 cerca de
  10 s depois que a fila zerou (após as 3 leituras de espera).
- **Partida a frio:** os workers novos levaram cerca de 70 s para começar a pegar tasks. Sozinho, com a máquina ociosa,
  um worker fica pronto em cerca de 24 s; no teste, 4 subiram juntos num notebook de 4 núcleos já carregado (load
  average perto de 10 no Flower). Para um pico previsível como o das 20h às 23h, isso reforça a combinação com a escala
  por horário (subir o mínimo antes do pico).
- **Medição:** na amostra das 12:53:48 o gráfico mostra 0 workers. Foi uma falha do `docker compose ps` enquanto o
  Docker removia os containers (o comando devolveu `No such container`). O worker que permaneceu estava de pé desde as
  12:38 e não parou. O dado bruto foi mantido em `evidencias/08_amostras_autoscaling.csv`.

## 8. Como reproduzir

```
cd maquina-scheduler
docker compose up -d --build                                    # máquina do scheduler (constrói a imagem)
cd ../maquina-workers
docker compose -f docker-compose-fixos.yml up -d                # etapa 1: 3 workers fixos
docker compose -f docker-compose-fixos.yml down                 # etapa 2: destrói os fixos
docker compose -f docker-compose-dinamico.yml up -d --scale airflow-worker=5                  # etapa 3
docker compose -f docker-compose-dinamico.yml up -d --no-recreate --scale airflow-worker=2    # etapa 4
docker compose -f docker-compose-dinamico.yml up -d --no-recreate --scale airflow-worker=1
docker compose -f docker-compose-autoscaler.yml up -d --build   # etapa 5: autoscaler
docker compose -f docker-compose-autoscaler.yml logs -f
cd .. && sh scripts/pico.sh 5 20                                # simula o pico
```

Airflow: http://localhost:8080 (admin / admin). Flower: http://localhost:5555.
