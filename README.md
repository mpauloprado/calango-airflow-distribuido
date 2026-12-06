# Calango Investimentos - Airflow distribuído com escala automática

Atividade 02 de Orquestração de Workflows.

Pipeline que captura users, products e carts da FakeStore API (https://fakestoreapi.com) em
paralelo e grava no PostgreSQL, rodando num Airflow distribuído com CeleryExecutor. O Airflow fica
separado em duas "máquinas": a do scheduler e a dos workers. Os workers podem ser fixos (3),
dinâmicos (`--scale`) ou controlados por um autoscaler que mantém entre 1 e 5 workers conforme a
fila.

O relatório com as evidências de cada etapa está em
[docs/relatorio_atividade02.pdf](docs/relatorio_atividade02.pdf).

## Estrutura

```
Dockerfile                        imagem do Airflow com a DAG dentro (usada pelas duas máquinas)
dags/calango_fakestore.py         a DAG
maquina-scheduler/
  docker-compose.yml              postgres, redis, airflow-init, webserver, scheduler, flower
  sql/init.sql                    banco "calango" com as tabelas dos dados capturados
maquina-workers/
  docker-compose-fixos.yml        3 workers fixos (worker-1, worker-2, worker-3)
  docker-compose-dinamico.yml     1 serviço de worker, a quantidade é escolhida com --scale
  docker-compose-autoscaler.yml   sobe o autoscaler
  autoscaler/                     script do autoscaler e o Dockerfile da imagem dele
scripts/pico.sh                   dispara várias execuções da DAG ao mesmo tempo (simula o pico)
docs/                             relatório em PDF e as evidências
```

## Arquitetura

Máquina do scheduler (`maquina-scheduler`):

| Serviço | Imagem | Porta | Função |
|---|---|---|---|
| `postgres` | `postgres:16` | 5432 | banco `airflow` (metadados do Airflow) e banco `calango` (dados capturados) |
| `redis` | `redis:7.2` | 6379 | broker do Celery, onde fica a fila `default` com as tasks esperando worker |
| `airflow-init` | `calango-airflow:1.0` | - | roda uma vez: cria as tabelas do Airflow (`airflow db migrate`) e o usuário admin |
| `airflow-webserver` | `calango-airflow:1.0` | 8080 | UI do Airflow |
| `airflow-scheduler` | `calango-airflow:1.0` | - | lê a DAG, decide quando cada task está pronta e coloca na fila |
| `airflow-flower` | `calango-airflow:1.0` | 5555 | painel do Celery com os workers e as tasks de cada um |

Máquina dos workers (`maquina-workers`):

| Serviço | Imagem | Função |
|---|---|---|
| `airflow-worker` | `calango-airflow:1.0` | pega as tasks da fila e executa. Cada worker roda até 2 tasks ao mesmo tempo (`WORKER_CONCURRENCY: 2`) |
| `autoscaler` | `calango-autoscaler:1.0` | olha a fila e aumenta ou diminui a quantidade de workers |

Nenhuma task roda na máquina do scheduler, só nos workers.

Rede: o compose do scheduler cria a rede `calango-net`. Os composes dos workers e do autoscaler
entram nela com `external: true` e acham o `postgres` e o `redis` pelo nome. Em máquinas separadas
de verdade, os workers apontariam para o IP da máquina do scheduler (por isso as portas 5432 e 6379
estão publicadas).

Volumes:

- `postgres-data`: dados do Postgres, continuam depois de um `down` sem `-v`;
- `calango-logs`: logs das tasks. É criado pelo compose do scheduler; nos workers ele aparece como
  `external: true`, que quer dizer "use o volume que já existe". Os workers gravam o log e a UI do
  Airflow lê do mesmo lugar.

Imagem do Airflow: o `Dockerfile` da raiz parte do `apache/airflow:2.10.3` e copia a pasta `dags/`
para `/opt/airflow/dags`, que é a pasta onde o Airflow procura DAGs por padrão. Assim o scheduler e
todos os workers usam o mesmo código, sem precisar de uma pasta compartilhada entre as máquinas.
Mudou a DAG, é preciso rodar o build de novo.

Imagem do autoscaler: o autoscaler precisa do `docker compose` (para mudar a quantidade de workers)
e do `psql` (para consultar a fila no banco do Airflow). O `autoscaler/Dockerfile` parte da imagem
oficial `docker:27.5-cli` e instala o cliente do PostgreSQL. O container recebe o
`/var/run/docker.sock` para conseguir criar e remover os containers dos workers.

## A DAG

`dags/calango_fakestore.py`, feita com TaskFlow (`@dag` / `@task`):

```
capturar_users    ┐
capturar_products ├─> resumo
capturar_carts    ┘
```

- as três capturas não dependem uma da outra, então o scheduler manda as três para a fila ao mesmo
  tempo e cada uma pode rodar num worker diferente;
- cada captura grava na sua tabela do banco `calango` (`marketplace.users`, `marketplace.products`
  e `marketplace.cart_items`) com `ON CONFLICT DO UPDATE`, então rodar de novo não duplica;
- pelo `return` (XCom) cada captura passa só um resumo pequeno: endpoint, quantidade de registros
  e em qual worker rodou. A tabela `marketplace.capturas` guarda isso também;
- agendada para 06:00 (`0 6 * * *`), com `start_date` em America/Sao_Paulo (pendulum) e
  `catchup=False`;
- 3 retries com backoff exponencial;
- o parâmetro `espera_segundos` (padrão 0) faz cada captura esperar alguns segundos, para simular
  o pico.

Ninguém chama o arquivo da DAG diretamente: o scheduler lê a pasta `/opt/airflow/dags` sozinho e
registra a DAG no banco. Quando a DAG é disparada, o scheduler coloca as tasks na fila e o worker
que pegar cada uma roda a função correspondente desse mesmo arquivo, que está na imagem dele.

## Como rodar

Precisa do Docker com Docker Compose. Testei no Linux (Docker 28.5.2 e Compose 2.40.3) e no Windows
com Docker Desktop (Docker 28.2.2 e Compose 2.37.1). As portas 8080, 5555, 5432 e 6379 precisam estar
livres. Os comandos `docker compose` são os mesmos no Linux e no PowerShell.

```bash
git clone https://github.com/mpauloprado/calango-airflow-distribuido.git
cd calango-airflow-distribuido
```

Todos os comandos abaixo são rodados nessa pasta, a raiz do projeto (`calango-airflow-distribuido`).
O `-f` aponta para o compose de cada máquina, então não é preciso entrar nas subpastas.

A máquina do scheduler sobe sempre primeiro, porque ela constrói a imagem e cria a rede e o volume
de logs:

```bash
docker compose -f maquina-scheduler/docker-compose.yml up -d --build
docker compose -f maquina-scheduler/docker-compose.yml ps     # esperar os serviços ficarem healthy
```

Airflow: http://localhost:8080 (admin / admin). Flower: http://localhost:5555.

### Etapa 1: 3 workers fixos

```bash
docker compose -f maquina-workers/docker-compose-fixos.yml up -d
docker compose -f maquina-workers/docker-compose-fixos.yml ps
```

Dispare a DAG `calango_fakestore` pela UI (Trigger). No Flower aparecem os 3 workers e as três
capturas rodando em workers diferentes.

### Etapa 2: parar e destruir os workers

```bash
docker compose -f maquina-workers/docker-compose-fixos.yml down
docker ps -a --filter name=calango-workers      # lista vazia
```

### Etapa 3: workers dinâmicos, subindo 5

```bash
docker compose -f maquina-workers/docker-compose-dinamico.yml up -d --scale airflow-worker=5
docker compose -f maquina-workers/docker-compose-dinamico.yml ps
```

Os workers só aparecem no Flower depois de iniciar o Celery. No Linux leva menos de um minuto; no
Windows, com 5 workers subindo juntos, levou uns 3 minutos até todos ficarem healthy.

Com os 5 no Flower, dispare o pico para ocupar todos eles (5 execuções ao mesmo tempo, cada captura
esperando 20 s):

```bash
sh scripts/pico.sh 5 20
```

No Windows, rode o `pico.sh` no Git Bash (ele vem com o Git for Windows), também na raiz do
projeto. No Flower os 5 workers ficam com as 2 vagas ocupadas. Faça a etapa 4 logo em seguida,
com essas tasks ainda rodando.

### Etapa 4: reduzir para 2 sem derrubar os serviços

```bash
docker compose -f maquina-workers/docker-compose-dinamico.yml up -d --no-recreate --scale airflow-worker=2
```

O `--no-recreate` mantém os workers 1 e 2 rodando sem reiniciar, e o resto do Airflow não é
tocado. Os workers removidos recebem o sinal de parada e terminam as tasks que estavam rodando antes
de sair (o `stop_grace_period: 10m` dá até 10 minutos para isso).

### Etapa 5: escala automática

Deixe 1 worker e suba o autoscaler:

```bash
docker compose -f maquina-workers/docker-compose-dinamico.yml up -d --no-recreate --scale airflow-worker=1
docker compose -f maquina-workers/docker-compose-autoscaler.yml up -d --build
docker compose -f maquina-workers/docker-compose-autoscaler.yml logs -f      # mostra as decisões
```

Em outro terminal, também na raiz do projeto (no Windows, no Git Bash), dispare o mesmo pico da
etapa 3:

```bash
sh scripts/pico.sh 5 20
```

No log do autoscaler e no Flower dá para ver os workers subindo para 5 e voltando para 1 depois
que a fila esvazia.

Como o autoscaler decide, a cada 10 segundos:

- conta no banco do Airflow as tasks em `queued` ou `running`;
- calcula os workers necessários: tasks / 2, arredondando para cima (cada worker roda 2), entre 1 e 5;
- se precisa de mais, aumenta na hora;
- se precisa de menos, só diminui depois de 3 leituras seguidas pedindo menos, para não ficar
  subindo e descendo a cada variação;
- para mudar usa o mesmo comando da etapa 4 (`up --no-recreate --scale`), então os workers
  removidos também terminam as tasks antes de sair.

A explicação completa, com as alternativas que considerei, está no relatório.

### Ver os dados gravados

```bash
docker compose -f maquina-scheduler/docker-compose.yml exec postgres psql -U calango -d calango -c "SELECT * FROM marketplace.capturas ORDER BY capturado_em DESC LIMIT 10;"
```

### Parar tudo

Primeiro o autoscaler e os workers, e a máquina do scheduler por último:

```bash
docker compose -f maquina-workers/docker-compose-autoscaler.yml down
docker compose -f maquina-workers/docker-compose-dinamico.yml down
docker compose -f maquina-scheduler/docker-compose.yml down       # com -v apaga também os dados
```

As senhas e chaves dos composes são de laboratório.
