#!/bin/sh
# =============================================================================
# Autoscaler dos workers Celery
# =============================================================================
# A cada INTERVALO segundos:
#   1. conta no banco do Airflow quantas tasks estão esperando ou rodando (queued + running);
#   2. calcula quantos workers seriam necessários: arredonda para cima (tasks / CONCORRENCIA);
#   3. limita entre MIN_WORKERS e MAX_WORKERS;
#   4. aumenta na hora; diminui só depois de CICLOS_PARA_REDUZIR leituras seguidas pedindo menos
#      (evita ficar subindo e descendo a cada oscilação).
# Para mudar a quantidade usa o mesmo comando que faríamos à mão: docker compose up --scale.
# Ao diminuir, o Docker manda SIGTERM aos workers removidos; o Celery para de pegar tasks
# novas e termina as que já estão rodando antes de sair (warm shutdown), então nada se perde.
# =============================================================================

MIN_WORKERS=${MIN_WORKERS:-1}
MAX_WORKERS=${MAX_WORKERS:-5}
CONCORRENCIA=${CONCORRENCIA:-2}          # igual a AIRFLOW__CELERY__WORKER_CONCURRENCY dos workers
INTERVALO=${INTERVALO:-10}               # segundos entre as leituras
CICLOS_PARA_REDUZIR=${CICLOS_PARA_REDUZIR:-3}
COMPOSE="docker compose -f /workers/docker-compose-dinamico.yml"
SERVICO=airflow-worker

log() {
    echo "$(date '+%Y-%m-%d %H:%M:%S') $*"
}

ocupacao() {
    # Mesma métrica que o Helm chart oficial do Airflow usa com o KEDA: tasks em queued + running
    psql -tA -c "SELECT COUNT(*) FROM task_instance WHERE state IN ('queued', 'running')"
}

workers_rodando() {
    $COMPOSE ps -q --status running "$SERVICO" | wc -l
}

escalar() {
    log "ESCALANDO de $1 para $2 workers"
    $COMPOSE up -d --no-recreate --scale "$SERVICO=$2" "$SERVICO" 2>&1 | sed 's/^/    /'
}

log "autoscaler iniciado: min=$MIN_WORKERS max=$MAX_WORKERS concorrencia=$CONCORRENCIA intervalo=${INTERVALO}s"
pedidos_para_reduzir=0

while true; do
    tasks=$(ocupacao)
    if [ -z "$tasks" ]; then
        log "banco do Airflow indisponível; tentando de novo"
        sleep "$INTERVALO"
        continue
    fi

    atual=$(workers_rodando)
    desejado=$(( (tasks + CONCORRENCIA - 1) / CONCORRENCIA ))   # arredonda para cima
    [ "$desejado" -lt "$MIN_WORKERS" ] && desejado=$MIN_WORKERS
    [ "$desejado" -gt "$MAX_WORKERS" ] && desejado=$MAX_WORKERS

    log "tasks queued+running=$tasks | workers=$atual | desejado=$desejado"

    if [ "$atual" -lt "$desejado" ]; then
        pedidos_para_reduzir=0
        escalar "$atual" "$desejado"
    elif [ "$atual" -gt "$desejado" ]; then
        pedidos_para_reduzir=$((pedidos_para_reduzir + 1))
        if [ "$pedidos_para_reduzir" -ge "$CICLOS_PARA_REDUZIR" ]; then
            pedidos_para_reduzir=0
            escalar "$atual" "$desejado"
        else
            log "demanda menor ($pedidos_para_reduzir/$CICLOS_PARA_REDUZIR leituras); aguardando para reduzir"
        fi
    else
        pedidos_para_reduzir=0
    fi

    sleep "$INTERVALO"
done
