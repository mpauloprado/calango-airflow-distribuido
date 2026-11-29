#!/bin/sh
# Simula o pico da Black Friday: dispara N execuções da DAG AO MESMO TEMPO,
# cada captura com uma espera simulada de ESPERA segundos.
#
# Uso (na raiz do projeto):   sh scripts/pico.sh            # 5 execuções, 20 s cada captura
#                             sh scripts/pico.sh 8 30       # 8 execuções, 30 s cada captura
#
# No Airflow 2 cada execução precisa de uma data lógica (logical date) diferente.
# Disparos no mesmo segundo colidiriam, então cada um recebe "agora + i segundos".
N=${1:-5}
ESPERA=${2:-20}
COMPOSE="docker compose -f maquina-scheduler/docker-compose.yml"
RODADA=$(date +%H%M%S)
AGORA=$(date -u +%s)

echo "$(date '+%H:%M:%S') disparando $N execuções com espera de ${ESPERA}s"
for i in $(seq 1 "$N"); do
    data_logica=$(date -u -d "@$((AGORA + i))" +%Y-%m-%dT%H:%M:%S+00:00)
    (
        if $COMPOSE exec -T airflow-scheduler airflow dags trigger calango_fakestore \
            -r "pico_${RODADA}_$i" -e "$data_logica" -c "{\"espera_segundos\": $ESPERA}" >/dev/null 2>&1; then
            echo "  pico_${RODADA}_$i disparada"
        else
            echo "  ERRO ao disparar pico_${RODADA}_$i"
        fi
    ) &
done
wait
echo "$(date '+%H:%M:%S') fim dos disparos"
