# Imagem única do Airflow da Calango: o código das DAGs vai DENTRO da imagem.
# Scheduler, webserver, Flower e todos os workers usam esta mesma imagem, então todo mundo
# executa exatamente o mesmo código, sem depender de pasta compartilhada entre as máquinas.
# Mudou a DAG? Reconstrua a imagem (docker compose build, na pasta maquina-scheduler).
FROM apache/airflow:2.10.3

COPY dags/ /opt/airflow/dags/
