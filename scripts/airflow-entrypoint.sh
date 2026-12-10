#!/usr/bin/env bash
# Arranque do Airflow (scheduler + webserver no mesmo container, LocalExecutor).
#
# A preparacao (airflow db migrate, utilizador admin, schema 'metric' no Hydra)
# ja nao e feita aqui: corre antes, no 'setup.py init' (initContainer em
# Kubernetes, servico airflow-init no docker-compose). Assim uma falha de schema
# impede o arranque em vez de deixar o Airflow a correr sem ele.
#
# Ambos os processos ficam em background e o 'wait -n' devolve assim que o
# PRIMEIRO terminar; sair com codigo != 0 faz o Kubernetes (restartPolicy:
# Always) ou o compose (restart: on-failure) repor o container com os dois. Se o
# scheduler ficasse sem supervisao, um scheduler morto deixava o container vivo
# com a UI a responder e nada a ser agendado.
trap 'kill -TERM $(jobs -p) 2>/dev/null' TERM INT

airflow scheduler &
airflow webserver &

wait -n
echo "[entrypoint] scheduler ou webserver terminou; a encerrar o container para forcar restart" >&2
exit 1
