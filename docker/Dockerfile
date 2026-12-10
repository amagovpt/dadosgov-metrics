# Imagem do dadosgov-metrics: Airflow (scheduler + webserver, LocalExecutor)
# com as DAGs, os scripts e o bootstrap (setup.py) embutidos.
#
# Build no GitLab (devops-python-comp): devopsbuildah build
#   --build-arg NEXUS_REGISTRY_PULL_URL=$NEXUS_REGISTRY_PULL_URL -f docker/Dockerfile .
# Build local: docker build --build-arg NEXUS_REGISTRY_PULL_URL=docker.io -f docker/Dockerfile .
ARG NEXUS_REGISTRY_PULL_URL=nexus.devops.ama.lan:5001
FROM ${NEXUS_REGISTRY_PULL_URL}/apache/airflow:2.10.5-python3.12

ENV AIRFLOW_HOME=/opt/airflow

USER root

# Ferramentas usadas pelas tasks e scripts (BashOperator, prune-logs.sh, jq).
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        git lftp zip wget p7zip-full jq libmagic1 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Dependencias primeiro, para o cache de camadas sobreviver a mudancas nas DAGs.
COPY --chown=airflow:root requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

COPY --chown=airflow:root airflow.cfg ${AIRFLOW_HOME}/airflow.cfg
COPY --chown=airflow:root setup.py ${AIRFLOW_HOME}/setup.py
COPY --chown=airflow:root scripts ${AIRFLOW_HOME}/scripts
COPY --chown=airflow:root dags ${AIRFLOW_HOME}/dags

RUN chmod +x ${AIRFLOW_HOME}/scripts/*.sh

WORKDIR ${AIRFLOW_HOME}

EXPOSE 8080 8793

# O bootstrap (setup.py init) corre antes, noutro container: initContainer em
# Kubernetes, servico airflow-init no docker-compose.
ENTRYPOINT ["/opt/airflow/scripts/airflow-entrypoint.sh"]
