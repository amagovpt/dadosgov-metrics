#!/usr/bin/env python3
"""
Bootstrap do dadosgov-metrics (Airflow + Metrics ETL), nao interativo.

Corre DENTRO da imagem dadosgov/dadosgov-metrics, antes do scheduler e do
webserver arrancarem:

  - Kubernetes: initContainer do pod (dadosgov/dadosgov-deployment,
    dadosgov-metrics-deployment.yaml). Se falhar, o pod nao arranca e o
    rollout para, em vez de ficar um Airflow a correr sem schema.
  - Local: servico 'airflow-init' do docker-compose.yml.

Toda a configuracao vem de variaveis de ambiente: em Kubernetes do Vault
(ExternalSecret) e do 'env:' do manifest; em local do .env. Nada e perguntado
nem escrito em disco, por isso pode correr a cada arranque do pod.

Uso:
  python /opt/airflow/setup.py [init]                 # default
  python /opt/airflow/setup.py check
  python /opt/airflow/setup.py apply-schema [--dry-run]

init, por esta ordem (cada passo e idempotente):
  1. check: variaveis obrigatorias e conectividade (Hydra, MongoDB, metrics-api);
  2. airflow db migrate (metadata DB);
  3. utilizador admin (AIRFLOW_ADMIN_*), so se ainda nao existir;
  4. schema 'metric' no Hydra: scripts/apply_schema.py (falha = fatal);
  5. unpause de 'maintenance' e 'metrics_etl' se ja estiverem registadas.
     Numa metadata DB nova nascem ativas (is_paused_upon_creation=False).

Substitui o antigo instalador interativo da VM (perguntas de topologia, .env,
docker compose up, docker exec). Esses passos passaram para o pipeline GitLab
(imagem no Nexus), para o manifest em dadosgov-deployment (GitOps) e para o
Vault.
"""

import argparse
import os
import subprocess
import sys
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
APPLY_SCHEMA = os.path.join(HERE, "scripts", "apply_schema.py")

HYDRA_CONN_ID = "hydra_postgres_csv"
MONGO_CONN_ID = "mongo_default"
DAGS = ("maintenance", "metrics_etl")

# Cada entrada e um nome, ou um tuplo de alternativas (basta uma).
# AIRFLOW__CORE__SQL_ALCHEMY_CONN e o nome antigo (deprecado no Airflow 2.3+),
# aceite para nao partir um .env local anterior a esta mudanca.
REQUIRED_ENV = (
    ("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "AIRFLOW__CORE__SQL_ALCHEMY_CONN"),
    "AIRFLOW__CORE__FERNET_KEY",
    "AIRFLOW__WEBSERVER__SECRET_KEY",
    "AIRFLOW_CONN_HYDRA_POSTGRES_CSV",
    "AIRFLOW_CONN_MONGO_DEFAULT",
    "AIRFLOW_VAR_METRICS_API_URL",
    "AIRFLOW_ADMIN_MAIL",
    "AIRFLOW_ADMIN_FIRSTNAME",
    "AIRFLOW_ADMIN_NAME",
    "AIRFLOW_ADMIN_PASSWORD",
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def banner(msg):
    print(f"\n=== {msg}", flush=True)


def run(cmd, check=True, capture=False):
    """Corre um comando (lista), mostrando-o primeiro. Nunca imprime env."""
    print(f"  $ {' '.join(cmd)}", flush=True)
    return subprocess.run(cmd, check=check, capture_output=capture, text=True)


def missing_env(environ=None):
    """Nomes das variaveis obrigatorias em falta ou vazias (so nomes)."""
    environ = os.environ if environ is None else environ
    missing = []
    for entry in REQUIRED_ENV:
        names = entry if isinstance(entry, tuple) else (entry,)
        if not any(environ.get(name, "").strip() for name in names):
            missing.append(" ou ".join(names))
    return missing


# ---------------------------------------------------------------------------
# check
# ---------------------------------------------------------------------------
def check_env():
    banner("1. Variaveis de ambiente")
    missing = missing_env()
    if missing:
        print("  ERRO: variaveis obrigatorias em falta:", file=sys.stderr)
        for name in missing:
            print(f"    - {name}", file=sys.stderr)
        print(
            "  Em Kubernetes vem do Vault (kubernetes/dadosgov/<env>/metrics) e do"
            " 'env:' do manifest; em local do .env (ver .envExample).",
            file=sys.stderr,
        )
        return False
    print("  Todas as variaveis obrigatorias estao definidas.")
    return True


def check_hydra():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    PostgresHook(postgres_conn_id=HYDRA_CONN_ID).get_first("SELECT 1")


def check_mongo():
    from airflow.providers.mongo.hooks.mongo import MongoHook

    client = MongoHook(MONGO_CONN_ID).get_conn()
    try:
        client.admin.command("ping")
    finally:
        client.close()


def check_metrics_api():
    """True se a metrics-api responde (qualquer resposta HTTP serve)."""
    url = os.environ["AIRFLOW_VAR_METRICS_API_URL"].rstrip("/") + "/"
    try:
        urllib.request.urlopen(url, timeout=10)
    except urllib.error.HTTPError:
        # Respondeu (ex.: 404 na raiz): o servico esta acessivel.
        pass
    return url


def check_connectivity():
    """Hydra e MongoDB sao bloqueantes; a metrics-api so gera aviso.

    O metrics_etl nao faz nada sem o Hydra e o MongoDB, e o passo do schema
    falharia logo a seguir. A metrics-api (tabularmetrics) pode ainda estar a
    arrancar noutro namespace: o DAG volta a tentar (retries) e nao vale a pena
    impedir o Airflow de arrancar por causa dela.
    """
    banner("2. Conectividade")
    ok = True
    for label, probe in (
        (f"Hydra PostgreSQL ({HYDRA_CONN_ID})", check_hydra),
        (f"MongoDB udata ({MONGO_CONN_ID})", check_mongo),
    ):
        try:
            probe()
            print(f"  OK    {label}")
        except Exception as exc:  # noqa: BLE001 - reportar qualquer falha
            ok = False
            print(f"  ERRO  {label}: {exc}", file=sys.stderr)
    try:
        url = check_metrics_api()
        print(f"  OK    metrics-api ({url})")
    except Exception as exc:  # noqa: BLE001
        print(f"  AVISO metrics-api inacessivel, o DAG volta a tentar: {exc}")
    return ok


def cmd_check():
    if not check_env():
        return 1
    return 0 if check_connectivity() else 1


# ---------------------------------------------------------------------------
# init
# ---------------------------------------------------------------------------
def migrate_metadata_db():
    banner("3. Metadata DB do Airflow")
    run(["airflow", "db", "migrate"])


def ensure_admin_user():
    banner("4. Utilizador admin")
    mail = os.environ["AIRFLOW_ADMIN_MAIL"]
    r = run(["airflow", "users", "list", "-o", "plain"], capture=True)
    if any(mail in line.split() for line in r.stdout.splitlines()):
        print(f"  {mail} ja existe; nada a fazer.")
        return
    # A password vai como argumento, como no entrypoint anterior: o processo
    # corre isolado no initContainer e termina logo a seguir.
    subprocess.run(
        [
            "airflow", "users", "create", "-r", "Admin",
            "-u", mail, "-e", mail,
            "-f", os.environ["AIRFLOW_ADMIN_FIRSTNAME"],
            "-l", os.environ["AIRFLOW_ADMIN_NAME"],
            "-p", os.environ["AIRFLOW_ADMIN_PASSWORD"],
        ],
        check=True,
    )
    print(f"  {mail} criado.")


def apply_schema(dry_run=False):
    """Corre scripts/apply_schema.py. Devolve o exit code."""
    cmd = [sys.executable, APPLY_SCHEMA] + (["--dry-run"] if dry_run else [])
    return run(cmd, check=False).returncode


def unpause_dags():
    """Despausa as DAGs ja registadas na metadata DB.

    O 'airflow dags unpause' devolve 0 mesmo sem encontrar a DAG, por isso o
    estado e lido e alterado diretamente no DagModel. Numa metadata DB nova as
    DAGs ainda nao existem aqui (o scheduler so as le depois de arrancar), mas
    nascem ativas por terem is_paused_upon_creation=False.
    """
    banner("6. DAGs ativas")
    from airflow.models import DagModel

    for dag_id in DAGS:
        dag = DagModel.get_dagmodel(dag_id)
        if dag is None:
            print(f"  {dag_id}: ainda nao registada; nasce ativa.")
        elif dag.is_paused:
            dag.set_is_paused(is_paused=False)
            print(f"  {dag_id}: estava em pausa; ativada.")
        else:
            print(f"  {dag_id}: ativa.")


def cmd_init():
    if not check_env():
        return 1
    if not check_connectivity():
        return 1
    migrate_metadata_db()
    ensure_admin_user()

    banner("5. Schema 'metric' no Hydra")
    rc = apply_schema()
    if rc != 0:
        # O apply_schema fez ROLLBACK: nao ha schema novo. Arrancar o Airflow
        # assim deixava o metrics_etl a verde a saltar o que faltava.
        print("  ERRO: schema NAO aplicado; o Airflow nao vai arrancar.", file=sys.stderr)
        return rc

    unpause_dags()
    banner("Bootstrap concluido")
    return 0


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Bootstrap do dadosgov-metrics (corre dentro da imagem)."
    )
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("init", help="check + db migrate + admin + schema + DAGs (default)")
    sub.add_parser("check", help="so valida variaveis e conectividade")
    p_schema = sub.add_parser("apply-schema", help="so aplica o schema 'metric'")
    p_schema.add_argument(
        "--dry-run", action="store_true", help="aplica e faz ROLLBACK no fim"
    )
    args = parser.parse_args(argv)

    if args.command == "check":
        return cmd_check()
    if args.command == "apply-schema":
        return apply_schema(dry_run=args.dry_run)
    return cmd_init()


if __name__ == "__main__":
    sys.exit(main())
