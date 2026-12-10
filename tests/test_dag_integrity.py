"""As DAGs carregam sem erros e com o agendamento esperado."""

import pytest
from airflow.models import DagBag

from conftest import DAGS_DIR


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=DAGS_DIR, include_examples=False)


def test_sem_erros_de_import(dagbag):
    assert dagbag.import_errors == {}


@pytest.mark.parametrize(
    "dag_id, schedule",
    [("metrics_etl", "*/15 * * * *"), ("maintenance", "0 3 * * *")],
)
def test_dag_presente_e_ativa(dagbag, dag_id, schedule):
    # dagbag.dags e so o parse; get_dag() consultaria a metadata DB.
    dag = dagbag.dags.get(dag_id)
    assert dag is not None, f"{dag_id} nao encontrada em {DAGS_DIR}"
    assert dag.schedule_interval == schedule
    assert dag.max_active_runs == 1
    assert dag.catchup is False
    # Num ambiente novo (pod em Kubernetes) tem de nascer ativa.
    assert dag.is_paused_upon_creation is False


def test_metrics_etl_ordem_das_tasks(dagbag):
    dag = dagbag.dags["metrics_etl"]
    ordem = [
        "extract_tracking_events",
        "send_to_metrics_db",
        "refresh_materialized_views",
        "update_udata_metrics",
        "save_to_mongodb",
    ]
    assert set(ordem) <= set(dag.task_ids)
    for antes, depois in zip(ordem, ordem[1:]):
        assert depois in dag.get_task(antes).downstream_task_ids
