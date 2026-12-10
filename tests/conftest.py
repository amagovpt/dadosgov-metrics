"""Configuracao comum dos testes.

Corre no CI dentro da imagem apache/airflow (python-image do devops-python-comp)
e localmente na mesma imagem. Tem de definir o ambiente do Airflow ANTES de
qualquer 'import airflow': por isso fica ao nivel do modulo.
"""

import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DAGS_DIR = os.path.join(ROOT, "dags")

_airflow_home = tempfile.mkdtemp(prefix="airflow-tests-")
os.environ["AIRFLOW_HOME"] = _airflow_home
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = DAGS_DIR
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"
os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = (
    f"sqlite:///{os.path.join(_airflow_home, 'airflow.db')}"
)
# As DAGs leem estas Variables no import. Definidas por env, o Variable.get nao
# chega a consultar a metadata DB, que nos testes nao existe.
os.environ["AIRFLOW_VAR_METRICS_API_URL"] = "http://metrics-api.test/api"
os.environ["AIRFLOW_VAR_METRICS_DAILY_WINDOW_DAYS"] = "14"

# As DAGs nao sao um pacote: importam-se pelo nome do ficheiro.
sys.path.insert(0, DAGS_DIR)
sys.path.insert(0, ROOT)
