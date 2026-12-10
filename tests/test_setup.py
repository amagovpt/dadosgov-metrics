"""Testes do bootstrap (setup.py) que nao precisam de BD nem de rede."""

import importlib.util
import os

import pytest

from conftest import ROOT

_spec = importlib.util.spec_from_file_location(
    "dadosgov_setup", os.path.join(ROOT, "setup.py")
)
setup = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(setup)


def _todas(valor="x"):
    env = {}
    for entry in setup.REQUIRED_ENV:
        name = entry[0] if isinstance(entry, tuple) else entry
        env[name] = valor
    return env


def test_sem_variaveis_falta_tudo():
    assert len(setup.missing_env({})) == len(setup.REQUIRED_ENV)


def test_com_todas_as_variaveis_nao_falta_nada():
    assert setup.missing_env(_todas()) == []


def test_valor_so_com_espacos_conta_como_em_falta():
    env = _todas()
    env["AIRFLOW__CORE__FERNET_KEY"] = "   "
    assert setup.missing_env(env) == ["AIRFLOW__CORE__FERNET_KEY"]


def test_sql_alchemy_conn_aceita_o_nome_antigo():
    env = _todas()
    del env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]
    env["AIRFLOW__CORE__SQL_ALCHEMY_CONN"] = "postgresql://..."
    assert setup.missing_env(env) == []


@pytest.mark.parametrize("comando", [["check"], ["init"], []])
def test_check_e_init_falham_sem_variaveis(monkeypatch, capsys, comando):
    for entry in setup.REQUIRED_ENV:
        for name in entry if isinstance(entry, tuple) else (entry,):
            monkeypatch.delenv(name, raising=False)

    # Sem variaveis nao pode tentar ligar-se a nada nem correr o airflow.
    def proibido(*args, **kwargs):
        raise AssertionError("nao devia chegar a este passo")

    monkeypatch.setattr(setup, "check_connectivity", proibido)
    monkeypatch.setattr(setup, "migrate_metadata_db", proibido)

    assert setup.main(comando) == 1
    erro = capsys.readouterr().err
    assert "AIRFLOW_CONN_HYDRA_POSTGRES_CSV" in erro
