"""Testes unitarios das funcoes puras de dags/metrics_etl.py (sem BD)."""

from datetime import datetime, timedelta, timezone

import psycopg2.extras
import pytest
from bson import ObjectId

import metrics_etl


@pytest.mark.parametrize("dias", [0, -1])
def test_janela_desligada_devolve_vazio(monkeypatch, dias):
    monkeypatch.setattr(metrics_etl, "DAILY_WINDOW_DAYS", dias)
    assert metrics_etl._daily_window_match() == {}


def test_janela_corta_a_meia_noite_utc(monkeypatch):
    monkeypatch.setattr(metrics_etl, "DAILY_WINDOW_DAYS", 14)
    corte = metrics_etl._daily_window_match()["created_at"]["$gte"]

    hoje = datetime.now(timezone.utc).date()
    assert corte == datetime.combine(
        hoje - timedelta(days=14), datetime.min.time(), tzinfo=timezone.utc
    )
    # Um corte a meio do dia corrompia o dia da fronteira (ver docstring).
    assert (corte.hour, corte.minute, corte.second, corte.microsecond) == (0, 0, 0, 0)


def test_janela_lida_da_variable():
    # conftest.py define AIRFLOW_VAR_METRICS_DAILY_WINDOW_DAYS=14
    assert metrics_etl.DAILY_WINDOW_DAYS == 14


def test_id_or_slug_query_com_objectid():
    oid = "5f1f1f1f1f1f1f1f1f1f1f1f"
    assert metrics_etl._id_or_slug_query(oid) == {"_id": ObjectId(oid)}


@pytest.mark.parametrize("identificador", ["um-slug", "", "12345"])
def test_id_or_slug_query_com_slug(identificador):
    assert metrics_etl._id_or_slug_query(identificador) == {"slug": identificador}


class FakeCursor:
    def __init__(self):
        self.statements = []

    def execute(self, sql, params=None):
        self.statements.append(" ".join(sql.split()))


def test_upsert_daily(monkeypatch):
    enviados = {}

    def fake_execute_values(cursor, sql, rows, page_size):
        enviados["sql"] = sql
        enviados["rows"] = rows

    monkeypatch.setattr(psycopg2.extras, "execute_values", fake_execute_values)
    cursor = FakeCursor()
    rows = [
        ("2026-12-01", "ds1", "org1", 3),
        ("2026-12-01", "ds2", None, 5),
    ]

    n = metrics_etl._upsert_daily(
        cursor, "metric.visits_datasets", "dataset_id", ["organization_id"], rows
    )

    assert n == 2
    # Cada linha leva o indice de ordem para o "ultimo valor ganha".
    assert enviados["rows"] == [r + (i,) for i, r in enumerate(rows)]
    assert "INSERT INTO _raw (date_metric, dataset_id, organization_id, nb_visit, ord)" in enviados["sql"]

    sql = "\n".join(cursor.statements)
    assert "FROM metric.visits_datasets WITH NO DATA" in sql
    assert "UPDATE metric.visits_datasets t SET nb_visit = s.nb_visit, " \
        "organization_id = COALESCE(s.organization_id, t.organization_id)" in sql
    assert "INSERT INTO metric.visits_datasets (date_metric, dataset_id, organization_id, nb_visit)" in sql
    assert cursor.statements[-1] == "DROP TABLE _raw, _staging"
