"""Planner integration checks. Set RETAIL_TEST_DSN to an isolated PostgreSQL database."""

import os
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest

from app.load_forecasts import read_forecasts, upsert_forecasts

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/forecasts.csv"


@pytest.fixture
def database(monkeypatch):
    dsn = os.environ.get("RETAIL_TEST_DSN")
    if not dsn:
        pytest.skip("Set RETAIL_TEST_DSN to run the PostgreSQL planner checks")
    import psycopg
    from psycopg import sql

    schema = "planner_test_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            db.execute((ROOT / "db/schema.sql").read_text())
            for key, value in {
                "PGHOST": db.info.host, "PGPORT": str(db.info.port),
                "POSTGRES_DB": db.info.dbname, "POSTGRES_USER": db.info.user,
                "POSTGRES_PASSWORD": db.info.password or "", "PGOPTIONS": "-c search_path=" + schema,
            }.items():
                monkeypatch.setenv(key, value)
            yield db
        finally:
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_forecast_reload_is_idempotent(database):
    for _ in range(2):
        assert upsert_forecasts(database, read_forecasts(FIXTURE)) == 1
    assert database.execute("SELECT predicted_units FROM forecasts").fetchall() == [(Decimal("35.5"),)]


def open_demo():
    from streamlit.testing.v1 import AppTest
    app = AppTest.from_file(str(ROOT / "app/dashboard.py")).run()
    app.button[0].click().run()
    assert not app.exception
    return app


def test_display_matches_published_forecast(database, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "app"))
    upsert_forecasts(database, read_forecasts(FIXTURE))
    app = open_demo()
    assert Decimal(str(app.dataframe[0].value["predicted_units"].iloc[0])) == Decimal("35.5")
    assert app.metric[0].value == "24 units"


def test_planner_edit_survives_restart(database, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "app"))
    upsert_forecasts(database, read_forecasts(FIXTURE))
    app = open_demo()
    app.number_input(key="approval_input").set_value(19)
    app.button[1].click().run()
    assert not app.exception and app.success
    reopened = open_demo()
    assert reopened.number_input(key="approval_input").value == 19
    reopened.number_input[0].set_value(100)
    reopened.button[0].click().run()
    assert reopened.metric[0].value == "24 units"
    assert reopened.number_input(key="approval_input").value == 19
