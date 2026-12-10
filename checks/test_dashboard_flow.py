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
def test_choose_week_and_show_only_completed_history(database, monkeypatch):
    from app.load_forecasts import upsert_history
    monkeypatch.syspath_prepend(str(ROOT / "app"))
    first = next(read_forecasts(FIXTURE))
    newer = dict(first, target_week="2020-01-20", forecast_origin="2020-01-19", predicted_units="70")
    upsert_forecasts(database, [first, newer])
    history = [dict(first, week_start=w, weekly_units=q) for w,q in
               [("2020-01-06", "10.5"), ("2020-01-13", "35")]]
    for _ in range(2):
        assert upsert_history(database, history) == 2
    app = open_demo()
    assert len(app.dataframe[1].value) == 2
    app.selectbox[0].set_value(1).run()
    assert not app.exception
    assert len(app.dataframe[1].value) == 1
    assert Decimal(str(app.dataframe[1].value["weekly_units"].iloc[0])) == Decimal("10.5")
    assert app.metric[0].value == "24 units"
def test_schedule_publication_retries(database, monkeypatch, tmp_path):
    """Exercise the Spark-to-Postgres boundary with a deterministic stand-in scorer."""
    from datetime import date
    from types import SimpleNamespace
    from pyspark.sql import SparkSession, functions as F
    from app.weekly_job import publish_week
    from modeling import score_week as scoring
    spark = SparkSession.builder.master("local[1]").appName("publication-test").getOrCreate()
    try:
        target, cutoff = date(2020, 1, 13), date(2020, 1, 12)
        features = spark.createDataFrame([("walmart","CA_1","DEMO_ITEM",target,cutoff,7.0,35.5)],
            "retailer string, store_id string, item_id string, week_start date, forecast_origin date, Lag1 double, weekly_units double")
        source = SimpleNamespace(read=SimpleNamespace(parquet=lambda path: features))
        def scorer(frame, model_dir, *, target_week, forecast_origin, run_id):
            assert "weekly_units" not in frame.columns
            return frame.select("retailer","store_id","item_id", F.col("week_start").alias("target_week"),
                                "forecast_origin", F.lit("fixture").alias("method"), F.lit(run_id).alias("run_id"),
                                F.col("Lag1").alias("predicted_units"))
        def duplicate(*args, **kwargs):
            scored = scorer(*args, **kwargs)
            return scored.unionByName(scored)
        monkeypatch.setattr(scoring, "score_week", duplicate)
        args = (database, source, "walmart", target, "fixture-release", tmp_path, tmp_path)
        with pytest.raises(ValueError, match="one prediction"):
            publish_week(*args)
        assert database.execute("SELECT count(*) FROM forecasts").fetchone()[0] == 0
        monkeypatch.setattr(scoring, "score_week", scorer)
        assert publish_week(*args) == 1
        assert publish_week(*args) == 0
        assert database.execute("SELECT forecast_count FROM weekly_publications").fetchall() == [(1,)]
    finally:
        spark.stop()


def test_parquet_loader(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    row = next(read_forecasts(FIXTURE))
    pq.write_table(pa.Table.from_pylist([row]), tmp_path / "part-0001.parquet")
    assert list(read_forecasts(tmp_path)) == [row]
