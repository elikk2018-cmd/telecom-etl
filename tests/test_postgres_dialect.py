import datetime as dt
from contextlib import contextmanager

import numpy as np
import pandas as pd
import pytest

from telecom_etl import db as dbmod
from telecom_etl import marts
from telecom_etl.config import Settings

DUCKDB_ONLY = ["quantile_cont", "any_value", "date_diff", "dayofweek", "CREATE OR REPLACE", "QUALIFY", "INSERT OR REPLACE", " BY NAME", "hour(", "::"]


def test_marts_sql_has_no_duckdb_only_constructs():
    sql = marts.render_marts(Settings())
    for token in DUCKDB_ONLY:
        assert token.lower() not in sql.lower(), token
    assert "RND(" not in sql and "$" not in sql


def test_ddl_has_no_duckdb_only_types():
    ddl = (dbmod.SQL_DIR / "ddl.sql").read_text(encoding="utf-8")
    assert "DOUBLE PRECISION" in ddl
    assert " DOUBLE," not in ddl and " DOUBLE)" not in ddl


def test_round_macro_expansion():
    out = marts.expand_round("SELECT RND(100.0 * count(*) / 24, 1) AS a, RND(percentile_cont(0.95) WITHIN GROUP (ORDER BY x), 3) AS b")
    assert "CAST(ROUND(CAST(100.0 * count(*) / 24 AS DECIMAL(28, 8)), 1) AS DOUBLE PRECISION) AS a" in out
    assert "ROUND(CAST(percentile_cont(0.95) WITHIN GROUP (ORDER BY x) AS DECIMAL(28, 8)), 3)" in out


class FakeCursor:
    def __init__(self, log):
        self.log = log

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.log.append(("execute", sql, params))


class FakeConn:
    def __init__(self):
        self.log = []

    def cursor(self):
        return FakeCursor(self.log)


@pytest.fixture
def pg(monkeypatch):
    import psycopg2.extras

    db = object.__new__(dbmod.PostgresDatabase)
    db.conn = FakeConn()
    captured = {}

    def fake_execute_values(cur, sql, rows, page_size=100):
        captured["sql"], captured["rows"] = sql, rows

    monkeypatch.setattr(psycopg2.extras, "execute_values", fake_execute_values)
    return db, captured


def test_pg_upsert_builds_on_conflict(pg):
    db, cap = pg
    df = pd.DataFrame({"cell_id": ["C1"], "ts": [pd.Timestamp("2025-01-01")], "throughput": [np.float64(1.5)], "is_late": [np.bool_(True)], "x": [np.nan]})
    db.upsert_df("silver.kpi", df, ["cell_id", "ts"])
    assert cap["sql"].startswith('INSERT INTO silver.kpi ("cell_id", "ts", "throughput", "is_late", "x") VALUES %s ON CONFLICT ("cell_id", "ts") DO UPDATE SET')
    assert '"throughput" = EXCLUDED."throughput"' in cap["sql"] and '"cell_id" = EXCLUDED' not in cap["sql"]
    row = cap["rows"][0]
    assert row == ("C1", dt.datetime(2025, 1, 1), 1.5, True, None)
    assert type(row[1]) is dt.datetime and type(row[2]) is float and type(row[3]) is bool


def test_pg_insert_has_no_conflict_clause(pg):
    db, cap = pg
    db.insert_df("meta.quarantine", pd.DataFrame({"entity": ["kpi"], "reason": ["r"]}))
    assert "ON CONFLICT" not in cap["sql"]


def test_pg_placeholders_translated():
    assert dbmod.PostgresDatabase._sql("DELETE FROM t WHERE a = ? AND b = ?", [1, 2]) == "DELETE FROM t WHERE a = %s AND b = %s"
    assert dbmod.PostgresDatabase._sql("SELECT 'a?'", None) == "SELECT 'a?'"


def test_open_database_rejects_unknown_scheme():
    cfg = Settings()
    cfg.db_url = "mysql://x"
    with pytest.raises(ValueError):
        dbmod.open_database(cfg)
