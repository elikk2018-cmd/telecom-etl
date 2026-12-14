from pathlib import Path
from urllib.parse import urlparse

import numpy as np
import pandas as pd

SQL_DIR = Path(__file__).parent / "sql"
SCHEMAS = ("bronze", "silver", "gold", "meta")


def _py(v):
    if v is None or v is pd.NaT:
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, np.generic):
        v = v.item()
    if isinstance(v, float) and v != v:
        return None
    return v


def _rows(df, columns):
    return [tuple(_py(v) for v in row) for row in df[columns].astype(object).itertuples(index=False, name=None)]


class Database:
    dialect = ""

    def execute(self, sql, params=None):
        raise NotImplementedError

    def fetchall(self, sql, params=None):
        raise NotImplementedError

    def fetchone(self, sql, params=None):
        rows = self.fetchall(sql, params)
        return rows[0] if rows else None

    def df(self, sql, params=None):
        raise NotImplementedError

    def insert_df(self, table, df, columns=None):
        raise NotImplementedError

    def upsert_df(self, table, df, keys, columns=None):
        raise NotImplementedError

    def begin(self):
        self.execute("BEGIN")

    def commit(self):
        self.execute("COMMIT")

    def rollback(self):
        try:
            self.execute("ROLLBACK")
        except Exception:
            pass

    def init_schema(self):
        self.execute((SQL_DIR / "ddl.sql").read_text(encoding="utf-8"))

    def drop_all(self):
        for s in SCHEMAS:
            self.execute(f"DROP SCHEMA IF EXISTS {s} CASCADE")

    def close(self):
        raise NotImplementedError


class DuckDBDatabase(Database):
    dialect = "duckdb"

    def __init__(self, path):
        import duckdb

        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.con = duckdb.connect(str(path))

    def _run(self, sql, params):
        return self.con.execute(sql, params) if params is not None else self.con.execute(sql)

    def execute(self, sql, params=None):
        self._run(sql, params)

    def fetchall(self, sql, params=None):
        return self._run(sql, params).fetchall()

    def df(self, sql, params=None):
        return self._run(sql, params).df()

    def _stage(self, table, df, columns, verb):
        if df.empty:
            return
        cols = list(columns or df.columns)
        names = ", ".join(f'"{c}"' for c in cols)
        self.con.register("stage_df", df)
        try:
            self.con.execute(f"{verb} INTO {table} ({names}) SELECT {names} FROM stage_df")
        finally:
            self.con.unregister("stage_df")

    def insert_df(self, table, df, columns=None):
        self._stage(table, df, columns, "INSERT")

    def upsert_df(self, table, df, keys, columns=None):
        self._stage(table, df, columns, "INSERT OR REPLACE")

    def close(self):
        self.con.close()


class PostgresDatabase(Database):
    dialect = "postgres"

    def __init__(self, url):
        import psycopg2

        self.conn = psycopg2.connect(url)
        self.conn.autocommit = True

    @staticmethod
    def _sql(sql, params):
        return sql.replace("?", "%s") if params is not None else sql

    def execute(self, sql, params=None):
        with self.conn.cursor() as cur:
            cur.execute(self._sql(sql, params), params)

    def fetchall(self, sql, params=None):
        with self.conn.cursor() as cur:
            cur.execute(self._sql(sql, params), params)
            return cur.fetchall()

    def df(self, sql, params=None):
        with self.conn.cursor() as cur:
            cur.execute(self._sql(sql, params), params)
            cols = [c[0] for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)

    def _write(self, table, df, columns, keys):
        from psycopg2.extras import execute_values

        if df.empty:
            return
        cols = list(columns or df.columns)
        names = ", ".join(f'"{c}"' for c in cols)
        sql = f"INSERT INTO {table} ({names}) VALUES %s"
        if keys:
            upd = [c for c in cols if c not in keys]
            conflict = ", ".join(f'"{k}"' for k in keys)
            action = "DO NOTHING" if not upd else "DO UPDATE SET " + ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in upd)
            sql += f" ON CONFLICT ({conflict}) {action}"
        with self.conn.cursor() as cur:
            execute_values(cur, sql, _rows(df, cols), page_size=5000)

    def insert_df(self, table, df, columns=None):
        self._write(table, df, columns, None)

    def upsert_df(self, table, df, keys, columns=None):
        self._write(table, df, columns, keys)

    def close(self):
        self.conn.close()


def open_database(cfg):
    url = cfg.db_url
    scheme = urlparse(url).scheme
    if scheme == "duckdb":
        return DuckDBDatabase(url.split("duckdb:///", 1)[1])
    if scheme in ("postgresql", "postgres"):
        return PostgresDatabase(url)
    raise ValueError(f"unsupported database url scheme: {scheme}")


def connect(cfg):
    cfg.ensure_dirs()
    db = open_database(cfg)
    db.init_schema()
    return db


def reset(cfg):
    db = open_database(cfg)
    try:
        db.drop_all()
    finally:
        db.close()
