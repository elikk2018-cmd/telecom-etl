import os
import shutil
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from telecom_etl import db as dbmod
from telecom_etl.config import Settings
from telecom_etl.generate import generate

PG_URL = os.environ.get("TELECOM_TEST_PG_URL")


def make_cfg(tmp_path):
    cfg = Settings()
    cfg.db_url = PG_URL or f"duckdb:///{tmp_path / 'wh.duckdb'}"
    cfg.raw_dir = tmp_path / "raw"
    cfg.log_dir = tmp_path / "logs"
    cfg.report_dir = tmp_path / "reports"
    cfg.retry_delay_s = 0
    if PG_URL:
        dbmod.reset(cfg)
    return cfg


@pytest.fixture(scope="session")
def raw_dir(tmp_path_factory):
    cfg = make_cfg(tmp_path_factory.mktemp("session"))
    generate(cfg)
    return cfg.raw_dir


@pytest.fixture
def cfg(tmp_path, raw_dir):
    c = make_cfg(tmp_path)
    shutil.copytree(raw_dir, c.raw_dir)
    return c
