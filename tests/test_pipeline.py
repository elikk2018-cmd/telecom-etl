import json
import shutil

import pandas as pd

from telecom_etl import db as dbmod
from telecom_etl.generate import generate
from telecom_etl.orchestrator import Pipeline
from tests.conftest import make_cfg

TABLES = ["silver.kpi", "silver.events", "silver.infrastructure", "silver.regions", "meta.quarantine", "bronze.kpi", "bronze.events",
          "gold.kpi_cell_daily", "gold.region_tech_daily", "gold.cell_hourly_features", "gold.incident_log"]


def run(cfg, **kw):
    p = Pipeline(cfg, **kw)
    try:
        return p.run()
    finally:
        p.close()


def query(cfg, sql):
    db = dbmod.connect(cfg)
    try:
        return db.fetchall(sql)
    finally:
        db.close()


def counts(cfg):
    return {t: query(cfg, f"SELECT count(*) FROM {t}")[0][0] for t in TABLES}


def test_generated_volumes_meet_requirements(cfg):
    kpi = sum(len(pd.read_csv(f)) for f in cfg.raw_dir.glob("kpi_batch_*.csv"))
    events = sum(len(json.loads(f.read_text(encoding="utf-8"))) for f in cfg.raw_dir.glob("events_batch_*.json"))
    infra = len(pd.read_csv(cfg.raw_dir / "infrastructure.csv"))
    assert kpi >= 10_000 and events >= 1_000 and infra >= 500


def test_generation_is_deterministic(tmp_path):
    a, b = make_cfg(tmp_path / "a"), make_cfg(tmp_path / "b")
    generate(a)
    generate(b)
    for f in sorted(a.raw_dir.iterdir()):
        assert f.read_bytes() == (b.raw_dir / f.name).read_bytes()


def test_full_run_and_integrity(cfg):
    res = run(cfg)
    assert res["status"] == "success" and res["files"]["failed"] == 0
    c = counts(cfg)
    assert c["silver.kpi"] > 20_000 and c["silver.events"] > 1_400 and 495 <= c["silver.infrastructure"] <= 500
    assert c["meta.quarantine"] > 0
    assert query(cfg, "SELECT count(*) FROM silver.kpi k LEFT JOIN silver.infrastructure i ON i.cell_id = k.cell_id WHERE i.cell_id IS NULL")[0][0] == 0
    assert query(cfg, "SELECT count(*) FROM (SELECT cell_id, ts FROM silver.kpi GROUP BY cell_id, ts HAVING count(*) > 1) d")[0][0] == 0
    assert query(cfg, "SELECT count(*) FROM silver.kpi WHERE latency < 0 OR packet_loss NOT BETWEEN 0 AND 100 OR prb_utilization NOT BETWEEN 0 AND 100")[0][0] == 0
    assert c["gold.cell_hourly_features"] == c["silver.kpi"]
    assert c["gold.incident_log"] == c["silver.events"]
    assert (cfg.report_dir / "pipeline_report.md").exists()


def test_rerun_is_idempotent(cfg):
    run(cfg)
    before = counts(cfg)
    second = run(cfg)
    assert second["files"]["done"] == 0 and second["files"]["skipped"] == 7
    assert counts(cfg) == before


def test_force_reprocess_does_not_duplicate(cfg):
    run(cfg)
    before = counts(cfg)
    forced = run(cfg, force=True)
    assert forced["files"]["done"] == 7
    assert counts(cfg) == before
    assert query(cfg, "SELECT count(*) FROM meta.file_registry")[0][0] == 7


def test_incremental_equals_full(cfg, tmp_path, raw_dir):
    run(cfg, until_batch=1)
    partial = counts(cfg)
    run(cfg, until_batch=2)
    run(cfg)
    inc = counts(cfg)
    full_cfg = make_cfg(tmp_path / "full")
    shutil.copytree(raw_dir, full_cfg.raw_dir)
    if cfg.db_url.startswith("postgres"):
        dbmod.reset(cfg)
    run(full_cfg)
    assert partial["silver.kpi"] < inc["silver.kpi"]
    assert inc == counts(full_cfg)


def test_late_records_update_existing_rows(cfg):
    run(cfg)
    late = query(cfg, "SELECT count(*) FROM silver.kpi WHERE is_late")[0][0]
    assert late > 0
    assert query(cfg, "SELECT count(*) FROM silver.events WHERE is_late")[0][0] > 0
    assert query(cfg, "SELECT count(*) FROM silver.kpi WHERE is_late AND source_file = 'kpi_batch_03.csv'")[0][0] == late


def test_bad_file_is_isolated_and_recoverable(cfg):
    bad = cfg.raw_dir / "kpi_batch_04.csv"
    bad.write_text("cell_id,timestamp\nC0001,2025-01-01 00:00:00\n", encoding="utf-8")
    res = run(cfg)
    assert res["status"] == "partial" and res["files"]["failed"] == 1 and res["files"]["done"] == 7
    assert counts(cfg)["silver.kpi"] > 20_000
    assert query(cfg, "SELECT status FROM meta.file_registry WHERE source_file = 'kpi_batch_04.csv'") == [("failed",)]
    bad.unlink()
    assert run(cfg)["status"] == "success"
    assert query(cfg, "SELECT count(*) FROM meta.file_registry WHERE status = 'done'")[0][0] == 7


def test_corrupted_json_is_isolated(cfg):
    (cfg.raw_dir / "events_batch_03.json").write_text("{not json", encoding="utf-8")
    res = run(cfg)
    assert res["status"] == "partial"
    assert counts(cfg)["silver.events"] > 1_400


def test_failed_file_leaves_no_partial_data(cfg):
    run(cfg, until_batch=1)
    before = counts(cfg)
    (cfg.raw_dir / "kpi_batch_09.csv").write_text("cell_id,timestamp\nC0001,x\n", encoding="utf-8")
    run(cfg, until_batch=9)
    assert counts(cfg)["bronze.kpi"] > before["bronze.kpi"]
    assert query(cfg, "SELECT count(*) FROM bronze.kpi WHERE source_file = 'kpi_batch_09.csv'")[0][0] == 0


def test_event_status_updated_by_late_batch(cfg):
    run(cfg, until_batch=1)
    before = dict(query(cfg, "SELECT resolution_status, count(*) FROM silver.events GROUP BY resolution_status"))
    run(cfg)
    after = dict(query(cfg, "SELECT resolution_status, count(*) FROM silver.events GROUP BY resolution_status"))
    assert after.get("resolved", 0) > before.get("resolved", 0)


def test_dq_results_and_quarantine_consistency(cfg):
    run(cfg)
    q = query(cfg, "SELECT entity, count(*) FROM meta.quarantine GROUP BY entity")
    reg = query(cfg, "SELECT entity, sum(rows_quarantined) FROM meta.file_registry GROUP BY entity")
    assert {k: int(v) for k, v in q} == {k: int(v) for k, v in reg if v}
    assert query(cfg, "SELECT count(*) FROM meta.dq_results WHERE rule = 'freshness_cell_lag' AND failed >= 1")[0][0] == 1


def test_marts_content(cfg):
    run(cfg)
    assert query(cfg, "SELECT count(*) FROM gold.kpi_cell_daily WHERE hours_observed > 24")[0][0] == 0
    assert query(cfg, "SELECT count(*) FROM gold.cell_hourly_features WHERE incident_flag = 1")[0][0] > 0
    assert query(cfg, "SELECT count(DISTINCT technology) FROM gold.region_tech_daily")[0][0] == 2
    assert query(cfg, "SELECT count(*) FROM gold.kpi_cell_daily WHERE sla_breach_hours > hours_observed")[0][0] == 0
    assert query(cfg, "SELECT count(*) FROM gold.cell_hourly_features WHERE day_of_week NOT BETWEEN 0 AND 6")[0][0] == 0


def test_step_retry_then_success(cfg, monkeypatch):
    from telecom_etl import marts

    original, calls = marts.build_marts, {"n": 0}

    def flaky(db, c):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient")
        return original(db, c)

    monkeypatch.setattr(marts, "build_marts", flaky)
    res = run(cfg)
    assert res["status"] == "success" and calls["n"] == 2
    assert query(cfg, "SELECT count(*) FROM meta.pipeline_steps WHERE step = 'build_marts' AND status = 'failed'")[0][0] == 1


def test_step_failure_after_retries_marks_run_failed(cfg, monkeypatch):
    from telecom_etl import marts

    def broken(db, c):
        raise RuntimeError("permanent")

    monkeypatch.setattr(marts, "build_marts", broken)
    res = run(cfg)
    assert res["status"] == "failed"
    assert query(cfg, "SELECT status FROM meta.pipeline_runs") == [("failed",)]
    assert query(cfg, "SELECT count(*) FROM silver.kpi")[0][0] > 20_000
