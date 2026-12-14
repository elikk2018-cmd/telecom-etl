import logging

import pandas as pd

from telecom_etl.ingest import status_for

log = logging.getLogger("telecom_etl.quality")


def _row(run_id, entity, rule, dimension, total, failed, cfg):
    total, failed = int(total), int(failed)
    return {"run_id": run_id, "sha256": None, "source_file": None, "entity": entity, "rule": rule, "dimension": dimension,
            "total": total, "failed": failed, "fail_rate": failed / max(total, 1), "status": status_for(failed, total, cfg.dq_warn_rate)}


def run_post_load_checks(db, cfg, run_id):
    ref = pd.Timestamp(cfg.reference_now)
    fresh = pd.Timedelta(hours=cfg.freshness_hours)
    rows = []
    cells = db.df("SELECT cell_id, max(ts) AS max_ts, min(ts) AS min_ts, count(*) AS n FROM silver.kpi GROUP BY cell_id")
    if len(cells):
        cells["max_ts"], cells["min_ts"] = pd.to_datetime(cells["max_ts"]), pd.to_datetime(cells["min_ts"])
        rows.append(_row(run_id, "kpi", "freshness_cell_lag", "freshness", len(cells), (cells["max_ts"] < ref - fresh).sum(), cfg))
        expected = ((cells["max_ts"] - cells["min_ts"]) / pd.Timedelta(hours=1)).astype(int) + 1
        rows.append(_row(run_id, "kpi", "hourly_gaps", "completeness", expected.sum(), (expected - cells["n"].astype(int)).sum(), cfg))
        rows.append(_row(run_id, "kpi", "freshness_source", "freshness", 1, int(cells["max_ts"].max() < ref - fresh), cfg))
    last_event = db.fetchone("SELECT max(event_ts) FROM silver.events")[0]
    if last_event is not None:
        rows.append(_row(run_id, "events", "freshness_source", "freshness", 1, int(pd.Timestamp(last_event) < ref - fresh * 7), cfg))
    for entity, table in (("kpi", "silver.kpi"), ("events", "silver.events")):
        total = db.fetchone(f"SELECT count(*) FROM {table}")[0]
        orphan = db.fetchone(f"SELECT count(*) FROM {table} t LEFT JOIN silver.infrastructure i ON i.cell_id = t.cell_id WHERE i.cell_id IS NULL")[0]
        rows.append(_row(run_id, entity, "silver_referential_integrity", "referential_integrity", total, orphan, cfg))
    db.execute("DELETE FROM meta.dq_results WHERE sha256 IS NULL")
    db.insert_df("meta.dq_results", pd.DataFrame(rows))
    for r in rows:
        log.log(logging.INFO if r["status"] == "pass" else logging.WARNING, "dq %s.%s: failed %d of %d -> %s", r["entity"], r["rule"], r["failed"], r["total"], r["status"])
    return rows
