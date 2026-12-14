import logging
from string import Template

from telecom_etl.db import SQL_DIR

log = logging.getLogger("telecom_etl.marts")
TABLES = ("kpi_cell_daily", "region_tech_daily", "cell_hourly_features", "incident_log", "dq_summary", "quarantine_summary")


def _split_args(body):
    depth, cut = 0, None
    for i, ch in enumerate(body):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            cut = i
    return body[:cut].strip(), body[cut + 1:].strip()


def expand_round(sql):
    while True:
        start = sql.find("RND(")
        if start < 0:
            return sql
        i, depth = start + 4, 1
        while depth:
            depth += {"(": 1, ")": -1}.get(sql[i], 0)
            i += 1
        expr, digits = _split_args(sql[start + 4:i - 1])
        sql = sql[:start] + f"CAST(ROUND(CAST({expr} AS DECIMAL(28, 8)), {digits}) AS DOUBLE PRECISION)" + sql[i:]


def render_marts(cfg):
    raw = (SQL_DIR / "marts.sql").read_text(encoding="utf-8")
    sql = Template(raw).substitute(
        sla_latency=cfg.sla_latency_ms, sla_packet_loss=cfg.sla_packet_loss_pct, sla_prb=cfg.sla_prb_pct,
        reference_now=cfg.reference_now, dq_warn=cfg.dq_warn_rate,
    )
    return expand_round(sql)


def build_marts(db, cfg):
    sql = render_marts(cfg)
    db.begin()
    try:
        db.execute(sql)
        db.commit()
    except Exception:
        db.rollback()
        raise
    counts = {t: db.fetchone(f"SELECT count(*) FROM gold.{t}")[0] for t in TABLES}
    log.info("marts rebuilt: %s", counts)
    return counts
