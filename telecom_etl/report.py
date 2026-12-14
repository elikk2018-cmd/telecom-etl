import logging
from pathlib import Path

import pandas as pd

log = logging.getLogger("telecom_etl.report")

LAYER_TABLES = ["bronze.kpi", "bronze.events", "bronze.infrastructure", "silver.kpi", "silver.events", "silver.infrastructure",
                "meta.quarantine", "gold.kpi_cell_daily", "gold.region_tech_daily", "gold.cell_hourly_features", "gold.incident_log"]


def md_table(df, max_rows=40):
    if df.empty:
        return "_нет данных_\n"
    df = df.head(max_rows)
    head = "| " + " | ".join(map(str, df.columns)) + " |"
    sep = "|" + "|".join(["---"] * len(df.columns)) + "|"
    body = ["| " + " | ".join("" if pd.isna(v) else str(v) for v in row) + " |" for row in df.itertuples(index=False)]
    return "\n".join([head, sep] + body) + "\n"


def build_report(db, cfg):
    layers = pd.DataFrame({"table": LAYER_TABLES, "rows": [db.fetchone(f"SELECT count(*) FROM {t}")[0] for t in LAYER_TABLES]})
    files = db.df("SELECT source_file, entity, status, rows_in, rows_ok, rows_quarantined FROM meta.file_registry ORDER BY entity, source_file")
    dq = db.df("SELECT entity, rule, dimension, total_checked, total_failed, fail_pct, status FROM gold.dq_summary WHERE total_failed > 0 OR dimension = 'freshness' ORDER BY status DESC, total_failed DESC")
    quarantine = db.df("SELECT entity, reason, rows_quarantined FROM gold.quarantine_summary ORDER BY rows_quarantined DESC")
    samples = db.df("""SELECT entity, reason, source_file, substr(payload, 1, 110) AS payload FROM
        (SELECT q.*, row_number() OVER (PARTITION BY entity, reason ORDER BY id) AS rn FROM meta.quarantine q) t WHERE rn = 1 ORDER BY entity, reason""")
    top_sla = db.df("""SELECT cell_id, min(region) AS region, min(technology) AS technology, sum(sla_breach_hours) AS sla_breach_hours,
        round(CAST(avg(latency_p95) AS NUMERIC), 1) AS latency_p95_avg, round(CAST(avg(prb_avg) AS NUMERIC), 1) AS prb_avg
        FROM gold.kpi_cell_daily GROUP BY cell_id ORDER BY sla_breach_hours DESC, cell_id LIMIT 10""")
    region = db.df("""SELECT region, technology, round(CAST(avg(throughput_avg) AS NUMERIC), 1) AS throughput_avg, round(CAST(avg(latency_p95) AS NUMERIC), 1) AS latency_p95,
        round(CAST(avg(sla_breach_pct) AS NUMERIC), 2) AS sla_breach_pct, sum(incidents) AS incidents
        FROM gold.region_tech_daily GROUP BY region, technology ORDER BY sla_breach_pct DESC, region, technology LIMIT 12""")
    unresolved = db.df("""SELECT event_id, cell_id, event_ts, event_type, severity, region, latency_at_event, prb_at_event FROM gold.incident_log
        WHERE is_unresolved AND severity = 'critical' ORDER BY event_ts, event_id LIMIT 10""")
    parts = ["# Отчёт о запуске пайплайна\n", f"Reference time: `{cfg.reference_now}`\n",
             "## Объёмы по слоям\n", md_table(layers), "## Обработанные файлы\n", md_table(files),
             "## Проверки качества (сработавшие и свежесть)\n", md_table(dq, 60), "## Quarantine по причинам\n", md_table(quarantine, 60),
             "## Примеры отброшенных записей\n", md_table(samples, 60),
             "## Пример: ячейки с наибольшим числом SLA-нарушений\n", md_table(top_sla),
             "## Пример: регион и технология\n", md_table(region),
             "## Пример: открытые критические инциденты\n", md_table(unresolved)]
    Path(cfg.report_dir).mkdir(parents=True, exist_ok=True)
    out = Path(cfg.report_dir) / "pipeline_report.md"
    out.write_text("\n".join(parts), encoding="utf-8")
    log.info("report written: %s", out)
    return out
