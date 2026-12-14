-- 1. Объёмы по слоям
SELECT 'bronze.kpi' AS t, count(*) FROM bronze.kpi UNION ALL SELECT 'silver.kpi', count(*) FROM silver.kpi UNION ALL SELECT 'bronze.events', count(*) FROM bronze.events UNION ALL SELECT 'silver.events', count(*) FROM silver.events UNION ALL SELECT 'meta.quarantine', count(*) FROM meta.quarantine;
-- 2. Журнал файлов
SELECT source_file, status, rows_in, rows_ok, rows_quarantined FROM meta.file_registry ORDER BY source_file;
-- 3. Причины отбраковки
SELECT entity, reason, rows_quarantined FROM gold.quarantine_summary ORDER BY rows_quarantined DESC LIMIT 8;
-- 4. Пример отбракованной записи
SELECT entity, reason, left(payload, 70) AS payload FROM meta.quarantine WHERE reason = 'out_of_range_latency' LIMIT 2;
-- 5. Сводка качества
SELECT entity, rule, dimension, total_failed, status FROM gold.dq_summary WHERE rule IN ('freshness_cell_lag', 'hourly_gaps', 'unknown_cell_id', 'duplicate_cell_ts') ORDER BY entity, rule;
-- 6. Запоздавшие и импутированные записи
SELECT count(*) FILTER (WHERE is_late) AS late_kpi, count(*) FILTER (WHERE is_imputed) AS imputed_kpi FROM silver.kpi;
-- 7. Витрина: худшие ячейки по SLA
SELECT cell_id, min(technology) AS technology, sum(sla_breach_hours) AS breach_hours FROM gold.kpi_cell_daily GROUP BY cell_id ORDER BY breach_hours DESC LIMIT 5;
-- 8. ML-витрина: часы с инцидентом
SELECT cell_id, ts, latency, prb_utilization, latency_mean_prev_24h, incident_flag FROM gold.cell_hourly_features WHERE incident_flag = 1 ORDER BY ts LIMIT 5;
-- 9. Журнал запусков
SELECT run_id, status, details FROM meta.pipeline_runs ORDER BY started_at;
