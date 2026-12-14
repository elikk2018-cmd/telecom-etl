SELECT cell_id, min(region) AS region, min(technology) AS technology, sum(sla_breach_hours) AS sla_breach_hours, round(CAST(avg(latency_p95) AS NUMERIC), 1) AS latency_p95
FROM gold.kpi_cell_daily
GROUP BY cell_id
ORDER BY sla_breach_hours DESC
LIMIT 10;

SELECT region, technology, round(CAST(avg(throughput_avg) AS NUMERIC), 1) AS throughput, round(CAST(avg(latency_p95) AS NUMERIC), 1) AS latency_p95, round(CAST(avg(sla_breach_pct) AS NUMERIC), 2) AS sla_breach_pct
FROM gold.region_tech_daily
GROUP BY region, technology
ORDER BY region, technology;

SELECT event_id, cell_id, event_ts, event_type, region, latency_at_event, prb_at_event
FROM gold.incident_log
WHERE is_unresolved AND severity = 'critical'
ORDER BY event_ts;

SELECT prb_mean_prev_24h > 40 AS high_prb_context, count(*) AS hours, round(CAST(100.0 * avg(incident_flag) AS NUMERIC), 2) AS incident_rate_pct
FROM gold.cell_hourly_features
WHERE prb_mean_prev_24h IS NOT NULL
GROUP BY 1;

SELECT entity, reason, rows_quarantined FROM gold.quarantine_summary ORDER BY rows_quarantined DESC;
