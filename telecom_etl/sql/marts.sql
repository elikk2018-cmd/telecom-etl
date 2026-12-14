DROP TABLE IF EXISTS gold.kpi_cell_daily;
CREATE TABLE gold.kpi_cell_daily AS
SELECT
    cell_id,
    CAST(ts AS DATE) AS day,
    min(region) AS region,
    min(technology) AS technology,
    count(*) AS hours_observed,
    RND(100.0 * count(*) / 24, 1) AS completeness_pct,
    RND(sum(traffic_volume), 3) AS traffic_volume_total,
    RND(avg(throughput), 3) AS throughput_avg,
    RND(min(throughput), 3) AS throughput_min,
    RND(avg(latency), 3) AS latency_avg,
    RND(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency), 3) AS latency_p95,
    RND(avg(packet_loss), 4) AS packet_loss_avg,
    RND(max(packet_loss), 4) AS packet_loss_max,
    RND(avg(prb_utilization), 3) AS prb_avg,
    RND(max(prb_utilization), 3) AS prb_max,
    sum(CASE WHEN latency > $sla_latency OR packet_loss > $sla_packet_loss OR prb_utilization > $sla_prb THEN 1 ELSE 0 END) AS sla_breach_hours,
    sum(CASE WHEN is_imputed THEN 1 ELSE 0 END) AS imputed_hours,
    sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_hours
FROM silver.kpi
GROUP BY cell_id, CAST(ts AS DATE);

DROP TABLE IF EXISTS gold.region_tech_daily;
CREATE TABLE gold.region_tech_daily AS
WITH k AS (
    SELECT region, technology, CAST(ts AS DATE) AS day,
           count(DISTINCT cell_id) AS active_cells,
           count(*) AS measurements,
           RND(sum(traffic_volume), 3) AS traffic_volume_total,
           RND(avg(throughput), 3) AS throughput_avg,
           RND(avg(latency), 3) AS latency_avg,
           RND(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency), 3) AS latency_p95,
           RND(avg(packet_loss), 4) AS packet_loss_avg,
           RND(avg(prb_utilization), 3) AS prb_avg,
           RND(100.0 * avg(CASE WHEN latency > $sla_latency OR packet_loss > $sla_packet_loss OR prb_utilization > $sla_prb THEN 1.0 ELSE 0.0 END), 2) AS sla_breach_pct
    FROM silver.kpi
    GROUP BY region, technology, CAST(ts AS DATE)
),
e AS (
    SELECT i.region, i.technology, CAST(ev.event_ts AS DATE) AS day,
           count(*) AS incidents,
           sum(CASE WHEN ev.severity = 'critical' THEN 1 ELSE 0 END) AS critical_incidents,
           sum(CASE WHEN ev.resolution_status IN ('open', 'in_progress') THEN 1 ELSE 0 END) AS unresolved_incidents
    FROM silver.events ev
    JOIN silver.infrastructure i ON i.cell_id = ev.cell_id
    GROUP BY i.region, i.technology, CAST(ev.event_ts AS DATE)
)
SELECT k.region, k.technology, k.day, k.active_cells, k.measurements, k.traffic_volume_total, k.throughput_avg, k.latency_avg,
       k.latency_p95, k.packet_loss_avg, k.prb_avg, k.sla_breach_pct,
       coalesce(e.incidents, 0) AS incidents,
       coalesce(e.critical_incidents, 0) AS critical_incidents,
       coalesce(e.unresolved_incidents, 0) AS unresolved_incidents
FROM k
LEFT JOIN e ON e.region = k.region AND e.technology = k.technology AND e.day = k.day;

DROP TABLE IF EXISTS gold.cell_hourly_features;
CREATE TABLE gold.cell_hourly_features AS
WITH ev AS (
    SELECT cell_id, date_trunc('hour', event_ts) AS ts,
           count(*) AS events_in_hour,
           max(CASE WHEN severity IN ('critical', 'major') THEN 1 ELSE 0 END) AS incident_flag
    FROM silver.events
    GROUP BY cell_id, date_trunc('hour', event_ts)
)
SELECT
    k.cell_id, k.ts, k.region, k.technology,
    k.traffic_volume, k.throughput, k.latency, k.packet_loss, k.prb_utilization,
    CAST(EXTRACT(HOUR FROM k.ts) AS INTEGER) AS hour_of_day,
    CAST(EXTRACT(DOW FROM k.ts) AS INTEGER) AS day_of_week,
    CAST(EXTRACT(DOW FROM k.ts) AS INTEGER) IN (0, 6) AS is_weekend,
    lag(k.throughput) OVER w AS throughput_prev_hour,
    lag(k.latency) OVER w AS latency_prev_hour,
    avg(k.latency) OVER (w ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING) AS latency_mean_prev_24h,
    avg(k.prb_utilization) OVER (w ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING) AS prb_mean_prev_24h,
    avg(k.throughput) OVER (w ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING) AS throughput_mean_prev_24h,
    CASE WHEN k.latency > $sla_latency OR k.packet_loss > $sla_packet_loss OR k.prb_utilization > $sla_prb THEN 1 ELSE 0 END AS sla_breach,
    coalesce(ev.events_in_hour, 0) AS events_in_hour,
    coalesce(ev.incident_flag, 0) AS incident_flag,
    k.is_imputed, k.is_late
FROM silver.kpi k
LEFT JOIN ev ON ev.cell_id = k.cell_id AND ev.ts = k.ts
WINDOW w AS (PARTITION BY k.cell_id ORDER BY k.ts);

DROP TABLE IF EXISTS gold.incident_log;
CREATE TABLE gold.incident_log AS
SELECT
    e.event_id, e.cell_id, e.event_ts, e.event_type, e.severity, e.description, e.resolution_status,
    e.resolution_status IN ('open', 'in_progress') AS is_unresolved,
    RND(EXTRACT(EPOCH FROM (TIMESTAMP '$reference_now' - e.event_ts)) / 3600.0, 1) AS age_hours,
    i.region, i.city, i.technology, i.vendor, i.equipment_type,
    k.throughput AS throughput_at_event,
    k.latency AS latency_at_event,
    k.packet_loss AS packet_loss_at_event,
    k.prb_utilization AS prb_at_event,
    k.cell_id IS NULL AS kpi_missing_at_event,
    e.is_late
FROM silver.events e
JOIN silver.infrastructure i ON i.cell_id = e.cell_id
LEFT JOIN silver.kpi k ON k.cell_id = e.cell_id AND k.ts = date_trunc('hour', e.event_ts);

DROP TABLE IF EXISTS gold.dq_summary;
CREATE TABLE gold.dq_summary AS
SELECT entity, rule, dimension,
       count(DISTINCT coalesce(sha256, source_file, run_id)) AS check_runs,
       sum(total) AS total_checked,
       sum(failed) AS total_failed,
       RND(100.0 * sum(failed) / greatest(sum(total), 1), 4) AS fail_pct,
       CASE WHEN sum(failed) = 0 THEN 'pass'
            WHEN sum(failed) * 1.0 / greatest(sum(total), 1) <= $dq_warn THEN 'warn'
            ELSE 'fail' END AS status,
       max(checked_at) AS last_checked_at
FROM meta.dq_results
GROUP BY entity, rule, dimension;

DROP TABLE IF EXISTS gold.quarantine_summary;
CREATE TABLE gold.quarantine_summary AS
SELECT entity, reason, count(*) AS rows_quarantined, count(DISTINCT source_file) AS files
FROM meta.quarantine
GROUP BY entity, reason;
