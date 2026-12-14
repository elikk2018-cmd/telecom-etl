CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS bronze.regions (region VARCHAR, federal_district VARCHAR, aliases VARCHAR, source_file VARCHAR, sha256 VARCHAR, loaded_at TIMESTAMP DEFAULT current_timestamp);
CREATE TABLE IF NOT EXISTS bronze.infrastructure (cell_id VARCHAR, region VARCHAR, city VARCHAR, technology VARCHAR, installation_date VARCHAR, equipment_type VARCHAR, vendor VARCHAR, source_file VARCHAR, sha256 VARCHAR, loaded_at TIMESTAMP DEFAULT current_timestamp);
CREATE TABLE IF NOT EXISTS bronze.kpi (cell_id VARCHAR, "timestamp" VARCHAR, technology VARCHAR, region VARCHAR, traffic_volume VARCHAR, throughput VARCHAR, latency VARCHAR, packet_loss VARCHAR, prb_utilization VARCHAR, source_file VARCHAR, sha256 VARCHAR, loaded_at TIMESTAMP DEFAULT current_timestamp);
CREATE TABLE IF NOT EXISTS bronze.events (event_id VARCHAR, cell_id VARCHAR, event_timestamp VARCHAR, event_type VARCHAR, severity VARCHAR, description VARCHAR, resolution_status VARCHAR, source_file VARCHAR, sha256 VARCHAR, loaded_at TIMESTAMP DEFAULT current_timestamp);
CREATE INDEX IF NOT EXISTS ix_bronze_kpi_sha ON bronze.kpi (sha256);
CREATE INDEX IF NOT EXISTS ix_bronze_events_sha ON bronze.events (sha256);

CREATE TABLE IF NOT EXISTS silver.regions (region VARCHAR PRIMARY KEY, federal_district VARCHAR);
CREATE TABLE IF NOT EXISTS silver.region_alias (alias VARCHAR PRIMARY KEY, region VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS silver.infrastructure (cell_id VARCHAR PRIMARY KEY, region VARCHAR NOT NULL, city VARCHAR, technology VARCHAR NOT NULL, installation_date DATE, equipment_type VARCHAR, vendor VARCHAR, source_file VARCHAR);
CREATE TABLE IF NOT EXISTS silver.kpi (cell_id VARCHAR NOT NULL, ts TIMESTAMP NOT NULL, technology VARCHAR NOT NULL, region VARCHAR NOT NULL, traffic_volume DOUBLE PRECISION NOT NULL, throughput DOUBLE PRECISION NOT NULL, latency DOUBLE PRECISION NOT NULL, packet_loss DOUBLE PRECISION NOT NULL, prb_utilization DOUBLE PRECISION NOT NULL, is_imputed BOOLEAN NOT NULL, is_late BOOLEAN NOT NULL, source_file VARCHAR, PRIMARY KEY (cell_id, ts));
CREATE TABLE IF NOT EXISTS silver.events (event_id VARCHAR PRIMARY KEY, cell_id VARCHAR NOT NULL, event_ts TIMESTAMP NOT NULL, event_type VARCHAR NOT NULL, severity VARCHAR NOT NULL, description VARCHAR, resolution_status VARCHAR NOT NULL, is_late BOOLEAN NOT NULL, source_file VARCHAR);

CREATE SEQUENCE IF NOT EXISTS meta.quarantine_seq;
CREATE TABLE IF NOT EXISTS meta.file_registry (sha256 VARCHAR PRIMARY KEY, source_file VARCHAR, entity VARCHAR, status VARCHAR, rows_in BIGINT, rows_ok BIGINT, rows_quarantined BIGINT, run_id VARCHAR, processed_at TIMESTAMP, error VARCHAR);
CREATE TABLE IF NOT EXISTS meta.pipeline_runs (run_id VARCHAR PRIMARY KEY, started_at TIMESTAMP, finished_at TIMESTAMP, status VARCHAR, details VARCHAR);
CREATE TABLE IF NOT EXISTS meta.pipeline_steps (run_id VARCHAR, step VARCHAR, attempt INTEGER, status VARCHAR, started_at TIMESTAMP, finished_at TIMESTAMP, error VARCHAR);
CREATE TABLE IF NOT EXISTS meta.quarantine (id BIGINT DEFAULT nextval('meta.quarantine_seq'), entity VARCHAR, source_file VARCHAR, sha256 VARCHAR, reason VARCHAR, payload VARCHAR, created_at TIMESTAMP DEFAULT current_timestamp);
CREATE INDEX IF NOT EXISTS ix_quarantine_sha ON meta.quarantine (sha256);
CREATE TABLE IF NOT EXISTS meta.dq_results (run_id VARCHAR, sha256 VARCHAR, source_file VARCHAR, entity VARCHAR, rule VARCHAR, dimension VARCHAR, total BIGINT, failed BIGINT, fail_rate DOUBLE PRECISION, status VARCHAR, checked_at TIMESTAMP DEFAULT current_timestamp);
