-- Existing measurement timestamps retain their UTC wall time.
ALTER TABLE air_quality_measurements
 ADD COLUMN IF NOT EXISTS ingestion_time timestamptz,
 ADD COLUMN IF NOT EXISTS processing_time timestamptz,
 ADD COLUMN IF NOT EXISTS latency_ms double precision;
CREATE UNIQUE INDEX IF NOT EXISTS kan14_sensor_time
 ON air_quality_measurements(sensor_id, timestamp);
CREATE TABLE IF NOT EXISTS kan14_outbox (
 event_key text PRIMARY KEY, payload jsonb NOT NULL, sent boolean NOT NULL DEFAULT false
);
