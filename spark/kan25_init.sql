-- Initialisation avant les migrations KAN-14 sur une base neuve.
CREATE TABLE IF NOT EXISTS air_quality_measurements (
    id SERIAL PRIMARY KEY,
    sensor_id VARCHAR(20) NOT NULL,
    timestamp TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    pm2_5 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    no2 DOUBLE PRECISION,
    o3 DOUBLE PRECISION,
    temperature DOUBLE PRECISION,
    humidity INTEGER,
    is_anomaly BOOLEAN,
    predicted_pm25_h1 DOUBLE PRECISION
);
ALTER TABLE air_quality_measurements
    ADD COLUMN IF NOT EXISTS predicted_pm25_h1 DOUBLE PRECISION;
