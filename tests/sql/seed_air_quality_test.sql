-- Exécuter avec psql connecté à la base air_quality_test.
DO $$
BEGIN
    IF current_database() <> 'air_quality_test' THEN
        RAISE EXCEPTION 'Ce script requiert la base air_quality_test.';
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS air_quality_measurements (
    sensor_id text NOT NULL,
    timestamp timestamp NOT NULL,
    pm2_5 double precision NOT NULL,
    pm10 double precision NOT NULL,
    PRIMARY KEY (sensor_id, timestamp)
);

INSERT INTO air_quality_measurements (sensor_id, timestamp, pm2_5, pm10)
SELECT 'TEST_' || capteur,
       TIMESTAMP '2026-12-01 00:00:00' + heure * INTERVAL '1 hour',
       12 + 3 * capteur + 5 * sin(2 * pi() * heure / 24),
       22 + 4 * capteur + 7 * sin(2 * pi() * heure / 24)
FROM generate_series(1, 3) AS capteurs(capteur)
CROSS JOIN generate_series(0, 47) AS heures(heure)
ON CONFLICT (sensor_id, timestamp) DO NOTHING;
