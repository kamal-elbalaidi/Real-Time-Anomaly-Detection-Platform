
CREATE TABLE IF NOT EXISTS sensor_measurements (
    sensor_id VARCHAR(50) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    pm2_5 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    no2 DOUBLE PRECISION,
    o3 DOUBLE PRECISION,
    temperature DOUBLE PRECISION,
    humidity DOUBLE PRECISION,
    status VARCHAR(30),
    is_anomaly INTEGER,
    anomaly_type VARCHAR(100),
    detected_anomaly INTEGER,
    PRIMARY KEY (sensor_id, timestamp)
);

CREATE TABLE IF NOT EXISTS anomalies (
    sensor_id VARCHAR(50) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    pm2_5 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    no2 DOUBLE PRECISION,
    o3 DOUBLE PRECISION,
    detected_anomaly INTEGER,
    PRIMARY KEY (sensor_id, timestamp)
);

CREATE TABLE IF NOT EXISTS aggregated_metrics (
    sensor_id VARCHAR(50) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    avg_pm2_5 DOUBLE PRECISION,
    max_pm2_5 DOUBLE PRECISION,
    min_pm2_5 DOUBLE PRECISION,
    avg_pm10 DOUBLE PRECISION,
    max_pm10 DOUBLE PRECISION,
    avg_no2 DOUBLE PRECISION,
    max_no2 DOUBLE PRECISION,
    avg_o3 DOUBLE PRECISION,
    max_o3 DOUBLE PRECISION,
    avg_temperature DOUBLE PRECISION,
    avg_humidity DOUBLE PRECISION,
    total_readings BIGINT,
    total_anomalies BIGINT,
    PRIMARY KEY (sensor_id, window_start, window_end)
);

-- Daily aggregated sensor metrics
CREATE TABLE IF NOT EXISTS daily_metrics (
    sensor_id VARCHAR(50) NOT NULL,
    batch_date DATE NOT NULL,

    avg_pm2_5 DOUBLE PRECISION,
    max_pm2_5 DOUBLE PRECISION,
    min_pm2_5 DOUBLE PRECISION,

    avg_pm10 DOUBLE PRECISION,
    max_pm10 DOUBLE PRECISION,

    avg_no2 DOUBLE PRECISION,
    max_no2 DOUBLE PRECISION,

    avg_o3 DOUBLE PRECISION,
    max_o3 DOUBLE PRECISION,

    avg_temperature DOUBLE PRECISION,
    avg_humidity DOUBLE PRECISION,

    total_readings BIGINT,
    total_anomalies BIGINT,

    PRIMARY KEY (sensor_id, batch_date)
);
