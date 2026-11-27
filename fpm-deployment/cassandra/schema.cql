CREATE KEYSPACE IF NOT EXISTS fpm_keyspace
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS fpm_keyspace.forecast_telemetry (
    machine_id text,
    event_ts timestamp,
    loop_iteration int,
    udi int,
    product_type text,
    air_temp_k double,
    process_temp_k double,
    rotational_speed_rpm double,
    torque_nm double,
    tool_wear_min double,
    power_w double,
    temp_diff double,
    overstrain_index double,
    torque_rolling_std double,
    forecast_class int,
    forecast_label text,
    prob_normal double,
    prob_warning double,
    prob_high_risk double,
    inference_latency_ms double,
    PRIMARY KEY ((machine_id), event_ts)
) WITH CLUSTERING ORDER BY (event_ts DESC);