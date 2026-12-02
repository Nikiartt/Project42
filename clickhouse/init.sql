-- Only "--" comment lines are allowed in this file (the setup tool splits on ';').

CREATE DATABASE IF NOT EXISTS cern_internal;

CREATE TABLE IF NOT EXISTS cern_internal.stations
(
    station_id UInt32,
    start_time DateTime64(6, 'UTC'),
    end_time Nullable(DateTime64(6, 'UTC')),
    updated_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (station_id);

CREATE TABLE IF NOT EXISTS cern_internal.runs
(
    run_id UInt64,
    station_id UInt32,
    start_time DateTime64(6, 'UTC'),
    end_time Nullable(DateTime64(6, 'UTC')),
    updated_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (station_id, run_id);

-- luminosity_quality: 1 = best (lumi 0.9..1.0), 2 = 0.5..0.9, 3 = 0.0..0.5
CREATE TABLE IF NOT EXISTS cern_internal.luminosity_blocks
(
    lb_id UInt64,
    station_id UInt32,
    run_id UInt64,
    integrated_luminosity Float64,
    luminosity_quality UInt8,
    start_time DateTime64(6, 'UTC'),
    end_time DateTime64(6, 'UTC'),
    updated_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(start_time)
ORDER BY (station_id, run_id, lb_id);

CREATE TABLE IF NOT EXISTS cern_internal.trigger_configurations
(
    trigger_id UInt64,
    station_id UInt32,
    trigger_level UInt8,
    trigger_row UInt32,
    trigger_position UInt32,
    trigger_name LowCardinality(String),
    input_unit LowCardinality(String),
    threshold_min_value Float64,
    threshold_max_value Float64,
    start_time DateTime64(6, 'UTC'),
    end_time Nullable(DateTime64(6, 'UTC')),
    updated_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (station_id, trigger_id, start_time);

CREATE TABLE IF NOT EXISTS cern_internal.events
(
    event_id UInt64,
    station_id UInt32,
    run_id UInt64,
    lb_id UInt64,
    event_timestamp DateTime64(6, 'UTC'),
    luminosity_quality UInt8,
    updated_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (run_id, luminosity_quality, lb_id, event_id);

CREATE TABLE IF NOT EXISTS cern_internal.trigger_records
(
    trigger_record_id UInt64,
    event_id UInt64,
    station_id UInt32,
    run_id UInt64,
    lb_id UInt64,
    event_timestamp DateTime64(6, 'UTC'),
    integrated_luminosity Float64,
    luminosity_quality UInt8,
    trigger_id UInt64,
    input_value Float64,
    updated_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (run_id, lb_id, event_id, trigger_id, trigger_record_id);

CREATE TABLE IF NOT EXISTS cern_internal.particles
(
    particle_id UInt64,
    event_id UInt64,
    station_id UInt32,
    run_id UInt64,
    lb_id UInt64,
    event_timestamp DateTime64(6, 'UTC'),
    luminosity_quality UInt8,
    integrated_luminosity Float64,
    particle_type LowCardinality(String),
    pt Float64,
    eta Float64,
    phi Float64,
    mass Float64,
    energy Float64,
    charge Int8,
    vertex_x Nullable(Float64),
    vertex_y Nullable(Float64),
    vertex_z Nullable(Float64),
    updated_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (station_id, run_id, event_id, lb_id, luminosity_quality, particle_id);


CREATE DATABASE IF NOT EXISTS cern_open_data;

CREATE TABLE IF NOT EXISTS cern_open_data.stations
(
    station_id UInt32,
    start_time DateTime64(6, 'UTC'),
    end_time Nullable(DateTime64(6, 'UTC'))
)
ENGINE = ReplacingMergeTree
ORDER BY (station_id);

CREATE TABLE IF NOT EXISTS cern_open_data.runs
(
    run_id UInt64,
    station_id UInt32,
    start_time DateTime64(6, 'UTC'),
    end_time Nullable(DateTime64(6, 'UTC'))
)
ENGINE = ReplacingMergeTree
ORDER BY (station_id, run_id);

-- luminosity_quality: 1 = best (lumi 0.9..1.0), 2 = 0.5..0.9, 3 = 0.0..0.5
CREATE TABLE IF NOT EXISTS cern_open_data.luminosity_blocks
(
    station_id UInt32,
    run_id UInt64,
    lb_id UInt64,
    integrated_luminosity Float64,
    luminosity_quality UInt8,
    start_time DateTime64(6, 'UTC'),
    end_time DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(start_time)
ORDER BY (station_id, run_id, lb_id);

CREATE TABLE IF NOT EXISTS cern_open_data.trigger_configurations
(
    trigger_id UInt64,
    station_id UInt32,
    trigger_level UInt8,
    trigger_row UInt32,
    trigger_position UInt32,
    trigger_name LowCardinality(String),
    input_unit LowCardinality(String),
    threshold_min_value Float64,
    threshold_max_value Float64,
    start_time DateTime64(6, 'UTC'),
    end_time Nullable(DateTime64(6, 'UTC'))
)
ENGINE = ReplacingMergeTree
ORDER BY (station_id, trigger_id, start_time);

CREATE TABLE IF NOT EXISTS cern_open_data.events
(
    event_id UInt64,
    station_id UInt32,
    run_id UInt64,
    lb_id UInt64,
    event_timestamp DateTime64(6, 'UTC'),
    luminosity_quality UInt8
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (station_id, run_id, lb_id, luminosity_quality, event_id);

CREATE TABLE IF NOT EXISTS cern_open_data.trigger_records
(
    trigger_record_id UInt64,
    event_id UInt64,
    station_id UInt32,
    run_id UInt64,
    lb_id UInt64,
    event_timestamp DateTime64(6, 'UTC'),
    luminosity_quality UInt8,
    trigger_id UInt64,
    input_value Float64,
    input_unit LowCardinality(String)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (station_id, run_id, lb_id, event_id, trigger_id, trigger_record_id);

CREATE TABLE IF NOT EXISTS cern_open_data.particles
(
    particle_id UInt64,
    station_id UInt32,
    run_id UInt64,
    lb_id UInt64,
    event_id UInt64,
    event_timestamp DateTime64(6, 'UTC'),
    luminosity_quality UInt8,
    particle_type LowCardinality(String),
    pt Float64,
    eta Float64,
    phi Float64,
    mass Float64,
    energy Float64,
    charge Int8,
    vertex_x Nullable(Float64),
    vertex_y Nullable(Float64),
    vertex_z Nullable(Float64)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (station_id, run_id, luminosity_quality, lb_id, event_id, particle_id);