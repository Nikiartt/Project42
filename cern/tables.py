"""Single source of truth: entities, Kafka topics and ClickHouse column lists."""
from __future__ import annotations

import datetime as dt

INTERNAL_DB = "cern_internal"
OPEN_DB = "cern_open_data"

TS_COLS = {"start_time", "end_time", "event_timestamp"}  # sent as epoch milliseconds in Kafka messages

# entity (= ClickHouse table = topic suffix) -> columns inserted into the internal / open table.
# Kafka message keys have exactly these names (a message may carry extra keys, they are ignored).
ENTITIES = {
    "stations": {
        "internal": ["station_id", "start_time", "end_time"],
        "open": ["station_id", "start_time", "end_time"],
    },
    "runs": {
        "internal": ["run_id", "station_id", "start_time", "end_time"],
        "open": ["run_id", "station_id", "start_time", "end_time"],
    },
    "luminosity_blocks": {
        "internal": ["lb_id", "station_id", "run_id", "integrated_luminosity", "luminosity_quality",
                     "start_time", "end_time"],
        "open": ["station_id", "run_id", "lb_id", "integrated_luminosity", "luminosity_quality",
                 "start_time", "end_time"],
    },
    "trigger_configurations": {
        "internal": ["trigger_id", "station_id", "trigger_level", "trigger_row", "trigger_position",
                     "trigger_name", "input_unit", "threshold_min_value", "threshold_max_value",
                     "start_time", "end_time"],
        "open": ["trigger_id", "station_id", "trigger_level", "trigger_row", "trigger_position",
                 "trigger_name", "input_unit", "threshold_min_value", "threshold_max_value",
                 "start_time", "end_time"],
    },
    "events": {
        "internal": ["event_id", "station_id", "run_id", "lb_id", "event_timestamp", "luminosity_quality"],
        "open": ["event_id", "station_id", "run_id", "lb_id", "event_timestamp", "luminosity_quality"],
    },
    "trigger_records": {
        "internal": ["trigger_record_id", "event_id", "station_id", "run_id", "lb_id", "event_timestamp",
                     "integrated_luminosity", "luminosity_quality", "trigger_id", "input_value"],
        "open": ["trigger_record_id", "event_id", "station_id", "run_id", "lb_id", "event_timestamp",
                 "luminosity_quality", "trigger_id", "input_value", "input_unit"],
    },
    "particles": {
        "internal": ["particle_id", "event_id", "station_id", "run_id", "lb_id", "event_timestamp",
                     "luminosity_quality", "integrated_luminosity", "particle_type", "pt", "eta", "phi",
                     "mass", "energy", "charge", "vertex_x", "vertex_y", "vertex_z"],
        "open": ["particle_id", "station_id", "run_id", "lb_id", "event_id", "event_timestamp",
                 "luminosity_quality", "particle_type", "pt", "eta", "phi", "mass", "energy", "charge",
                 "vertex_x", "vertex_y", "vertex_z"],
    },
}


def topic(entity: str, open_data: bool = False) -> str:
    return f"cern.open.{entity}" if open_data else f"cern.{entity}"


INTERNAL_TOPICS = [topic(e) for e in ENTITIES]
OPEN_TOPICS = [topic(e, True) for e in ENTITIES]
ALL_TOPICS = INTERNAL_TOPICS + OPEN_TOPICS
TOPIC_TO_ENTITY = {**{topic(e): e for e in ENTITIES}, **{topic(e, True): e for e in ENTITIES}}


def to_ms(d: dt.datetime | None):
    """datetime (naive = UTC) -> epoch milliseconds."""
    if d is None:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.timezone.utc)
    return int(round(d.timestamp() * 1000))


def to_dt(ms):
    return None if ms is None else dt.datetime.fromtimestamp(ms / 1000, tz=dt.timezone.utc)


def row_for(payload: dict, cols: list[str]) -> list:
    return [to_dt(payload.get(c)) if c in TS_COLS else payload.get(c) for c in cols]