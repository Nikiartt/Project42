"""Sink: open-data Kafka topics (cern.open.<entity>) -> ClickHouse database cern_open_data."""
from . import common as C
from . import tables as T

if __name__ == "__main__":
    C.run_sink("open_sink", "cern-open-sink", T.OPEN_TOPICS, C.make_ch_writer(T.OPEN_DB, "open"))