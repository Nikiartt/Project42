"""Sink: all internal Kafka topics (cern.<entity>) -> ClickHouse database cern_internal."""
from . import common as C
from . import tables as T

if __name__ == "__main__":
    C.run_sink("clickhouse_sink", "cern-clickhouse-internal", T.INTERNAL_TOPICS,
               C.make_ch_writer(T.INTERNAL_DB, "internal"))