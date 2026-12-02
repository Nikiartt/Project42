"""Sink: Kafka cern.particles -> Cassandra particles_by_event."""
from cassandra.concurrent import execute_concurrent_with_args

from . import common as C
from . import tables as T


def main():
    cluster, s = C.cassandra_session()
    ins = s.prepare(
        "INSERT INTO particles_by_event (event_id, particle_id, pt, eta, phi, mass, energy, charge, "
        "particle_type, vertex_x, vertex_y, vertex_z) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )

    def write(batch):
        params = [
            (p["event_id"], p["particle_id"], p["pt"], p["eta"], p["phi"], p["mass"], p["energy"], p["charge"],
             p["particle_type"], p.get("vertex_x"), p.get("vertex_y"), p.get("vertex_z"))
            for _topic, p in batch
        ]
        execute_concurrent_with_args(s, ins, params, concurrency=50, raise_on_first_error=True)

    try:
        C.run_sink("cassandra_sink", "cern-cassandra-sink", [T.topic("particles")], write)
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()