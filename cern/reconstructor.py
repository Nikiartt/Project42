"""Streaming reconstructor: Kafka cern.trigger_records -> particles -> Kafka cern.particles.
Every trigger_record message is self-contained (run, lumi, quality, timestamp). When all trigger records of an
event have arrived, one particle is reconstructed per fired trigger."""
from __future__ import annotations

import json
import math
import random
import time
from collections import Counter, OrderedDict

from . import common as C
from . import tables as T

MASS = {"MUON": 0.10566, "ELECTRON": 0.000511, "PHOTON": 0.0, "JET": 5.0, "TAU": 1.777, "BJET": 4.18, "MET": 0.0, "HT": 0.0}
CHARGED = {"MUON", "ELECTRON", "TAU"}
NO_ETA = {"MET", "HT"}


def reconstruct(event_id, trig_id, name, value, lumi):
    """Very simple toy reconstruction, deterministic per (event, trigger)."""
    rng = random.Random(event_id * 1000 + trig_id)
    pt = value * (0.5 + lumi) * rng.uniform(0.8, 1.2)
    eta = 0.0 if name in NO_ETA else rng.uniform(-2.5, 2.5)
    phi = 0.0 if name == "HT" else rng.uniform(-math.pi, math.pi)
    mass = MASS.get(name, 0.0)
    energy = math.sqrt((pt * math.cosh(eta)) ** 2 + mass**2)
    charge = rng.choice((-1, 1)) if name in CHARGED else 0
    if name in NO_ETA:
        vx = vy = vz = None
    else:
        vx, vy, vz = rng.gauss(0, 0.01), rng.gauss(0, 0.01), rng.gauss(0, 5.0)
    return {"pt": pt, "eta": eta, "phi": phi, "mass": mass, "energy": energy, "charge": charge,
            "vertex_x": vx, "vertex_y": vy, "vertex_z": vz}


def main():
    stop = C.StopFlag("reconstructor")
    cluster, s = C.cassandra_session()
    log = C.PipelineLog(s, "reconstructor")

    # trigger configs: trigger_id -> (station, name, position, min)
    cfg = {}
    for r in s.execute(
        "SELECT trigger_id, station_id, trigger_position, trigger_name, threshold_min_value, end_time "
        "FROM trigger_configs_by_id"
    ):
        if r.end_time is None:
            cfg[r.trigger_id] = (r.station_id, r.trigger_name, r.trigger_position, r.threshold_min_value)
    if not cfg:
        log.error("no trigger configs found - run the setup first")
        raise SystemExit(1)
    expected = Counter(v[0] for v in cfg.values())  # trigger records per event and station (8)

    topic_in = T.topic("trigger_records")
    topic_out = T.topic("particles")
    consumer = C.kafka_consumer("cern-reconstructor", [topic_in])
    producer = C.kafka_producer()
    delivery_errors: list[str] = []

    def on_delivery(err, _msg):
        if err:
            delivery_errors.append(str(err))

    pending: dict[int, dict] = {}
    done: OrderedDict[int, bool] = OrderedDict()
    stats = {"events": 0, "particles": 0}

    def emit(eid: int):
        p = pending.pop(eid)
        m = p["meta"]
        for tid, val in sorted(p["trig"].items()):
            st, name, pos, tmin = cfg[tid]
            if val > tmin:  # trigger fired
                part = {
                    "particle_id": eid * 100 + pos, "event_id": eid, "station_id": m["station_id"],
                    "run_id": m["run_id"], "lb_id": m["lb_id"], "event_timestamp": m["event_timestamp"],
                    "luminosity_quality": m["luminosity_quality"],
                    "integrated_luminosity": m["integrated_luminosity"], "particle_type": name,
                    **reconstruct(eid, tid, name, val, m["integrated_luminosity"]),
                }
                C.send_json(producer, topic_out, eid, part, on_delivery)
                stats["particles"] += 1
        stats["events"] += 1
        done[eid] = True

    def handle(v: dict):
        eid, tid = v["event_id"], v["trigger_id"]
        if eid in done or tid not in cfg:
            return
        p = pending.get(eid)
        if p is None:
            p = pending[eid] = {"meta": v, "trig": {}, "t": time.time()}
        p["trig"][tid] = v["input_value"]
        if len(p["trig"]) >= expected[v["station_id"]]:
            emit(eid)

    def cleanup():
        cut = time.time() - 600
        for e in [e for e, p in pending.items() if p["t"] < cut]:
            del pending[e]
        while len(done) > 100000:
            done.popitem(last=False)

    from confluent_kafka import KafkaError, KafkaException

    log.info(f"started: {topic_in} -> {topic_out}")
    last_commit = last_hb = last_summary = last_clean = time.time()
    try:
        while not stop.requested():
            msg = consumer.poll(0.3)
            if msg is not None:
                if msg.error():
                    if msg.error().code() not in (KafkaError._PARTITION_EOF, KafkaError.UNKNOWN_TOPIC_OR_PART):
                        log.warn(str(msg.error()))
                elif msg.value():
                    try:
                        handle(json.loads(msg.value()))
                    except Exception as e:
                        log.error(f"message skipped: {e}")
            producer.poll(0)
            now = time.time()
            if now - last_commit >= 2:
                producer.flush(10)
                if not pending:  # commit only when no partially collected event exists -> no loss on restart
                    try:
                        consumer.commit(asynchronous=False)
                    except KafkaException as e:
                        if e.args[0].code() != KafkaError._NO_OFFSET:
                            log.warn(f"commit: {e}")
                last_commit = now
            if delivery_errors:
                log.error(f"kafka delivery errors: {delivery_errors[:3]}")
                delivery_errors.clear()
            if now - last_hb >= 2:
                log.status("running", stats["events"], f"particles={stats['particles']} waiting={len(pending)}")
                last_hb = now
            if now - last_summary >= 30:
                log.info(f"reconstructed events={stats['events']} particles={stats['particles']} waiting={len(pending)}")
                last_summary = now
            if now - last_clean >= 60:
                cleanup()
                last_clean = now
    finally:
        producer.flush(10)
        if not pending:
            try:
                consumer.commit(asynchronous=False)
            except Exception:
                pass
        log.status("stopped", stats["events"], f"particles={stats['particles']}")
        log.info(f"stopped: events={stats['events']} particles={stats['particles']}")
        consumer.close()
        cluster.shutdown()


if __name__ == "__main__":
    main()